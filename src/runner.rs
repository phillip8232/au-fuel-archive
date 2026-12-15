use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::adapters::{AdapterContext, AdapterError, AdapterOutput, FuelAdapter, TgpAdapter};
use crate::config::StateSelection;
use crate::model::{
    AdapterHealth, AdapterStatus, CapitalCity, OverallStatus, RawPriceRecord, RunStatus, StateCode,
    StationRecord, TgpDailyRecord,
};

#[derive(Debug, Clone, Default)]
pub struct RunnerBatch {
    pub stations: Vec<StationRecord>,
    pub prices: Vec<RawPriceRecord>,
    pub tgp_records: Vec<TgpDailyRecord>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone)]
enum ScheduledTarget {
    Fuel {
        id: &'static str,
        states: Vec<StateCode>,
    },
    Tgp {
        id: &'static str,
    },
}

impl ScheduledTarget {
    fn id(&self) -> &'static str {
        match self {
            Self::Fuel { id, .. } | Self::Tgp { id } => id,
        }
    }
}

enum TaskOutcome {
    Fuel {
        states: Vec<StateCode>,
        result: Result<AdapterOutput, AdapterError>,
    },
    Tgp {
        result: Result<Vec<TgpDailyRecord>, AdapterError>,
    },
}

fn extract_panic_message(join_err: tokio::task::JoinError) -> String {
    if join_err.is_panic() {
        let payload = join_err.into_panic();
        if let Some(s) = payload.downcast_ref::<&str>() {
            (*s).to_string()
        } else if let Some(s) = payload.downcast_ref::<String>() {
            s.clone()
        } else {
            "non-string panic payload".to_string()
        }
    } else if join_err.is_cancelled() {
        "task cancelled".to_string()
    } else {
        join_err.to_string()
    }
}

pub async fn run_collection(
    ctx: &AdapterContext,
    fuel_adapters: &[Arc<dyn FuelAdapter>],
    tgp_adapter: Option<&Arc<dyn TgpAdapter>>,
    selection: &StateSelection,
    prior_status: Option<&RunStatus>,
) -> (RunnerBatch, RunStatus) {
    let semaphore = Arc::new(Semaphore::new(ctx.config.max_concurrency.max(1)));
    let mut join_set: JoinSet<TaskOutcome> = JoinSet::new();
    let mut task_meta: HashMap<tokio::task::Id, ScheduledTarget> = HashMap::new();
    let mut scheduled_keys: HashSet<String> = HashSet::new();

    for adapter in fuel_adapters {
        let scheduled_states: Vec<StateCode> = adapter
            .states()
            .iter()
            .copied()
            .filter(|s| selection.contains(*s))
            .collect();

        if scheduled_states.is_empty() {
            continue;
        }

        for state in &scheduled_states {
            scheduled_keys.insert(state.as_str().to_string());
        }

        let adapter = Arc::clone(adapter);
        let ctx_clone = ctx.clone();
        let sem = Arc::clone(&semaphore);
        let adapter_id = adapter.id();
        let timeout = ctx.config.adapter_timeout;
        let states_for_task = scheduled_states.clone();

        let abort_handle = join_set.spawn(async move {
            let _permit = sem.acquire_owned().await;
            let result = match tokio::time::timeout(timeout, adapter.fetch(&ctx_clone)).await {
                Ok(res) => res,
                Err(_) => Err(AdapterError::Timeout {
                    adapter: adapter_id.to_string(),
                    timeout_secs: timeout.as_secs(),
                }),
            };
            TaskOutcome::Fuel {
                states: states_for_task,
                result,
            }
        });

        task_meta.insert(
            abort_handle.id(),
            ScheduledTarget::Fuel {
                id: adapter_id,
                states: scheduled_states,
            },
        );
    }

    if selection.include_tgp {
        if let Some(tgp) = tgp_adapter {
            scheduled_keys.insert("TGP".to_string());

            let tgp = Arc::clone(tgp);
            let ctx_clone = ctx.clone();
            let sem = Arc::clone(&semaphore);
            let adapter_id = tgp.id();
            let timeout = ctx.config.adapter_timeout;

            let abort_handle = join_set.spawn(async move {
                let _permit = sem.acquire_owned().await;
                let result = match tokio::time::timeout(timeout, tgp.fetch(&ctx_clone)).await {
                    Ok(res) => res,
                    Err(_) => Err(AdapterError::Timeout {
                        adapter: adapter_id.to_string(),
                        timeout_secs: timeout.as_secs(),
                    }),
                };
                TaskOutcome::Tgp { result }
            });

            task_meta.insert(abort_handle.id(), ScheduledTarget::Tgp { id: adapter_id });
        }
    }

    let mut merged_adapters: BTreeMap<String, AdapterStatus> =
        prior_status.map(|s| s.adapters.clone()).unwrap_or_default();

    for (key, entry) in &mut merged_adapters {
        if !scheduled_keys.contains(key) {
            entry.status = AdapterHealth::Skipped;
        }
    }

    let mut batch = RunnerBatch::default();
    let mut scheduled_succeeded: usize = 0;
    let mut scheduled_failed: usize = 0;

    while let Some(join_result) = join_set.join_next().await {
        match join_result {
            Ok(TaskOutcome::Fuel { states, result }) => match result {
                Ok(output) => {
                    let allowed: HashSet<StateCode> = states.iter().copied().collect();
                    let mut station_counts: HashMap<StateCode, usize> = HashMap::new();
                    let mut price_counts: HashMap<StateCode, usize> = HashMap::new();

                    for station in output.stations {
                        if allowed.contains(&station.state) {
                            *station_counts.entry(station.state).or_insert(0) += 1;
                            batch.stations.push(station);
                        }
                    }

                    for price in output.prices {
                        if allowed.contains(&price.state) {
                            *price_counts.entry(price.state).or_insert(0) += 1;
                            batch.prices.push(price);
                        }
                    }

                    batch.warnings.extend(output.warnings);

                    for state in states {
                        let key = state.as_str().to_string();
                        merged_adapters.insert(
                            key.clone(),
                            AdapterStatus {
                                state: key,
                                status: AdapterHealth::Ok,
                                station_count: station_counts.get(&state).copied().unwrap_or(0),
                                price_count: price_counts.get(&state).copied().unwrap_or(0),
                                changed_events: 0,
                                consecutive_failures: 0,
                                last_success_utc: Some(ctx.now_utc),
                                last_error: None,
                            },
                        );
                        scheduled_succeeded += 1;
                    }
                }
                Err(err) => {
                    record_fuel_failure(
                        &mut merged_adapters,
                        &states,
                        &err.to_string(),
                        &mut scheduled_failed,
                    );
                }
            },
            Ok(TaskOutcome::Tgp { result }) => match result {
                Ok(records) => {
                    let unique_cities: HashSet<CapitalCity> =
                        records.iter().map(|r| r.terminal_city).collect();
                    let price_count = records.len();
                    batch.tgp_records.extend(records);

                    merged_adapters.insert(
                        "TGP".to_string(),
                        AdapterStatus {
                            state: "TGP".to_string(),
                            status: AdapterHealth::Ok,
                            station_count: unique_cities.len(),
                            price_count,
                            changed_events: 0,
                            consecutive_failures: 0,
                            last_success_utc: Some(ctx.now_utc),
                            last_error: None,
                        },
                    );
                    scheduled_succeeded += 1;
                }
                Err(err) => {
                    record_tgp_failure(
                        &mut merged_adapters,
                        &err.to_string(),
                        &mut scheduled_failed,
                    );
                }
            },
            Err(join_err) => {
                let task_id = join_err.id();
                if let Some(target) = task_meta.remove(&task_id) {
                    let adapter_name = target.id().to_string();
                    let panic_msg = extract_panic_message(join_err);
                    let err = AdapterError::Panic {
                        adapter: adapter_name,
                        message: panic_msg,
                    };
                    match target {
                        ScheduledTarget::Fuel { states, .. } => {
                            record_fuel_failure(
                                &mut merged_adapters,
                                &states,
                                &err.to_string(),
                                &mut scheduled_failed,
                            );
                        }
                        ScheduledTarget::Tgp { .. } => {
                            record_tgp_failure(
                                &mut merged_adapters,
                                &err.to_string(),
                                &mut scheduled_failed,
                            );
                        }
                    }
                }
            }
        }
    }

    let overall_status = if scheduled_succeeded == 0 && scheduled_failed > 0 {
        OverallStatus::Error
    } else if scheduled_succeeded > 0 && scheduled_failed > 0 {
        OverallStatus::Degraded
    } else {
        OverallStatus::Ok
    };

    let status = RunStatus {
        generated_at_utc: ctx.now_utc,
        overall_status,
        adapters: merged_adapters,
    };

    (batch, status)
}

fn record_fuel_failure(
    merged_adapters: &mut BTreeMap<String, AdapterStatus>,
    states: &[StateCode],
    err_msg: &str,
    scheduled_failed: &mut usize,
) {
    for state in states {
        let key = state.as_str().to_string();
        let (prior_failures, prior_success) = merged_adapters
            .get(&key)
            .map(|s| (s.consecutive_failures, s.last_success_utc))
            .unwrap_or((0, None));

        merged_adapters.insert(
            key.clone(),
            AdapterStatus {
                state: key,
                status: AdapterHealth::Error,
                station_count: 0,
                price_count: 0,
                changed_events: 0,
                consecutive_failures: prior_failures.saturating_add(1),
                last_success_utc: prior_success,
                last_error: Some(err_msg.to_string()),
            },
        );
        *scheduled_failed += 1;
    }
}

fn record_tgp_failure(
    merged_adapters: &mut BTreeMap<String, AdapterStatus>,
    err_msg: &str,
    scheduled_failed: &mut usize,
) {
    let (prior_failures, prior_success) = merged_adapters
        .get("TGP")
        .map(|s| (s.consecutive_failures, s.last_success_utc))
        .unwrap_or((0, None));

    merged_adapters.insert(
        "TGP".to_string(),
        AdapterStatus {
            state: "TGP".to_string(),
            status: AdapterHealth::Error,
            station_count: 0,
            price_count: 0,
            changed_events: 0,
            consecutive_failures: prior_failures.saturating_add(1),
            last_success_utc: prior_success,
            last_error: Some(err_msg.to_string()),
        },
    );
    *scheduled_failed += 1;
}
