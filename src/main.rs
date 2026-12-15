use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use chrono::Utc;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use au_fuel_archive::adapters::{self, AdapterContext};
use au_fuel_archive::config::{AppConfig, StateSelection};
use au_fuel_archive::model::{OverallStatus, RunStatus};
use au_fuel_archive::{pipeline, runner};

#[derive(Debug, Parser)]
#[command(
    name = "au-fuel-collector",
    version,
    about = "Australian 7-state fuel price & TGP collector"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Collect live/daily feeds, diff against latest_state.parquet, and update rollups & status
    Collect {
        #[arg(long, default_value = "ALL")]
        states: String,
        #[arg(long)]
        with_tgp: bool,
        #[arg(long, default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, default_value = "./rollups")]
        rollups_dir: PathBuf,
        #[arg(long, default_value = "./status.json")]
        status_file: PathBuf,
    },
    /// Recompute rollups/*.json from existing Parquet data
    Rollup {
        #[arg(long, default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, default_value = "./rollups")]
        rollups_dir: PathBuf,
    },
    /// Run optional unauthenticated read-only live smoke checks (WA, TGP)
    Smoke {
        #[arg(long, default_value = "WA,TGP")]
        states: String,
    },
    /// Inspect status.json and optionally fail when consecutive_failures >= N
    Status {
        #[arg(long, default_value = "./status.json")]
        status_file: PathBuf,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        fail_threshold: Option<u32>,
    },
    /// Pull Parquet dataset files from Hugging Face Datasets
    HfPull {
        #[arg(long)]
        repo: Option<String>,
        #[arg(long, default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long)]
        rollups_dir: Option<PathBuf>,
        #[arg(long)]
        status_file: Option<PathBuf>,
    },
    /// Push Parquet dataset files to Hugging Face Datasets
    HfPush {
        #[arg(long)]
        repo: Option<String>,
        #[arg(long, default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long)]
        rollups_dir: Option<PathBuf>,
        #[arg(long)]
        status_file: Option<PathBuf>,
        #[arg(long)]
        commit_message: Option<String>,
        #[arg(long)]
        skip_if_no_token: bool,
    },
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}

fn load_and_check_status(
    status_file: &Path,
    fail_threshold: Option<u32>,
) -> Result<(RunStatus, bool), String> {
    let raw = fs::read_to_string(status_file)
        .map_err(|e| format!("failed to read status file {}: {e}", status_file.display()))?;
    let status: RunStatus = serde_json::from_str(&raw)
        .map_err(|e| format!("failed to parse status file {}: {e}", status_file.display()))?;

    let threshold_breached = fail_threshold.is_some_and(|threshold| {
        status
            .adapters
            .values()
            .any(|adapter| adapter.consecutive_failures >= threshold)
    });
    let should_fail = status.overall_status == OverallStatus::Error || threshold_breached;

    Ok((status, should_fail))
}

fn print_status_summary(status: &RunStatus) {
    println!(
        "generated_at_utc={} overall_status={}",
        status.generated_at_utc.to_rfc3339(),
        status.overall_status
    );
    for (key, adapter) in &status.adapters {
        println!(
            "  {key}: status={} stations={} prices={} changed={} consecutive_failures={}",
            adapter.status,
            adapter.station_count,
            adapter.price_count,
            adapter.changed_events,
            adapter.consecutive_failures
        );
    }
}

async fn run(cli: Cli) -> ExitCode {
    match cli.command {
        Commands::Status {
            status_file,
            fail_threshold,
        } => match load_and_check_status(&status_file, fail_threshold) {
            Ok((status, should_fail)) => {
                print_status_summary(&status);
                if should_fail {
                    ExitCode::FAILURE
                } else {
                    ExitCode::SUCCESS
                }
            }
            Err(err) => {
                eprintln!("error: {err}");
                ExitCode::FAILURE
            }
        },
        Commands::Collect {
            states,
            with_tgp,
            data_dir,
            rollups_dir,
            status_file,
        } => {
            let selection = match StateSelection::parse(&states, with_tgp) {
                Ok(sel) => sel,
                Err(err) => {
                    eprintln!("error: {err}");
                    return ExitCode::FAILURE;
                }
            };
            let config = Arc::new(AppConfig::from_env());
            let http = match config.build_http_client() {
                Ok(client) => client,
                Err(err) => {
                    eprintln!("error: failed to build HTTP client: {err}");
                    return ExitCode::FAILURE;
                }
            };
            let prior_status = match pipeline::status::read_status(&status_file) {
                Ok(st) => st,
                Err(err) => {
                    eprintln!(
                        "error: failed to read prior status file {}: {err}",
                        status_file.display()
                    );
                    return ExitCode::FAILURE;
                }
            };

            let ctx = AdapterContext {
                http,
                config: Arc::clone(&config),
                now_utc: Utc::now(),
            };
            let fuel_adapters = adapters::build_fuel_adapters();
            let tgp_adapter = adapters::build_tgp_adapter();

            let (batch, mut run_status) = runner::run_collection(
                &ctx,
                &fuel_adapters,
                Some(&tgp_adapter),
                &selection,
                prior_status.as_ref(),
            )
            .await;

            for warning in &batch.warnings {
                tracing::warn!(%warning, "adapter warning");
            }

            let delta_report =
                match pipeline::delta::apply_delta(&data_dir, &batch, &mut run_status) {
                    Ok(report) => report,
                    Err(err) => {
                        eprintln!("error: delta pipeline failed: {err}");
                        let _ = pipeline::status::write_status_atomic(&status_file, &run_status);
                        return ExitCode::FAILURE;
                    }
                };

            if let Err(err) = pipeline::rollups::generate_rollups(
                &data_dir,
                &rollups_dir,
                &config.hf.repo,
                ctx.now_utc,
            ) {
                eprintln!("error: rollup generation failed: {err}");
                let _ = pipeline::status::write_status_atomic(&status_file, &run_status);
                return ExitCode::FAILURE;
            }

            if let Err(err) = pipeline::status::write_status_atomic(&status_file, &run_status) {
                eprintln!(
                    "error: failed to write status file {}: {err}",
                    status_file.display()
                );
                return ExitCode::FAILURE;
            }

            tracing::info!(
                changed_price_events = delta_report.changed_events.len(),
                tgp_changed = delta_report.tgp_changed_count,
                partitions_written = delta_report.written_partitions.len(),
                overall_status = %run_status.overall_status,
                "collection cycle complete"
            );
            print_status_summary(&run_status);

            if run_status.overall_status == OverallStatus::Error {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
        Commands::Rollup {
            data_dir,
            rollups_dir,
        } => {
            if !data_dir.is_dir() {
                eprintln!(
                    "error: data directory does not exist: {}",
                    data_dir.display()
                );
                return ExitCode::FAILURE;
            }
            let config = AppConfig::from_env();
            match pipeline::rollups::generate_rollups(
                &data_dir,
                &rollups_dir,
                &config.hf.repo,
                Utc::now(),
            ) {
                Ok(index) => {
                    println!(
                        "generated rollups for {} cities into {}",
                        index.cities.len(),
                        rollups_dir.display()
                    );
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("error: rollup generation failed: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Smoke { states } => {
            let selection = match StateSelection::parse(&states, false) {
                Ok(sel) => sel,
                Err(err) => {
                    eprintln!("error: {err}");
                    return ExitCode::FAILURE;
                }
            };
            let config = Arc::new(AppConfig::from_env());
            let http = match config.build_http_client() {
                Ok(client) => client,
                Err(err) => {
                    eprintln!("error: failed to build HTTP client: {err}");
                    return ExitCode::FAILURE;
                }
            };
            let ctx = AdapterContext {
                http,
                config: Arc::clone(&config),
                now_utc: Utc::now(),
            };
            let fuel_adapters = adapters::build_fuel_adapters();
            let tgp_adapter = adapters::build_tgp_adapter();

            let (batch, run_status) =
                runner::run_collection(&ctx, &fuel_adapters, Some(&tgp_adapter), &selection, None)
                    .await;

            println!(
                "smoke stations={} prices={} tgp_records={} warnings={}",
                batch.stations.len(),
                batch.prices.len(),
                batch.tgp_records.len(),
                batch.warnings.len()
            );
            print_status_summary(&run_status);

            if run_status.overall_status == OverallStatus::Ok {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Commands::HfPull {
            repo,
            data_dir,
            rollups_dir,
            status_file,
        } => {
            let config = AppConfig::from_env();
            let http = match config.build_http_client() {
                Ok(client) => client,
                Err(err) => {
                    eprintln!("error: failed to build HTTP client: {err}");
                    return ExitCode::FAILURE;
                }
            };
            match pipeline::hf_sync::hf_pull(
                &http,
                &config,
                repo.as_deref(),
                &data_dir,
                rollups_dir.as_deref(),
                status_file.as_deref(),
            )
            .await
            {
                Ok(count) => {
                    println!("pulled {count} file(s) from Hugging Face");
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("error: hf-pull failed: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::HfPush {
            repo,
            data_dir,
            rollups_dir,
            status_file,
            commit_message,
            skip_if_no_token,
        } => {
            let config = AppConfig::from_env();
            let http = match config.build_http_client() {
                Ok(client) => client,
                Err(err) => {
                    eprintln!("error: failed to build HTTP client: {err}");
                    return ExitCode::FAILURE;
                }
            };
            match pipeline::hf_sync::hf_push(
                &http,
                &config,
                repo.as_deref(),
                &data_dir,
                rollups_dir.as_deref(),
                status_file.as_deref(),
                commit_message.as_deref(),
                skip_if_no_token,
            )
            .await
            {
                Ok(count) => {
                    println!("pushed {count} file(s) to Hugging Face");
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("error: hf-push failed: {err}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    init_tracing();
    let cli = Cli::parse();
    run(cli).await
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use chrono::{TimeZone, Utc};
    use tempfile::NamedTempFile;

    use super::*;
    use au_fuel_archive::model::{AdapterHealth, AdapterStatus};

    #[test]
    fn cli_parses_collect_contract() {
        let cli = Cli::try_parse_from([
            "au-fuel-collector",
            "collect",
            "--states",
            "NSW,TAS",
            "--with-tgp",
            "--data-dir",
            "/tmp/data",
            "--rollups-dir",
            "/tmp/rollups",
            "--status-file",
            "/tmp/status.json",
        ])
        .unwrap();

        match cli.command {
            Commands::Collect {
                states,
                with_tgp,
                data_dir,
                rollups_dir,
                status_file,
            } => {
                assert_eq!(states, "NSW,TAS");
                assert!(with_tgp);
                assert_eq!(data_dir, PathBuf::from("/tmp/data"));
                assert_eq!(rollups_dir, PathBuf::from("/tmp/rollups"));
                assert_eq!(status_file, PathBuf::from("/tmp/status.json"));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn cli_parses_rollup_smoke_status_and_hf_contracts() {
        let rollup = Cli::try_parse_from([
            "au-fuel-collector",
            "rollup",
            "--data-dir",
            "./d",
            "--rollups-dir",
            "./r",
        ])
        .unwrap();
        assert!(matches!(rollup.command, Commands::Rollup { .. }));

        let smoke =
            Cli::try_parse_from(["au-fuel-collector", "smoke", "--states", "WA,TGP"]).unwrap();
        match smoke.command {
            Commands::Smoke { states } => assert_eq!(states, "WA,TGP"),
            other => panic!("unexpected command: {other:?}"),
        }

        let status = Cli::try_parse_from([
            "au-fuel-collector",
            "status",
            "--status-file",
            "./status.json",
            "--fail-threshold",
            "3",
        ])
        .unwrap();
        match status.command {
            Commands::Status {
                status_file,
                fail_threshold,
            } => {
                assert_eq!(status_file, PathBuf::from("./status.json"));
                assert_eq!(fail_threshold, Some(3));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        assert!(
            Cli::try_parse_from(["au-fuel-collector", "status", "--fail-threshold", "0"]).is_err()
        );
        assert!(
            Cli::try_parse_from(["au-fuel-collector", "status", "--fail-threshold", "1"]).is_ok()
        );

        let pull = Cli::try_parse_from([
            "au-fuel-collector",
            "hf-pull",
            "--repo",
            "au-fuel-archive/au-fuel-prices",
            "--data-dir",
            "./data",
        ])
        .unwrap();
        assert!(matches!(pull.command, Commands::HfPull { .. }));

        let push = Cli::try_parse_from([
            "au-fuel-collector",
            "hf-push",
            "--repo",
            "au-fuel-archive/au-fuel-prices",
            "--data-dir",
            "./data",
            "--commit-message",
            "daily update",
        ])
        .unwrap();
        assert!(matches!(push.command, Commands::HfPush { .. }));
    }

    #[test]
    fn status_command_evaluates_overall_error_and_fail_threshold() {
        let dt = Utc.with_ymd_and_hms(2026, 12, 15, 7, 0, 0).unwrap();
        let mut adapters = BTreeMap::new();
        adapters.insert(
            "NSW".to_string(),
            AdapterStatus {
                state: "NSW".to_string(),
                status: AdapterHealth::Ok,
                station_count: 200,
                price_count: 600,
                changed_events: 10,
                consecutive_failures: 0,
                last_success_utc: Some(dt),
                last_error: None,
            },
        );
        adapters.insert(
            "VIC".to_string(),
            AdapterStatus {
                state: "VIC".to_string(),
                status: AdapterHealth::Error,
                station_count: 0,
                price_count: 0,
                changed_events: 0,
                consecutive_failures: 3,
                last_success_utc: Some(dt),
                last_error: Some("429".to_string()),
            },
        );

        let degraded = RunStatus {
            generated_at_utc: dt,
            overall_status: OverallStatus::Degraded,
            adapters: adapters.clone(),
        };
        let file = NamedTempFile::new().unwrap();
        fs::write(
            file.path(),
            serde_json::to_string_pretty(&degraded).unwrap(),
        )
        .unwrap();

        let (_, fail_none) = load_and_check_status(file.path(), None).unwrap();
        assert!(!fail_none);

        let (_, fail_4) = load_and_check_status(file.path(), Some(4)).unwrap();
        assert!(!fail_4);

        let (_, fail_3) = load_and_check_status(file.path(), Some(3)).unwrap();
        assert!(fail_3);

        let error_status = RunStatus {
            generated_at_utc: dt,
            overall_status: OverallStatus::Error,
            adapters,
        };
        fs::write(
            file.path(),
            serde_json::to_string_pretty(&error_status).unwrap(),
        )
        .unwrap();
        let (_, fail_overall) = load_and_check_status(file.path(), None).unwrap();
        assert!(fail_overall);
    }

    #[test]
    fn cli_parses_hf_optional_repo_and_rollup_status_flags() {
        let pull = Cli::try_parse_from([
            "au-fuel-collector",
            "hf-pull",
            "--data-dir",
            "./data",
            "--rollups-dir",
            "./rollups",
            "--status-file",
            "./status.json",
        ])
        .unwrap();
        match pull.command {
            Commands::HfPull {
                repo,
                data_dir,
                rollups_dir,
                status_file,
            } => {
                assert!(repo.is_none());
                assert_eq!(data_dir, PathBuf::from("./data"));
                assert_eq!(rollups_dir, Some(PathBuf::from("./rollups")));
                assert_eq!(status_file, Some(PathBuf::from("./status.json")));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let push = Cli::try_parse_from([
            "au-fuel-collector",
            "hf-push",
            "--data-dir",
            "./data",
            "--rollups-dir",
            "./rollups",
            "--status-file",
            "./status.json",
            "--skip-if-no-token",
        ])
        .unwrap();
        match push.command {
            Commands::HfPush {
                repo,
                data_dir,
                rollups_dir,
                status_file,
                commit_message,
                skip_if_no_token,
            } => {
                assert!(repo.is_none());
                assert_eq!(data_dir, PathBuf::from("./data"));
                assert_eq!(rollups_dir, Some(PathBuf::from("./rollups")));
                assert_eq!(status_file, Some(PathBuf::from("./status.json")));
                assert!(commit_message.is_none());
                assert!(skip_if_no_token);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }
}
