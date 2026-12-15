use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::fs;
use std::path::{Component, Path, PathBuf};

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::AppConfig;
use crate::pipeline::{parquet_io, PipelineError};

const HF_USER_AGENT: &str = "au-fuel-archive/0.1";

#[derive(Debug, Deserialize)]
struct HfTreeEntry {
    #[serde(rename = "type")]
    entry_type: String,
    path: String,
}

#[derive(Debug, Serialize)]
struct PreuploadRequest<'a> {
    files: Vec<PreuploadFileReq<'a>>,
}

#[derive(Debug, Serialize)]
struct PreuploadFileReq<'a> {
    path: &'a str,
    size: usize,
    sample: String,
    oid: &'a str,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PreuploadResponse {
    #[serde(default)]
    files: Vec<PreuploadFileResp>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PreuploadFileResp {
    path: String,
    #[serde(default)]
    upload_mode: Option<String>,
    #[serde(default)]
    should_ignore: bool,
    #[serde(default)]
    oid: Option<String>,
    #[serde(default)]
    upload_url: Option<String>,
}

#[derive(Debug, Serialize)]
struct LfsBatchRequest<'a> {
    operation: &'a str,
    transfers: [&'a str; 1],
    objects: [LfsBatchObjectReq<'a>; 1],
}

#[derive(Debug, Serialize)]
struct LfsBatchObjectReq<'a> {
    oid: &'a str,
    size: usize,
}

#[derive(Debug, Deserialize)]
struct LfsBatchResponse {
    #[serde(default)]
    objects: Vec<LfsBatchObjectResp>,
}

#[derive(Debug, Deserialize)]
struct LfsBatchObjectResp {
    #[serde(default)]
    oid: Option<String>,
    #[serde(default)]
    actions: Option<LfsBatchActions>,
    #[serde(default)]
    error: Option<LfsBatchError>,
}

#[derive(Debug, Deserialize)]
struct LfsBatchActions {
    #[serde(default)]
    upload: Option<LfsUploadAction>,
}

#[derive(Debug, Deserialize)]
struct LfsUploadAction {
    href: String,
    #[serde(default)]
    header: HashMap<String, String>,
}

#[derive(Debug, Deserialize)]
struct LfsBatchError {
    code: Option<u16>,
    message: Option<String>,
}

struct LocalUploadFile {
    remote_path: String,
    bytes: Vec<u8>,
    sha256_hex: String,
    sample_b64: String,
}

fn sanitize_message(msg: &str, token: Option<&str>) -> String {
    let mut cleaned = msg.split_whitespace().collect::<Vec<_>>().join(" ");
    if let Some(tok) = token {
        let trimmed = tok.trim();
        if !trimmed.is_empty() {
            cleaned = cleaned.replace(trimmed, "[REDACTED]");
        }
    }
    if cleaned.len() > 300 {
        let mut end = 300;
        while end > 0 && !cleaned.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}...", &cleaned[..end])
    } else {
        cleaned
    }
}

fn percent_encode_segment(seg: &str) -> String {
    let mut out = String::with_capacity(seg.len());
    for &b in seg.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'=') {
            out.push(b as char);
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

fn encode_repo_path(repo: &str) -> Result<String, PipelineError> {
    let segments: Vec<String> = repo
        .trim()
        .split('/')
        .filter(|s| !s.is_empty())
        .map(percent_encode_segment)
        .collect();
    if segments.is_empty() {
        return Err(PipelineError::InvalidData(
            "HF repository name cannot be empty".to_string(),
        ));
    }
    Ok(segments.join("/"))
}

fn encode_remote_file_path(rel_path: &str) -> String {
    rel_path
        .split('/')
        .filter(|s| !s.is_empty())
        .map(percent_encode_segment)
        .collect::<Vec<_>>()
        .join("/")
}

fn validate_safe_rel_path(rel_path: &str) -> Result<PathBuf, PipelineError> {
    if rel_path.is_empty()
        || rel_path.starts_with('/')
        || rel_path.starts_with('\\')
        || rel_path.contains('\\')
    {
        return Err(PipelineError::InvalidData(format!(
            "unsafe remote path: {rel_path}"
        )));
    }

    let mut clean = PathBuf::new();
    for comp in Path::new(rel_path).components() {
        match comp {
            Component::Normal(part) => clean.push(part),
            Component::ParentDir
            | Component::RootDir
            | Component::Prefix(_)
            | Component::CurDir => {
                return Err(PipelineError::InvalidData(format!(
                    "unsafe remote path traversal component in: {rel_path}"
                )));
            }
        }
    }

    if clean.as_os_str().is_empty() {
        return Err(PipelineError::InvalidData(format!(
            "empty remote path: {rel_path}"
        )));
    }
    Ok(clean)
}

fn destination_for_remote(
    rel_path: &str,
    data_dir: &Path,
    rollups_dir: Option<&Path>,
    status_file: Option<&Path>,
) -> Result<Option<PathBuf>, PipelineError> {
    let clean_rel = validate_safe_rel_path(rel_path)?;

    if rel_path == "status.json" {
        return Ok(status_file.map(Path::to_path_buf));
    }

    if let Some(sub) = rel_path.strip_prefix("rollups/") {
        if let Some(rd) = rollups_dir {
            let sub_clean = validate_safe_rel_path(sub)?;
            return Ok(Some(rd.join(sub_clean)));
        }
        return Ok(None);
    }

    let is_data_parquet = matches!(
        rel_path,
        "stations.parquet" | "latest_state.parquet" | "tgp_daily.parquet"
    ) || (rel_path.starts_with("price_events/")
        && rel_path.ends_with(".parquet"));

    if is_data_parquet {
        Ok(Some(data_dir.join(clean_rel)))
    } else {
        Ok(None)
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        let _ = write!(out, "{b:02x}");
    }
    out
}

async fn check_hf_response(
    resp: reqwest::Response,
    context: &str,
    token: Option<&str>,
) -> Result<reqwest::Response, PipelineError> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let body = resp.text().await.unwrap_or_default();
    let sanitized = sanitize_message(&body, token);
    let message = if sanitized.is_empty() {
        format!("{context}: HTTP {}", status.as_u16())
    } else {
        format!("{context}: HTTP {} ({sanitized})", status.as_u16())
    };
    Err(PipelineError::HfSync {
        status: Some(status.as_u16()),
        message,
    })
}

fn map_reqwest_hf_error(err: reqwest::Error, context: &str, token: Option<&str>) -> PipelineError {
    PipelineError::HfSync {
        status: err.status().map(|s| s.as_u16()),
        message: format!("{context}: {}", sanitize_message(&err.to_string(), token)),
    }
}

fn collect_files_recursive(
    root: &Path,
    dir: &Path,
    ext_filter: &str,
    out: &mut Vec<(PathBuf, String)>,
) -> Result<(), PipelineError> {
    if !dir.exists() {
        return Ok(());
    }
    let mut entries = Vec::new();
    for entry_res in fs::read_dir(dir)? {
        entries.push(entry_res?.path());
    }
    entries.sort();

    for path in entries {
        if path.is_dir() {
            collect_files_recursive(root, &path, ext_filter, out)?;
        } else if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some(ext_filter) {
            let rel = path
                .strip_prefix(root)
                .map_err(|e| PipelineError::InvalidData(e.to_string()))?;
            let posix = rel
                .components()
                .filter_map(|c| match c {
                    Component::Normal(s) => s.to_str(),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("/");
            out.push((path, posix));
        }
    }
    Ok(())
}

fn collect_upload_files(
    data_dir: &Path,
    rollups_dir: Option<&Path>,
    status_file: Option<&Path>,
) -> Result<Vec<LocalUploadFile>, PipelineError> {
    let mut by_remote: BTreeMap<String, PathBuf> = BTreeMap::new();

    if data_dir.is_dir() {
        for name in [
            "stations.parquet",
            "latest_state.parquet",
            "tgp_daily.parquet",
        ] {
            let candidate = data_dir.join(name);
            if candidate.is_file() {
                by_remote.insert(name.to_string(), candidate);
            }
        }
        let events_dir = data_dir.join("price_events");
        if events_dir.is_dir() {
            let mut event_files = Vec::new();
            collect_files_recursive(data_dir, &events_dir, "parquet", &mut event_files)?;
            for (local_path, rel_posix) in event_files {
                by_remote.insert(rel_posix, local_path);
            }
        }
    }

    if let Some(rd) = rollups_dir {
        if rd.is_dir() {
            let mut rollup_files = Vec::new();
            collect_files_recursive(rd, rd, "json", &mut rollup_files)?;
            for (local_path, rel_posix) in rollup_files {
                by_remote.insert(format!("rollups/{rel_posix}"), local_path);
            }
        }
    }

    if let Some(sf) = status_file {
        if sf.is_file() {
            by_remote.insert("status.json".to_string(), sf.to_path_buf());
        }
    }

    let mut out = Vec::with_capacity(by_remote.len());
    for (remote_path, local_path) in by_remote {
        let bytes = fs::read(&local_path)?;
        let sample_len = bytes.len().min(512);
        let sample_b64 = BASE64_STANDARD.encode(&bytes[..sample_len]);
        let digest = sha256_hex(&bytes);
        out.push(LocalUploadFile {
            remote_path,
            bytes,
            sha256_hex: digest,
            sample_b64,
        });
    }

    Ok(out)
}

pub async fn hf_pull(
    http: &reqwest::Client,
    config: &AppConfig,
    repo_override: Option<&str>,
    data_dir: &Path,
    rollups_dir: Option<&Path>,
    status_file: Option<&Path>,
) -> Result<usize, PipelineError> {
    let repo = repo_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&config.hf.repo);
    let encoded_repo = encode_repo_path(repo)?;
    let base = config.hf.base_url.trim_end_matches('/');
    let token = config
        .hf
        .token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let tree_url = format!("{base}/api/datasets/{encoded_repo}/tree/main?recursive=true");
    let mut req = http.get(&tree_url).header(USER_AGENT, HF_USER_AGENT);
    if let Some(tok) = token {
        req = req.header(AUTHORIZATION, format!("Bearer {tok}"));
    }

    let resp = req
        .send()
        .await
        .map_err(|e| map_reqwest_hf_error(e, "tree listing failed", token))?;

    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        tracing::info!(
            repo,
            "HF dataset repo/tree returned 404; treating as cold start"
        );
        return Ok(0);
    }

    let ok_resp = check_hf_response(resp, "tree listing failed", token).await?;
    let entries: Vec<HfTreeEntry> = ok_resp
        .json()
        .await
        .map_err(|e| map_reqwest_hf_error(e, "failed to parse tree response", token))?;

    let mut files: Vec<String> = entries
        .into_iter()
        .filter(|e| e.entry_type == "file" && !e.path.is_empty())
        .map(|e| e.path)
        .collect();
    files.sort();

    if files.is_empty() {
        tracing::info!(repo, "HF dataset tree is empty; cold start");
        return Ok(0);
    }

    let mut downloaded = 0usize;
    for rel_path in files {
        let Some(dest) = destination_for_remote(&rel_path, data_dir, rollups_dir, status_file)?
        else {
            continue;
        };

        let encoded_file = encode_remote_file_path(&rel_path);
        let dl_url = format!("{base}/datasets/{encoded_repo}/resolve/main/{encoded_file}");
        let mut dl_req = http.get(&dl_url).header(USER_AGENT, HF_USER_AGENT);
        if let Some(tok) = token {
            dl_req = dl_req.header(AUTHORIZATION, format!("Bearer {tok}"));
        }

        let dl_resp = dl_req
            .send()
            .await
            .map_err(|e| map_reqwest_hf_error(e, &format!("download {rel_path}"), token))?;
        let dl_ok = check_hf_response(dl_resp, &format!("download {rel_path}"), token).await?;
        let bytes = dl_ok
            .bytes()
            .await
            .map_err(|e| map_reqwest_hf_error(e, &format!("read body {rel_path}"), token))?;

        parquet_io::atomic_write_bytes(&dest, &bytes)?;
        downloaded += 1;
    }

    Ok(downloaded)
}

#[allow(clippy::too_many_arguments)]
pub async fn hf_push(
    http: &reqwest::Client,
    config: &AppConfig,
    repo_override: Option<&str>,
    data_dir: &Path,
    rollups_dir: Option<&Path>,
    status_file: Option<&Path>,
    commit_message: Option<&str>,
    skip_if_no_token: bool,
) -> Result<usize, PipelineError> {
    let token = match config
        .hf
        .token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(t) => t,
        None => {
            if skip_if_no_token {
                tracing::info!("HF_TOKEN not configured; --skip-if-no-token active, skipping push");
                return Ok(0);
            }
            return Err(PipelineError::HfSync {
                status: None,
                message: "HF_TOKEN is required for hf-push".to_string(),
            });
        }
    };

    let repo = repo_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&config.hf.repo);
    let encoded_repo = encode_repo_path(repo)?;
    let base = config.hf.base_url.trim_end_matches('/');

    let files = collect_upload_files(data_dir, rollups_dir, status_file)?;
    if files.is_empty() {
        tracing::info!(repo, "no dataset, rollup, or status files found to push");
        return Ok(0);
    }

    // Step 1: Preupload
    let preupload_url = format!("{base}/api/datasets/{encoded_repo}/preupload/main");
    let preupload_req = PreuploadRequest {
        files: files
            .iter()
            .map(|f| PreuploadFileReq {
                path: &f.remote_path,
                size: f.bytes.len(),
                sample: f.sample_b64.clone(),
                oid: &f.sha256_hex,
            })
            .collect(),
    };

    let pre_resp = http
        .post(&preupload_url)
        .header(USER_AGENT, HF_USER_AGENT)
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .json(&preupload_req)
        .send()
        .await
        .map_err(|e| map_reqwest_hf_error(e, "preupload failed", Some(token)))?;
    let pre_ok = check_hf_response(pre_resp, "preupload failed", Some(token)).await?;
    let pre_info: PreuploadResponse = pre_ok
        .json()
        .await
        .map_err(|e| map_reqwest_hf_error(e, "failed to parse preupload response", Some(token)))?;

    let pre_by_path: HashMap<String, PreuploadFileResp> = pre_info
        .files
        .into_iter()
        .map(|entry| (entry.path.clone(), entry))
        .collect();

    let summary = commit_message
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Update au-fuel-archive dataset");

    let mut ndjson_lines = Vec::with_capacity(files.len() + 1);
    ndjson_lines.push(serde_json::to_string(&serde_json::json!({
        "key": "header",
        "value": {
            "summary": summary,
            "description": ""
        }
    }))?);

    let mut committed_count = 0usize;

    // Step 2: Upload LFS blobs (uploadUrl or Git LFS batch fallback) & build NDJSON ops
    for file in &files {
        let pre_entry = pre_by_path.get(&file.remote_path);
        if pre_entry.is_some_and(|e| e.should_ignore) {
            continue;
        }

        let is_lfs = pre_entry
            .and_then(|e| e.upload_mode.as_deref())
            .is_some_and(|m| m.eq_ignore_ascii_case("lfs"));

        if is_lfs {
            let oid = pre_entry
                .and_then(|e| e.oid.as_deref())
                .filter(|s| !s.is_empty())
                .unwrap_or(&file.sha256_hex);

            if let Some(upload_url) = pre_entry
                .and_then(|e| e.upload_url.as_deref())
                .filter(|s| !s.is_empty())
            {
                let up_resp = http
                    .put(upload_url)
                    .header(USER_AGENT, HF_USER_AGENT)
                    .header(AUTHORIZATION, format!("Bearer {token}"))
                    .header(CONTENT_TYPE, "application/octet-stream")
                    .body(file.bytes.clone())
                    .send()
                    .await
                    .map_err(|e| {
                        map_reqwest_hf_error(
                            e,
                            &format!("LFS upload failed for {}", file.remote_path),
                            Some(token),
                        )
                    })?;
                check_hf_response(
                    up_resp,
                    &format!("LFS upload failed for {}", file.remote_path),
                    Some(token),
                )
                .await?;
            } else {
                let batch_url =
                    format!("{base}/datasets/{encoded_repo}.git/info/lfs/objects/batch");
                let batch_req = LfsBatchRequest {
                    operation: "upload",
                    transfers: ["basic"],
                    objects: [LfsBatchObjectReq {
                        oid,
                        size: file.bytes.len(),
                    }],
                };
                let batch_resp = http
                    .post(&batch_url)
                    .header(USER_AGENT, HF_USER_AGENT)
                    .header(AUTHORIZATION, format!("Bearer {token}"))
                    .header(ACCEPT, "application/vnd.git-lfs+json")
                    .header(CONTENT_TYPE, "application/vnd.git-lfs+json")
                    .json(&batch_req)
                    .send()
                    .await
                    .map_err(|e| {
                        map_reqwest_hf_error(
                            e,
                            &format!("LFS batch failed for {}", file.remote_path),
                            Some(token),
                        )
                    })?;
                let batch_ok = check_hf_response(
                    batch_resp,
                    &format!("LFS batch failed for {}", file.remote_path),
                    Some(token),
                )
                .await?;
                let batch_data: LfsBatchResponse = batch_ok.json().await.map_err(|e| {
                    map_reqwest_hf_error(e, "failed to parse LFS batch response", Some(token))
                })?;

                let obj = batch_data
                    .objects
                    .iter()
                    .find(|o| o.oid.as_deref() == Some(oid))
                    .ok_or_else(|| PipelineError::HfSync {
                        status: None,
                        message: format!(
                            "LFS batch response missing matching object for OID {oid} ({})",
                            file.remote_path
                        ),
                    })?;

                if let Some(err) = &obj.error {
                    return Err(PipelineError::HfSync {
                        status: err.code,
                        message: sanitize_message(
                            err.message.as_deref().unwrap_or("LFS batch object error"),
                            Some(token),
                        ),
                    });
                }
                if let Some(upload) = obj.actions.as_ref().and_then(|a| a.upload.as_ref()) {
                    let mut put_req = http
                        .put(&upload.href)
                        .header(USER_AGENT, HF_USER_AGENT)
                        .body(file.bytes.clone());
                    for (k, v) in &upload.header {
                        put_req = put_req.header(k.as_str(), v.as_str());
                    }
                    let put_resp = put_req.send().await.map_err(|e| {
                        map_reqwest_hf_error(
                            e,
                            &format!("LFS action upload failed for {}", file.remote_path),
                            Some(token),
                        )
                    })?;
                    check_hf_response(
                        put_resp,
                        &format!("LFS action upload failed for {}", file.remote_path),
                        Some(token),
                    )
                    .await?;
                }
            }

            ndjson_lines.push(serde_json::to_string(&serde_json::json!({
                "key": "lfsFile",
                "value": {
                    "path": file.remote_path,
                    "algo": "sha256",
                    "oid": oid,
                    "size": file.bytes.len()
                }
            }))?);
        } else {
            let content_b64 = BASE64_STANDARD.encode(&file.bytes);
            ndjson_lines.push(serde_json::to_string(&serde_json::json!({
                "key": "file",
                "value": {
                    "path": file.remote_path,
                    "encoding": "base64",
                    "content": content_b64
                }
            }))?);
        }

        committed_count += 1;
    }

    if committed_count == 0 {
        tracing::info!(repo, "all files marked shouldIgnore by HF preupload");
        return Ok(0);
    }

    // Step 3: Commit NDJSON
    let commit_url = format!("{base}/api/datasets/{encoded_repo}/commit/main");
    let mut body = ndjson_lines.join("\n");
    body.push('\n');

    let commit_resp = http
        .post(&commit_url)
        .header(USER_AGENT, HF_USER_AGENT)
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .header(CONTENT_TYPE, "application/x-ndjson")
        .body(body)
        .send()
        .await
        .map_err(|e| map_reqwest_hf_error(e, "commit failed", Some(token)))?;
    check_hf_response(commit_resp, "commit failed", Some(token)).await?;

    Ok(committed_count)
}
