//! HTTP + WebSocket API.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use parking_lot::{Mutex, RwLock};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::engine::{self, graph, public_view, RunManager, RunStatus};
use crate::infra::{self, InfraConfig};
use crate::model::{ExecutionMode, Project};
use crate::store::{LibraryItem, Store};

pub struct AppState {
    pub store: Store,
    pub runs: Arc<RunManager>,
    pub infra: RwLock<InfraConfig>,
    pub sys: Mutex<sysinfo::System>,
}

pub type S = Arc<AppState>;

pub struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error": self.1}))).into_response()
    }
}

impl<E: Into<anyhow::Error>> From<E> for ApiError {
    fn from(e: E) -> Self {
        let e: anyhow::Error = e.into();
        let msg = format!("{e:#}");
        let code = if msg.contains("not found") { StatusCode::NOT_FOUND } else { StatusCode::BAD_REQUEST };
        ApiError(code, msg)
    }
}

type R<T> = Result<T, ApiError>;

pub fn router(state: S) -> Router {
    Router::new()
        .route("/api/health", get(|| async { Json(json!({"ok": true})) }))
        .route("/api/system", get(system))
        .route("/api/projects", get(list_projects).post(create_project))
        .route("/api/projects/import", post(import_project))
        .route("/api/projects/from-template/{tid}", post(from_template))
        .route("/api/projects/{id}", get(get_project).put(update_project).delete(delete_project))
        .route("/api/projects/{id}/duplicate", post(duplicate_project))
        .route("/api/projects/{id}/export", get(export_project))
        .route("/api/projects/{id}/versions", get(list_versions))
        .route("/api/projects/{id}/versions/{v}", get(get_version))
        .route("/api/projects/{id}/versions/{v}/restore", post(restore_version))
        .route("/api/templates", get(templates))
        .route("/api/validate", post(validate))
        .route("/api/runs", get(list_runs).post(start_run))
        .route("/api/runs/{id}", get(get_run).delete(delete_run))
        .route("/api/runs/{id}/pause", post(pause_run))
        .route("/api/runs/{id}/resume", post(resume_run))
        .route("/api/runs/{id}/stop", post(stop_run))
        .route("/api/runs/{id}/rerun", post(rerun))
        .route("/api/runs/{id}/logs", get(run_logs))
        .route("/api/runs/{id}/samples", get(run_samples))
        .route("/api/runs/{id}/files", get(run_files))
        .route("/api/runs/{id}/preview", get(run_preview))
        .route("/api/runs/{id}/download/{*path}", get(run_download))
        .route("/api/runs/{id}/trace", get(run_trace))
        .route("/api/runs/{id}/snapshot", get(run_snapshot))
        .route("/api/query", post(query))
        .route("/api/library", get(list_library).post(save_library))
        .route("/api/library/{id}", delete(delete_library))
        .route("/api/infra", get(infra_status))
        .route("/api/infra/config", get(get_infra_config).put(put_infra_config))
        .route("/api/infra/{service}/logs", get(infra_logs))
        .route("/api/infra/{service}/{action}", post(infra_action))
        .route("/api/ws", get(ws))
        .with_state(state)
}

// ---------------------------------------------------------------------------
// System
// ---------------------------------------------------------------------------

async fn system(State(s): State<S>) -> Json<Value> {
    let mut sys = s.sys.lock();
    sys.refresh_memory();
    sys.refresh_cpu_usage();
    Json(json!({
        "cpus": sys.cpus().len(),
        "cpu_usage": sys.global_cpu_usage(),
        "memory_total_mb": sys.total_memory() / 1_048_576,
        "memory_used_mb": sys.used_memory() / 1_048_576,
        "version": env!("CARGO_PKG_VERSION"),
        "data_dir": s.store.data.to_string_lossy(),
    }))
}

// ---------------------------------------------------------------------------
// Projects
// ---------------------------------------------------------------------------

async fn list_projects(State(s): State<S>) -> Json<Value> {
    Json(json!(s.store.list_projects()))
}

async fn get_project(State(s): State<S>, Path(id): Path<String>) -> R<Json<Project>> {
    Ok(Json(s.store.get_project(&id)?))
}

#[derive(Deserialize)]
struct NewProject {
    name: Option<String>,
    description: Option<String>,
    domain: Option<String>,
}

async fn create_project(State(s): State<S>, Json(b): Json<NewProject>) -> R<Json<Project>> {
    let p = Project {
        id: String::new(),
        name: b.name.unwrap_or_else(|| "Untitled simulation".into()),
        description: b.description.unwrap_or_default(),
        domain: b.domain.unwrap_or_else(|| "custom".into()),
        version: 0,
        created_at: String::new(),
        updated_at: String::new(),
        settings: Default::default(),
        workflow: Default::default(),
    };
    Ok(Json(s.store.save_project(p, Some("created"))?))
}

async fn update_project(State(s): State<S>, Path(id): Path<String>, Json(mut p): Json<Project>) -> R<Json<Project>> {
    p.id = id;
    Ok(Json(s.store.save_project(p, None)?))
}

async fn delete_project(State(s): State<S>, Path(id): Path<String>) -> R<Json<Value>> {
    s.store.delete_project(&id)?;
    Ok(Json(json!({"ok": true})))
}

async fn duplicate_project(State(s): State<S>, Path(id): Path<String>) -> R<Json<Project>> {
    let mut p = s.store.get_project(&id)?;
    p.id = String::new();
    p.created_at = String::new();
    p.name = format!("{} (copy)", p.name);
    Ok(Json(s.store.save_project(p, Some("duplicated"))?))
}

async fn export_project(State(s): State<S>, Path(id): Path<String>) -> R<Response> {
    let p = s.store.get_project(&id)?;
    let fname = format!("{}.datasim.json", p.name.replace(|c: char| !c.is_ascii_alphanumeric(), "_"));
    let body = serde_json::to_vec_pretty(&json!({"format": "datasim-project", "format_version": 1, "project": p}))?;
    Ok((
        [(header::CONTENT_TYPE, "application/json".to_string()), (header::CONTENT_DISPOSITION, format!("attachment; filename=\"{fname}\""))],
        body,
    )
        .into_response())
}

async fn import_project(State(s): State<S>, Json(v): Json<Value>) -> R<Json<Project>> {
    let pv = if v.get("format").and_then(|f| f.as_str()) == Some("datasim-project") { v["project"].clone() } else { v };
    let mut p: Project = serde_json::from_value(pv)?;
    p.id = String::new();
    p.created_at = String::new();
    Ok(Json(s.store.save_project(p, Some("imported"))?))
}

async fn list_versions(State(s): State<S>, Path(id): Path<String>) -> R<Json<Value>> {
    Ok(Json(json!(s.store.versions(&id)?)))
}

async fn get_version(State(s): State<S>, Path((id, v)): Path<(String, u32)>) -> R<Json<Project>> {
    Ok(Json(s.store.get_version(&id, v)?))
}

async fn restore_version(State(s): State<S>, Path((id, v)): Path<(String, u32)>) -> R<Json<Project>> {
    let p = s.store.get_version(&id, v)?;
    Ok(Json(s.store.save_project(p, Some(&format!("restored from v{v}")))?))
}

async fn templates(State(s): State<S>) -> Json<Value> {
    Json(json!(s.store.templates()))
}

async fn from_template(State(s): State<S>, Path(tid): Path<String>) -> R<Json<Project>> {
    let mut t = s.store.templates().into_iter().find(|t| t.id == tid).ok_or_else(|| anyhow::anyhow!("template not found"))?;
    t.id = String::new();
    t.created_at = String::new();
    Ok(Json(s.store.save_project(t, Some("created from template"))?))
}

async fn validate(Json(p): Json<Project>) -> Json<Value> {
    Json(json!(graph::analyze(&p)))
}

// ---------------------------------------------------------------------------
// Runs
// ---------------------------------------------------------------------------

#[derive(Deserialize, Default)]
struct StartRun {
    project_id: Option<String>,
    project: Option<Project>,
    #[serde(default)]
    overrides: Overrides,
}

#[derive(Deserialize, Default)]
struct Overrides {
    users: Option<u64>,
    execution_mode: Option<ExecutionMode>,
    max_records: Option<u64>,
    max_events_per_sec: Option<u64>,
    max_duration_secs: Option<u64>,
    seed: Option<u64>,
    faults_enabled: Option<bool>,
}

async fn start_run(State(s): State<S>, Json(b): Json<StartRun>) -> R<Json<Value>> {
    let mut p = match (b.project, b.project_id) {
        (Some(p), _) => p,
        (None, Some(id)) => s.store.get_project(&id)?,
        _ => return Err(ApiError(StatusCode::BAD_REQUEST, "give project_id or project".into())),
    };
    let o = b.overrides;
    if let Some(u) = o.users {
        p.settings.users = u;
    }
    if let Some(m) = o.execution_mode {
        p.settings.execution_mode = m;
    }
    if o.max_records.is_some() {
        p.settings.limits.max_records = o.max_records.filter(|x| *x > 0);
    }
    if o.max_events_per_sec.is_some() {
        p.settings.limits.max_events_per_sec = o.max_events_per_sec.filter(|x| *x > 0);
    }
    if o.max_duration_secs.is_some() {
        p.settings.limits.max_duration_secs = o.max_duration_secs.filter(|x| *x > 0);
    }
    if o.seed.is_some() {
        p.settings.seed = o.seed;
    }
    if let Some(f) = o.faults_enabled {
        p.settings.faults.enabled = f;
    }
    let infra = s.infra.read().clone();
    let run = graph::start_run(&p, &s.store.data, infra, &s.runs)?;
    Ok(Json(json!(run.summary())))
}

fn disk_summary(s: &S, id: &str) -> Option<Value> {
    let dir = s.store.run_dir(id).ok()?;
    if let Some(v) = s.store.read_json(&dir.join("summary.json")) {
        return Some(v);
    }
    // a run directory without a summary: the app stopped while it was running
    let snap: Project = serde_json::from_value(s.store.read_json(&dir.join("snapshot.json"))?).ok()?;
    Some(json!({
        "id": id, "project_id": snap.id, "project_name": snap.name, "status": "stopped", "seed": snap.settings.seed,
        "started_at": "", "ended_at": null, "elapsed_secs": 0, "generated": 0, "written": 0, "failed": 0,
        "nodes": {}, "edges": {}, "outputs": {}, "interrupted": true
    }))
}

async fn list_runs(State(s): State<S>) -> Json<Value> {
    let mut out: BTreeMap<String, Value> = BTreeMap::new();
    for id in s.store.run_ids() {
        if let Some(v) = disk_summary(&s, &id) {
            out.insert(id, v);
        }
    }
    for r in s.runs.all() {
        out.insert(r.id.clone(), json!(r.summary()));
    }
    let mut v: Vec<Value> = out.into_values().collect();
    v.sort_by(|a, b| b["started_at"].as_str().unwrap_or("").cmp(a["started_at"].as_str().unwrap_or("")));
    // keep the payload light
    for x in v.iter_mut() {
        if let Some(o) = x.as_object_mut() {
            o.remove("edges");
            o.remove("nodes");
        }
    }
    Json(json!(v))
}

async fn get_run(State(s): State<S>, Path(id): Path<String>) -> R<Json<Value>> {
    let dir = s.store.run_dir(&id)?;
    let (mut sum, schemas) = match s.runs.get(&id) {
        Some(r) => (json!(r.summary()), json!(*r.schemas.lock())),
        None => (
            disk_summary(&s, &id).ok_or_else(|| anyhow::anyhow!("run not found"))?,
            s.store.read_json(&dir.join("schemas.json")).unwrap_or(json!({})),
        ),
    };
    sum["schemas"] = schemas;
    Ok(Json(sum))
}

async fn delete_run(State(s): State<S>, Path(id): Path<String>) -> R<Json<Value>> {
    if let Some(r) = s.runs.get(&id) {
        if r.is_active() {
            return Err(ApiError(StatusCode::CONFLICT, "stop the run before deleting it".into()));
        }
        s.runs.remove(&id);
    }
    let dir = s.store.run_dir(&id)?;
    if dir.exists() {
        std::fs::remove_dir_all(dir)?;
    }
    Ok(Json(json!({"ok": true})))
}

fn live(s: &S, id: &str) -> R<Arc<engine::RunState>> {
    s.runs.get(id).ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "run is not active".into()))
}

async fn pause_run(State(s): State<S>, Path(id): Path<String>) -> R<Json<Value>> {
    let r = live(&s, &id)?;
    if r.status() == RunStatus::Running {
        r.pause_tx.send_replace(true);
        *r.status.lock() = RunStatus::Paused;
        r.log("info", None, "paused (state kept in memory)");
    }
    Ok(Json(json!(r.summary())))
}

async fn resume_run(State(s): State<S>, Path(id): Path<String>) -> R<Json<Value>> {
    let r = live(&s, &id)?;
    if r.status() == RunStatus::Paused {
        r.pause_tx.send_replace(false);
        *r.status.lock() = RunStatus::Running;
        r.log("info", None, "resumed");
    }
    Ok(Json(json!(r.summary())))
}

async fn stop_run(State(s): State<S>, Path(id): Path<String>) -> R<Json<Value>> {
    let r = live(&s, &id)?;
    if r.is_active() {
        r.user_stopped.store(true, std::sync::atomic::Ordering::Relaxed);
        r.pause_tx.send_replace(false);
        *r.status.lock() = RunStatus::Stopping;
        r.log("info", None, "stop requested: sources stop, in-flight records are flushed");
        r.cancel.cancel();
    }
    Ok(Json(json!(r.summary())))
}

async fn rerun(State(s): State<S>, Path(id): Path<String>) -> R<Json<Value>> {
    let dir = s.store.run_dir(&id)?;
    let snap: Project = serde_json::from_value(s.store.read_json(&dir.join("snapshot.json")).ok_or_else(|| anyhow::anyhow!("snapshot not found"))?)?;
    let infra = s.infra.read().clone();
    let run = graph::start_run(&snap, &s.store.data, infra, &s.runs)?;
    run.log("info", None, format!("re-run of {id} with the same configuration snapshot and seed"));
    Ok(Json(json!(run.summary())))
}

async fn run_snapshot(State(s): State<S>, Path(id): Path<String>) -> R<Json<Value>> {
    let dir = s.store.run_dir(&id)?;
    Ok(Json(s.store.read_json(&dir.join("snapshot.json")).ok_or_else(|| anyhow::anyhow!("snapshot not found"))?))
}

async fn run_logs(State(s): State<S>, Path(id): Path<String>) -> R<Json<Value>> {
    if let Some(r) = s.runs.get(&id) {
        let l: Vec<_> = r.logs.lock().iter().cloned().collect();
        return Ok(Json(json!(l)));
    }
    let dir = s.store.run_dir(&id)?;
    Ok(Json(s.store.read_json(&dir.join("logs.json")).unwrap_or(json!([]))))
}

#[derive(Deserialize)]
struct SampleQ {
    node: Option<String>,
    edge: Option<String>,
}

async fn run_samples(State(s): State<S>, Path(id): Path<String>, Query(q): Query<SampleQ>) -> R<Json<Value>> {
    if let Some(r) = s.runs.get(&id) {
        if let Some(e) = q.edge.and_then(|e| r.edges.get(&e).cloned()) {
            let v: Vec<_> = e.samples.lock().iter().rev().take(25).map(public_view).collect();
            return Ok(Json(json!(v)));
        }
        if let Some(n) = q.node.and_then(|n| r.nodes.get(&n).cloned()) {
            let v: Vec<_> = n.samples.lock().iter().rev().take(25).map(public_view).collect();
            return Ok(Json(json!(v)));
        }
        return Ok(Json(json!([])));
    }
    let dir = s.store.run_dir(&id)?;
    let all = s.store.read_json(&dir.join("samples.json")).unwrap_or(json!({}));
    let v = q.node.and_then(|n| all.get(&n).cloned()).unwrap_or(json!([]));
    let v: Vec<Value> = v.as_array().cloned().unwrap_or_default().into_iter().rev().take(25).collect();
    Ok(Json(json!(v)))
}

fn walk_files(root: &std::path::Path) -> Vec<(String, u64)> {
    let mut out = vec![];
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        if let Ok(rd) = std::fs::read_dir(&d) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    stack.push(p);
                } else if let Ok(rel) = p.strip_prefix(root) {
                    out.push((rel.to_string_lossy().to_string(), e.metadata().map(|m| m.len()).unwrap_or(0)));
                }
            }
        }
    }
    out.sort();
    out
}

async fn run_files(State(s): State<S>, Path(id): Path<String>) -> R<Json<Value>> {
    let root = s.store.run_dir(&id)?.join("outputs");
    let files: Vec<Value> = walk_files(&root).into_iter().map(|(p, sz)| json!({"path": p, "size": sz})).collect();
    Ok(Json(json!(files)))
}

fn resolve_output(s: &S, id: &str, rel: &str) -> R<std::path::PathBuf> {
    let root = s.store.run_dir(id)?.join("outputs");
    if rel.contains("..") || rel.starts_with('/') {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid path".into()));
    }
    let p = root.join(rel);
    if !p.is_file() {
        return Err(ApiError(StatusCode::NOT_FOUND, "file not found".into()));
    }
    Ok(p)
}

async fn run_download(State(s): State<S>, Path((id, path)): Path<(String, String)>) -> R<Response> {
    let p = resolve_output(&s, &id, &path)?;
    let f = tokio::fs::File::open(&p).await?;
    let body = axum::body::Body::from_stream(tokio_util::io::ReaderStream::new(f));
    let name = p.file_name().map(|x| x.to_string_lossy().to_string()).unwrap_or_default();
    Ok((
        [(header::CONTENT_TYPE, "application/octet-stream".to_string()), (header::CONTENT_DISPOSITION, format!("attachment; filename=\"{name}\""))],
        body,
    )
        .into_response())
}

#[derive(Deserialize)]
struct PreviewQ {
    path: String,
    limit: Option<usize>,
}

async fn run_preview(State(s): State<S>, Path(id): Path<String>, Query(q): Query<PreviewQ>) -> R<Json<Value>> {
    let p = resolve_output(&s, &id, &q.path)?;
    let limit = q.limit.unwrap_or(50).min(1000);
    let ext = p.extension().map(|x| x.to_string_lossy().to_string()).unwrap_or_default();
    let rows: Vec<Value> = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<Value>> {
        use std::io::BufRead;
        Ok(match ext.as_str() {
            "jsonl" | "json" => std::io::BufReader::new(std::fs::File::open(&p)?)
                .lines()
                .take(limit)
                .filter_map(|l| l.ok())
                .map(|l| serde_json::from_str(&l).unwrap_or_else(|_| json!({"_corrupted_line": l})))
                .collect(),
            "csv" => {
                let mut rd = csv::Reader::from_path(&p)?;
                let headers = rd.headers()?.clone();
                rd.records()
                    .take(limit)
                    .filter_map(|r| r.ok())
                    .map(|r| Value::Object(headers.iter().zip(r.iter()).map(|(h, v)| (h.to_string(), json!(v))).collect()))
                    .collect()
            }
            "avro" => {
                let rd = apache_avro::Reader::new(std::fs::File::open(&p)?)?;
                rd.take(limit)
                    .filter_map(|r| r.ok())
                    .filter_map(|v| apache_avro::from_value::<Value>(&v).ok())
                    .map(unwrap_unions)
                    .collect()
            }
            "parquet" => {
                let q = format!("SELECT * FROM read_parquet({}) LIMIT {limit}", engine::duck::sql_str(&p.to_string_lossy()));
                let conn = super::engine::duck::offline(duckdb::Connection::open_in_memory()?)?;
                let mut st = conn.prepare(&format!("SELECT to_json(t)::VARCHAR FROM ({q}) t"))?;
                let rows = st.query_map([], |r| r.get::<_, String>(0))?.filter_map(|r| r.ok()).filter_map(|s| serde_json::from_str(&s).ok()).collect();
                rows
            }
            "avsc" => vec![serde_json::from_slice(&std::fs::read(&p)?)?],
            _ => vec![],
        })
    })
    .await??;
    Ok(Json(json!(rows)))
}

fn unwrap_unions(v: Value) -> Value {
    v
}

#[derive(Deserialize)]
struct TraceQ {
    q: String,
}

/// Find records containing an identifier (event_id, correlation_id, customer_id…)
/// across the run's samples and JSON/CSV/Parquet output files.
async fn run_trace(State(s): State<S>, Path(id): Path<String>, Query(q): Query<TraceQ>) -> R<Json<Value>> {
    let needle = q.q.trim().to_string();
    if needle.len() < 3 {
        return Err(ApiError(StatusCode::BAD_REQUEST, "search for at least 3 characters".into()));
    }
    let dir = s.store.run_dir(&id)?;
    let samples: Value = match s.runs.get(&id) {
        Some(r) => json!(r.nodes.iter().map(|(k, m)| (k.clone(), m.samples.lock().iter().map(public_view).collect::<Vec<_>>())).collect::<BTreeMap<_, _>>()),
        None => s.store.read_json(&dir.join("samples.json")).unwrap_or(json!({})),
    };
    let snapshot: Option<Project> = s.store.read_json(&dir.join("snapshot.json")).and_then(|v| serde_json::from_value(v).ok());
    let labels: BTreeMap<String, String> = snapshot
        .and_then(|p| graph::flatten(&p.workflow).ok())
        .map(|w| w.nodes.into_iter().map(|n| (n.id, n.data.label)).collect())
        .unwrap_or_default();
    let n2 = needle.clone();
    let out = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<Value>> {
        use std::io::BufRead;
        let mut hits = vec![];
        let matches = |r: &Value| r.as_object().map(|o| o.values().any(|v| v.as_str() == Some(n2.as_str()) || v.to_string() == n2)).unwrap_or(false);
        let mut seen = std::collections::HashSet::new();
        // output files first (complete data), then in-memory samples
        let root = dir.join("outputs");
        let mut scanned: u64 = 0;
        for (rel, size) in walk_files(&root) {
            if !(rel.ends_with(".jsonl") || rel.ends_with(".csv") || rel.ends_with(".parquet")) || scanned > 512 * 1_048_576 {
                continue;
            }
            scanned += size;
            let path = root.join(&rel);
            if rel.ends_with(".parquet") {
                for v in engine::duck::search_parquet(&path, &n2, 300)? {
                    if matches(&v) && seen.insert(v.to_string()) {
                        hits.push(json!({"source": rel, "record": v}));
                    }
                }
            } else if rel.ends_with(".jsonl") {
                for l in std::io::BufReader::new(std::fs::File::open(&path)?).lines().map_while(Result::ok) {
                    if l.contains(&n2) {
                        if let Ok(v) = serde_json::from_str::<Value>(&l) {
                            if matches(&v) && seen.insert(v.to_string()) {
                                hits.push(json!({"source": rel, "record": v}));
                            }
                        }
                    }
                    if hits.len() >= 300 {
                        break;
                    }
                }
            } else {
                let mut rd = csv::Reader::from_path(&path)?;
                let headers = rd.headers()?.clone();
                for r in rd.records().map_while(Result::ok) {
                    if r.iter().any(|f| f == n2) {
                        let v = Value::Object(headers.iter().zip(r.iter()).map(|(h, v)| (h.to_string(), json!(v))).collect());
                        if seen.insert(v.to_string()) {
                            hits.push(json!({"source": rel, "record": v}));
                        }
                    }
                }
            }
        }
        if let Some(m) = samples.as_object() {
            for (node, recs) in m {
                for r in recs.as_array().cloned().unwrap_or_default() {
                    if matches(&r) {
                        hits.push(json!({"source": format!("sample · {}", labels.get(node).cloned().unwrap_or(node.clone())), "record": r}));
                    }
                }
            }
        }
        // order by event time when present
        hits.sort_by(|a, b| {
            let t = |x: &Value| {
                x["record"].as_object().and_then(|o| o.get("event_time").or_else(|| o.get("created_at")).and_then(|v| v.as_str()).map(String::from)).unwrap_or_default()
            };
            t(a).cmp(&t(b))
        });
        Ok(hits)
    })
    .await??;
    Ok(Json(json!({"query": needle, "matches": out})))
}

#[derive(Deserialize)]
struct QueryReq {
    target: String,
    run_id: Option<String>,
    project_id: Option<String>,
    sql: String,
    limit: Option<usize>,
}

async fn query(State(s): State<S>, Json(q): Json<QueryReq>) -> R<Json<Value>> {
    let limit = q.limit.unwrap_or(200).min(5000);
    let res = match q.target.as_str() {
        "run" => {
            let dir = s.store.run_dir(q.run_id.as_deref().unwrap_or(""))?.join("outputs");
            let sql = q.sql.clone();
            tokio::task::spawn_blocking(move || engine::duck::query_run(&dir, &sql, limit)).await??
        }
        _ => {
            let file = q
                .project_id
                .and_then(|p| s.store.get_project(&p).ok())
                .map(|p| p.settings.duckdb.file)
                .unwrap_or_else(|| "simulator.duckdb".into());
            let path = s.store.data.join("duckdb").join(file.replace(['/', '\\'], ""));
            let sql = q.sql.clone();
            tokio::task::spawn_blocking(move || engine::duck::query_file(&path, &sql, limit)).await??
        }
    };
    Ok(Json(json!(res)))
}

// ---------------------------------------------------------------------------
// Library
// ---------------------------------------------------------------------------

async fn list_library(State(s): State<S>) -> Json<Value> {
    Json(json!(s.store.library()))
}

async fn save_library(State(s): State<S>, Json(i): Json<LibraryItem>) -> R<Json<LibraryItem>> {
    Ok(Json(s.store.save_library(i)?))
}

async fn delete_library(State(s): State<S>, Path(id): Path<String>) -> R<Json<Value>> {
    s.store.delete_library(&id)?;
    Ok(Json(json!({"ok": true})))
}

// ---------------------------------------------------------------------------
// Infrastructure
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct InfraQ {
    project_id: Option<String>,
}

async fn infra_status(State(s): State<S>, Query(q): Query<InfraQ>) -> Json<Value> {
    let cfg = s.infra.read().clone();
    let file = q.project_id.and_then(|p| s.store.get_project(&p).ok()).map(|p| p.settings.duckdb.file).unwrap_or_else(|| "simulator.duckdb".into());
    Json(infra::status(&cfg, &s.store.data, &file).await)
}

async fn get_infra_config(State(s): State<S>) -> Json<InfraConfig> {
    Json(s.infra.read().clone())
}

async fn put_infra_config(State(s): State<S>, Json(c): Json<InfraConfig>) -> R<Json<InfraConfig>> {
    c.save(&s.store.data)?;
    *s.infra.write() = c.clone();
    Ok(Json(c))
}

async fn infra_action(State(s): State<S>, Path((service, action)): Path<(String, String)>) -> R<Json<Value>> {
    let cfg = s.infra.read().clone();
    let msg = infra::action(&cfg, &service, &action).await?;
    Ok(Json(json!({"ok": true, "message": msg})))
}

async fn infra_logs(State(s): State<S>, Path(service): Path<String>) -> R<Json<Value>> {
    let cfg = s.infra.read().clone();
    Ok(Json(json!(infra::logs(&cfg, &service).await?)))
}

// ---------------------------------------------------------------------------
// Live metrics over WebSocket
// ---------------------------------------------------------------------------

async fn ws(State(s): State<S>, up: WebSocketUpgrade) -> Response {
    up.on_upgrade(move |sock| ws_loop(s, sock))
}

async fn ws_loop(s: S, mut sock: WebSocket) {
    let mut prev: BTreeMap<String, (f64, u64, u64)> = BTreeMap::new();
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    let pid = sysinfo::get_current_pid().ok();
    loop {
        tick.tick().await;
        let now = std::time::Instant::now();
        let mut runs = vec![];
        for r in s.runs.all() {
            let recent = r.is_active()
                || r.ended_at.lock().as_ref().and_then(|e| chrono::DateTime::parse_from_rfc3339(e).ok()).map(|e| (chrono::Utc::now() - e.with_timezone(&chrono::Utc)).num_seconds() < 5).unwrap_or(false);
            if !recent {
                continue;
            }
            let sum = r.summary();
            let t = r.started.elapsed().as_secs_f64();
            let (pt, pg, pw) = prev.get(&r.id).cloned().unwrap_or((0.0, 0, 0));
            let dt = (t - pt).max(0.001);
            let eps = (sum.generated.saturating_sub(pg)) as f64 / dt;
            let wps = (sum.written.saturating_sub(pw)) as f64 / dt;
            prev.insert(r.id.clone(), (t, sum.generated, sum.written));
            let mut v = json!(sum);
            v["events_per_sec"] = json!(eps.round());
            v["written_per_sec"] = json!(wps.round());
            let logs: Vec<_> = r.logs.lock().iter().rev().take(30).cloned().collect();
            v["recent_logs"] = json!(logs);
            runs.push(v);
        }
        let (cpu, mem, proc_mem) = {
            let mut sys = s.sys.lock();
            sys.refresh_cpu_usage();
            sys.refresh_memory();
            let pm = pid.and_then(|p| {
                sys.refresh_processes(sysinfo::ProcessesToUpdate::Some(&[p]), true);
                sys.process(p).map(|x| x.memory() / 1_048_576)
            });
            (sys.global_cpu_usage(), sys.used_memory() / 1_048_576, pm.unwrap_or(0))
        };
        let msg = json!({"type": "metrics", "runs": runs, "system": {"cpu": cpu, "memory_used_mb": mem, "process_memory_mb": proc_mem}});
        let _ = now;
        if sock.send(Message::Text(msg.to_string().into())).await.is_err() {
            break;
        }
    }
}
