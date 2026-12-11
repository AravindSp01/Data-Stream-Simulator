//! The simulation engine: compiles a workflow graph into a streaming dataflow of
//! tokio tasks (one per node) connected by bounded channels (backpressure),
//! and tracks metrics, samples, logs and lifecycle for each run.

pub mod duck;
pub mod expr;
pub mod faults;
pub mod datagen;
pub mod graph;
pub mod incidents;
pub mod registry;
pub mod changes;
pub mod nodes;
pub mod sinks;
pub mod words;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use crate::infra::InfraConfig;
use crate::model::Project;

pub type Record = serde_json::Map<String, Value>;
pub type Batch = Vec<Record>;

/// Internal fields start with `_` and never leave the engine (e.g. `_ts`, epoch millis event time).
pub const TS: &str = "_ts";

pub fn public_view(r: &Record) -> Record {
    r.iter().filter(|(k, _)| !k.starts_with('_')).map(|(k, v)| (k.clone(), v.clone())).collect()
}

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

pub const ST_IDLE: u8 = 0;
pub const ST_RUNNING: u8 = 1;
pub const ST_DONE: u8 = 2;
pub const ST_FAILED: u8 = 3;
pub const ST_WAITING: u8 = 4;

pub struct NodeMetrics {
    pub id: String,
    pub label: String,
    pub kind: String,
    pub records_in: AtomicU64,
    pub records_out: AtomicU64,
    pub errors: AtomicU64,
    pub status: AtomicU8,
    pub samples: Mutex<VecDeque<Record>>,
}

impl NodeMetrics {
    pub fn sample(&self, batch: &[Record]) {
        let mut s = self.samples.lock();
        let take = batch.len().min(4);
        for r in &batch[batch.len() - take..] {
            if s.len() >= 200 {
                s.pop_front();
            }
            s.push_back(r.clone());
        }
    }
}

pub struct EdgeMetrics {
    pub id: String,
    pub count: AtomicU64,
    pub samples: Mutex<VecDeque<Record>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LogLine {
    pub ts: String,
    pub level: String,
    pub node: Option<String>,
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Starting,
    Running,
    Paused,
    Stopping,
    Completed,
    Stopped,
    Failed,
}

#[derive(Debug, Clone, Serialize)]
pub struct SchemaVersion {
    pub version: u32,
    pub fields: Vec<(String, String)>,
    pub at_record: u64,
    pub note: String,
}

pub struct RunState {
    pub id: String,
    pub project_id: String,
    pub project_name: String,
    pub seed: u64,
    pub started_at: String,
    pub started: Instant,
    pub ended_at: Mutex<Option<String>>,
    pub status: Mutex<RunStatus>,
    pub nodes: HashMap<String, Arc<NodeMetrics>>,
    pub edges: HashMap<String, Arc<EdgeMetrics>>,
    pub logs: Mutex<VecDeque<LogLine>>,
    pub generated: AtomicU64,
    pub written: AtomicU64,
    pub failed: AtomicU64,
    pub pause_tx: watch::Sender<bool>,
    pub cancel: CancellationToken,
    pub user_stopped: std::sync::atomic::AtomicBool,
    pub run_dir: PathBuf,
    pub schemas: Mutex<BTreeMap<String, Vec<SchemaVersion>>>,
    pub snapshot: Project,
    pub infra: InfraConfig,
    pub data_dir: PathBuf,
    pub outputs: Mutex<BTreeMap<String, String>>,
    /// Ground truth of injected faults and incidents (outputs/_answer_key/answer_key.jsonl).
    pub answer_key: Mutex<Option<std::io::BufWriter<std::fs::File>>>,
    pub answer_count: AtomicU64,
    /// false while a Kafka outage incident is in progress.
    pub kafka_up: watch::Sender<bool>,
}

impl RunState {
    /// Append entries to the run's answer key (if enabled in settings).
    pub fn answer(&self, sink: &str, entries: Vec<Value>) {
        if entries.is_empty() || !self.snapshot.settings.answer_key {
            return;
        }
        use std::io::Write;
        let mut g = self.answer_key.lock();
        if g.is_none() {
            let dir = self.run_dir.join("outputs").join("_answer_key");
            if std::fs::create_dir_all(&dir).is_err() {
                return;
            }
            match std::fs::OpenOptions::new().create(true).append(true).open(dir.join("answer_key.jsonl")) {
                Ok(f) => *g = Some(std::io::BufWriter::new(f)),
                Err(_) => return,
            }
        }
        let w = g.as_mut().unwrap();
        for mut e in entries {
            if let Some(o) = e.as_object_mut() {
                if !sink.is_empty() {
                    o.insert("sink".into(), Value::String(sink.to_string()));
                }
                let n = self.answer_count.fetch_add(1, Ordering::Relaxed) + 1;
                o.insert("entry".into(), Value::from(n));
            }
            let _ = serde_json::to_writer(&mut *w, &e);
            let _ = w.write_all(b"\n");
        }
    }

    pub fn close_answer_key(&self) {
        use std::io::Write;
        if let Some(mut w) = self.answer_key.lock().take() {
            let _ = w.flush();
        }
    }

    pub fn kafka_is_up(&self) -> bool {
        *self.kafka_up.borrow()
    }

    /// Wait until no Kafka outage is in progress (or the run is cancelled).
    pub async fn wait_kafka_up(&self) -> bool {
        let mut rx = self.kafka_up.subscribe();
        loop {
            if *rx.borrow() {
                return true;
            }
            tokio::select! {
                r = rx.changed() => { if r.is_err() { return true; } }
                _ = self.cancel.cancelled() => return false,
            }
        }
    }

    pub fn log(&self, level: &str, node: Option<&str>, msg: impl Into<String>) {
        let line = LogLine {
            ts: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            level: level.into(),
            node: node.map(String::from),
            message: msg.into(),
        };
        if level == "error" {
            tracing::warn!(run = %self.id, node = ?line.node, "{}", line.message);
        }
        let mut l = self.logs.lock();
        if l.len() >= 1000 {
            l.pop_front();
        }
        l.push_back(line);
    }

    pub fn status(&self) -> RunStatus {
        *self.status.lock()
    }

    pub fn is_active(&self) -> bool {
        matches!(self.status(), RunStatus::Starting | RunStatus::Running | RunStatus::Paused | RunStatus::Stopping)
    }

    /// Blocks while paused. Returns false once the run is cancelled.
    pub async fn checkpoint(&self) -> bool {
        let mut rx = self.pause_tx.subscribe();
        loop {
            if self.cancel.is_cancelled() {
                return false;
            }
            if !*rx.borrow() {
                return true;
            }
            tokio::select! {
                _ = rx.changed() => {}
                _ = self.cancel.cancelled() => return false,
            }
        }
    }

    pub fn register_schema(&self, sink: &str, fields: Vec<(String, String)>, at: u64, note: &str) {
        let mut s = self.schemas.lock();
        let list = s.entry(sink.to_string()).or_default();
        if list.last().map(|v| v.fields == fields).unwrap_or(false) {
            return;
        }
        let version = list.len() as u32 + 1;
        list.push(SchemaVersion { version, fields, at_record: at, note: note.into() });
    }

    pub fn summary(&self) -> RunSummary {
        let mut nodes = BTreeMap::new();
        for (id, m) in &self.nodes {
            nodes.insert(
                id.clone(),
                NodeSummary {
                    label: m.label.clone(),
                    kind: m.kind.clone(),
                    records_in: m.records_in.load(Ordering::Relaxed),
                    records_out: m.records_out.load(Ordering::Relaxed),
                    errors: m.errors.load(Ordering::Relaxed),
                    status: match m.status.load(Ordering::Relaxed) {
                        ST_RUNNING => "running",
                        ST_DONE => "done",
                        ST_FAILED => "failed",
                        ST_WAITING => "waiting",
                        _ => "idle",
                    },
                },
            );
        }
        let edges = self.edges.iter().map(|(k, e)| (k.clone(), e.count.load(Ordering::Relaxed))).collect();
        // take every lock in its own statement (temporaries in a struct literal
        // live until the end of it, which would deadlock on re-entry)
        let status = self.status();
        let ended_at = self.ended_at.lock().clone();
        let elapsed_secs = if self.is_active() { self.started.elapsed().as_secs_f64() } else { self.final_elapsed(&ended_at) };
        let outputs = self.outputs.lock().clone();
        RunSummary {
            id: self.id.clone(),
            project_id: self.project_id.clone(),
            project_name: self.project_name.clone(),
            status,
            seed: self.seed,
            started_at: self.started_at.clone(),
            ended_at,
            elapsed_secs,
            generated: self.generated.load(Ordering::Relaxed),
            written: self.written.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            execution_mode: format!("{:?}", self.snapshot.settings.execution_mode).to_lowercase(),
            nodes,
            edges,
            outputs,
        }
    }

    fn final_elapsed(&self, end: &Option<String>) -> f64 {
        match (end.clone(), chrono::DateTime::parse_from_rfc3339(&self.started_at)) {
            (Some(e), Ok(s)) => chrono::DateTime::parse_from_rfc3339(&e)
                .map(|e| (e - s).num_milliseconds() as f64 / 1000.0)
                .unwrap_or(0.0),
            _ => self.started.elapsed().as_secs_f64(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct NodeSummary {
    pub label: String,
    pub kind: String,
    pub records_in: u64,
    pub records_out: u64,
    pub errors: u64,
    pub status: &'static str,
}

#[derive(Debug, Clone, Serialize)]
pub struct RunSummary {
    pub id: String,
    pub project_id: String,
    pub project_name: String,
    pub status: RunStatus,
    pub seed: u64,
    pub started_at: String,
    pub ended_at: Option<String>,
    pub elapsed_secs: f64,
    pub generated: u64,
    pub written: u64,
    pub failed: u64,
    #[serde(default)]
    pub execution_mode: String,
    pub nodes: BTreeMap<String, NodeSummary>,
    pub edges: BTreeMap<String, u64>,
    #[serde(default)]
    pub outputs: BTreeMap<String, String>,
}

// ---------------------------------------------------------------------------
// Rate / volume limiter shared by all generator nodes of a run
// ---------------------------------------------------------------------------

pub struct Limiter {
    rate: Option<f64>,
    max_records: Option<u64>,
    bucket: tokio::sync::Mutex<(Instant, f64)>,
}

impl Limiter {
    pub fn new(rate: Option<u64>, max_records: Option<u64>) -> Self {
        Self {
            rate: rate.filter(|r| *r > 0).map(|r| r as f64),
            max_records: max_records.filter(|m| *m > 0),
            bucket: tokio::sync::Mutex::new((Instant::now(), 0.0)),
        }
    }

    /// Ask permission to generate `n` records. Returns how many may be generated
    /// (0 = the record limit is reached and the run should wind down).
    pub async fn acquire(&self, run: &RunState, n: usize) -> usize {
        if n == 0 {
            return 0;
        }
        let mut n = n as u64;
        if let Some(max) = self.max_records {
            let prev = run.generated.fetch_add(n, Ordering::SeqCst);
            if prev >= max {
                run.generated.fetch_sub(n, Ordering::SeqCst);
                if !run.cancel.is_cancelled() {
                    run.log("info", None, format!("record limit of {max} reached; winding down"));
                    run.cancel.cancel();
                }
                return 0;
            }
            if prev + n > max {
                let allowed = max - prev;
                run.generated.fetch_sub(n - allowed, Ordering::SeqCst);
                n = allowed;
            }
        } else {
            run.generated.fetch_add(n, Ordering::Relaxed);
        }
        if let Some(rate) = self.rate {
            let wait = {
                let mut b = self.bucket.lock().await;
                let now = Instant::now();
                let elapsed = now.duration_since(b.0).as_secs_f64();
                // tokens available (allow up to 1s of burst)
                b.1 = (b.1 + elapsed * rate).min(rate);
                b.0 = now;
                b.1 -= n as f64;
                if b.1 < 0.0 { -b.1 / rate } else { 0.0 }
            };
            if wait > 0.0 {
                tokio::time::sleep(std::time::Duration::from_secs_f64(wait)).await;
            }
        }
        n as usize
    }
}

// ---------------------------------------------------------------------------
// Node wiring
// ---------------------------------------------------------------------------

pub struct OutEdge {
    pub metrics: Arc<EdgeMetrics>,
    pub tx: mpsc::Sender<Batch>,
}

pub struct Outputs {
    pub ports: HashMap<String, Vec<OutEdge>>,
    pub metrics: Arc<NodeMetrics>,
}

impl Outputs {
    pub fn connected(&self, port: &str) -> bool {
        self.ports.get(port).map(|v| !v.is_empty()).unwrap_or(false)
    }

    pub fn any_connected(&self) -> bool {
        self.ports.values().any(|v| !v.is_empty())
    }

    /// Send a batch to every edge leaving `port`. Waits when the receiver is
    /// full (backpressure).
    pub async fn emit(&self, port: &str, batch: Batch) {
        self.emit_inner(port, batch, true).await
    }

    /// Like `emit`, but the records are not counted again in the node's output
    /// (used when the same records go out on a second port).
    pub async fn emit_again(&self, port: &str, batch: Batch) {
        self.emit_inner(port, batch, false).await
    }

    async fn emit_inner(&self, port: &str, batch: Batch, count: bool) {
        if batch.is_empty() {
            return;
        }
        let n = batch.len() as u64;
        if count {
            self.metrics.records_out.fetch_add(n, Ordering::Relaxed);
            self.metrics.sample(&batch);
        }
        let Some(edges) = self.ports.get(port) else { return };
        if edges.is_empty() {
            return;
        }
        let last = edges.len() - 1;
        let mut batch = Some(batch);
        for (i, e) in edges.iter().enumerate() {
            e.metrics.count.fetch_add(n, Ordering::Relaxed);
            let b = if i == last { batch.take().unwrap() } else { batch.as_ref().unwrap().clone() };
            {
                let mut s = e.metrics.samples.lock();
                for r in b.iter().rev().take(2) {
                    if s.len() >= 40 {
                        s.pop_front();
                    }
                    s.push_back(r.clone());
                }
            }
            let _ = e.tx.send(b).await;
        }
    }
}

pub struct NodeCtx {
    pub run: Arc<RunState>,
    pub id: String,
    pub label: String,
    pub kind: String,
    pub config: Value,
    pub rng: datagen::SimRng,
    pub limiter: Arc<Limiter>,
    pub pools: Arc<datagen::Pools>,
    pub pool_ready: watch::Receiver<Vec<String>>,
    pub pool_tx: Arc<watch::Sender<Vec<String>>>,
    pub needs_pool: bool,
    pub time: Arc<datagen::TimeSampler>,
    pub outputs: Outputs,
    pub input: Option<mpsc::Receiver<Batch>>,
}

impl NodeCtx {
    pub fn settings(&self) -> &crate::model::GlobalSettings {
        &self.run.snapshot.settings
    }
    pub fn metrics(&self) -> &Arc<NodeMetrics> {
        &self.outputs.metrics
    }
    pub fn log(&self, level: &str, msg: impl Into<String>) {
        self.run.log(level, Some(&self.id), msg);
    }
    pub fn batch_size(&self) -> usize {
        self.settings().resources.batch_size.clamp(1, 100_000)
    }
    pub fn continuous(&self) -> bool {
        self.settings().execution_mode == crate::model::ExecutionMode::Continuous
    }
    pub fn mode(&self) -> crate::model::GenerationMode {
        self.config
            .get("generation_mode")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or(self.settings().generation_mode)
    }
    /// Realistic timing / counts (hybrid keeps realistic timing).
    pub fn realistic_timing(&self) -> bool {
        self.mode() != crate::model::GenerationMode::Random
    }
    /// Receive the next input batch, counting it.
    pub async fn recv(&mut self) -> Option<Batch> {
        let rx = self.input.as_mut()?;
        let b = rx.recv().await?;
        self.outputs.metrics.records_in.fetch_add(b.len() as u64, Ordering::Relaxed);
        Some(b)
    }
    /// Wait until the given entity pools are materialised.
    pub async fn wait_pools(&mut self, ids: &[String]) {
        if ids.is_empty() {
            return;
        }
        self.outputs.metrics.status.store(ST_WAITING, Ordering::Relaxed);
        loop {
            {
                let ready = self.pool_ready.borrow();
                if ids.iter().all(|i| ready.contains(i)) {
                    break;
                }
            }
            if self.pool_ready.changed().await.is_err() {
                break;
            }
        }
        self.outputs.metrics.status.store(ST_RUNNING, Ordering::Relaxed);
    }
    pub fn publish_pool(&self, records: Vec<Record>) -> datagen::Pool {
        let pool: datagen::Pool = Arc::new(parking_lot::RwLock::new(records));
        self.pools.write().insert(self.id.clone(), pool.clone());
        self.pool_tx.send_modify(|v| v.push(self.id.clone()));
        pool
    }
}

// ---------------------------------------------------------------------------
// Run manager
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct RunManager {
    pub runs: Mutex<HashMap<String, Arc<RunState>>>,
}

impl RunManager {
    pub fn get(&self, id: &str) -> Option<Arc<RunState>> {
        self.runs.lock().get(id).cloned()
    }

    pub fn active(&self) -> Vec<Arc<RunState>> {
        self.runs.lock().values().filter(|r| r.is_active()).cloned().collect()
    }

    pub fn all(&self) -> Vec<Arc<RunState>> {
        self.runs.lock().values().cloned().collect()
    }

    pub fn insert(&self, r: Arc<RunState>) {
        self.runs.lock().insert(r.id.clone(), r);
    }

    pub fn remove(&self, id: &str) {
        self.runs.lock().remove(id);
    }
}

pub fn new_run_id() -> String {
    format!("run-{}-{}", chrono::Utc::now().format("%Y%m%d-%H%M%S"), &uuid::Uuid::new_v4().to_string()[..6])
}
