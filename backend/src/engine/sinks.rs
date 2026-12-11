//! Destinations: files (JSON lines, CSV, Parquet, Avro), Kafka topics,
//! PostgreSQL tables and DuckDB tables. Fault injection runs here.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use anyhow::Context as _;
use arrow::array::{ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use arrow::record_batch::RecordBatch;
use futures::SinkExt;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression as PqCompression;
use parquet::file::properties::WriterProperties;
use rand::prelude::*;
use serde_json::Value;

use super::duck;
use super::faults::{FaultInjector, Item};
use super::datagen::{format_ts, parse_tz};
use super::nodes::{now_ms, rec_ts};
use super::*;
use crate::model::FaultSettings;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColType {
    Int,
    Float,
    Bool,
    Text,
    Timestamp,
}

impl ColType {
    fn name(&self) -> &'static str {
        match self {
            ColType::Int => "int",
            ColType::Float => "float",
            ColType::Bool => "bool",
            ColType::Text => "string",
            ColType::Timestamp => "timestamp",
        }
    }
}

fn looks_ts(name: &str, v: &str) -> bool {
    (name.ends_with("_time") || name.ends_with("_at") || name == "timestamp" || name.starts_with("window_"))
        && v.len() >= 20
        && chrono::DateTime::parse_from_rfc3339(v).is_ok()
}

/// Infer column names (first-seen order) and types from a set of records.
pub fn infer(records: &[Record]) -> Vec<(String, ColType)> {
    let mut order: Vec<String> = vec![];
    let mut types: HashMap<String, Option<ColType>> = HashMap::new();
    for r in records {
        for (k, v) in r {
            if !types.contains_key(k) {
                order.push(k.clone());
                types.insert(k.clone(), None);
            }
            let t = types.get_mut(k).unwrap();
            let vt = match v {
                Value::Null => continue,
                Value::Bool(_) => ColType::Bool,
                Value::Number(n) if n.is_i64() || n.is_u64() => ColType::Int,
                Value::Number(_) => ColType::Float,
                Value::String(s) if looks_ts(k, s) => ColType::Timestamp,
                _ => ColType::Text,
            };
            *t = Some(match (*t, vt) {
                (None, x) => x,
                (Some(a), b) if a == b => a,
                (Some(ColType::Int), ColType::Float) | (Some(ColType::Float), ColType::Int) => ColType::Float,
                _ => ColType::Text,
            });
        }
    }
    order.into_iter().map(|k| { let t = types[&k].unwrap_or(ColType::Text); (k, t) }).collect()
}

fn as_text(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

fn safe_name(s: &str) -> String {
    let mut o: String = s.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' { c.to_ascii_lowercase() } else { '_' }).collect();
    if o.is_empty() || o.chars().next().unwrap().is_ascii_digit() {
        o.insert(0, '_');
    }
    o
}

pub struct Out {
    pub rec: Record,
    pub ts: i64,
    /// Previous state of the row, for change (CDC) records.
    pub before: Option<Record>,
}

pub enum Row {
    Ok(Out),
    Corrupt(String),
}

// ---------------------------------------------------------------------------
// Sink runner
// ---------------------------------------------------------------------------

pub async fn run_sink(mut c: NodeCtx) -> anyhow::Result<()> {
    let fault_cfg: FaultSettings = match c.config.get("faults") {
        Some(v) if v.is_object() => serde_json::from_value(v.clone()).unwrap_or_else(|_| c.settings().faults.clone()),
        _ => c.settings().faults.clone(),
    };
    let fault_cfg = if c.config.get("inject_faults").and_then(|v| v.as_bool()) == Some(false) {
        FaultSettings { enabled: false, ..fault_cfg }
    } else {
        fault_cfg
    };
    let mut faults = FaultInjector::new(fault_cfg);
    let tz = parse_tz(&c.settings().timezone);
    let label = c.label.clone();
    let mut writer = match open_writer(&c).await {
        Ok(w) => w,
        Err(e) => {
            c.log("error", format!("{label}: destination unavailable, records will be counted as failed: {e:#}"));
            c.metrics().status.store(ST_FAILED, Ordering::Relaxed);
            Writer::Discard
        }
    };
    c.run.outputs.lock().insert(label.clone(), writer.describe());
    let mut schema_cols: Vec<String> = vec![];
    let mut seen = 0u64;
    let mut err_logged = 0;

    loop {
        let (items, done) = match c.recv().await {
            Some(b) => {
                let (items, note) = faults.apply(b, &mut c.rng);
                if let Some(n) = note {
                    c.log("info", n);
                }
                (items, false)
            }
            None => (faults.flush(), true),
        };
        if !faults.entries.is_empty() {
            c.run.answer(&label, std::mem::take(&mut faults.entries));
        }
        if !items.is_empty() {
            let pt = format_ts(now_ms(), &tz);
            let rows: Vec<Row> = items
                .into_iter()
                .map(|it| match it {
                    Item::Rec(r) => {
                        let ts = rec_ts(&r);
                        let before = r.get(super::changes::BEFORE).and_then(|v| v.as_object()).cloned();
                        let mut rec = public_view(&r);
                        rec.insert("processing_time".into(), Value::String(pt.clone()));
                        Row::Ok(Out { rec, ts, before })
                    }
                    Item::Corrupt(s) => Row::Corrupt(s),
                })
                .collect();
            // schema registry: record a new version whenever the field set changes
            let oks: Vec<Record> = rows.iter().filter_map(|r| if let Row::Ok(o) = r { Some(o.rec.clone()) } else { None }).take(50).collect();
            if !oks.is_empty() {
                let inferred = infer(&oks);
                let cols: Vec<String> = inferred.iter().map(|x| x.0.clone()).collect();
                let mut sorted = cols.clone();
                sorted.sort();
                if sorted != schema_cols {
                    let note = if schema_cols.is_empty() { "initial schema" } else { "field set changed" };
                    c.run.register_schema(&label, inferred.iter().map(|(k, t)| (k.clone(), t.name().to_string())).collect(), seen, note);
                    schema_cols = sorted;
                }
            }
            let n = rows.len() as u64;
            seen += n;
            match writer.write(rows, &mut c).await {
                Ok((ok, bad)) => {
                    c.run.written.fetch_add(ok, Ordering::Relaxed);
                    if bad > 0 {
                        c.run.failed.fetch_add(bad, Ordering::Relaxed);
                        c.metrics().errors.fetch_add(bad, Ordering::Relaxed);
                    }
                }
                Err(e) => {
                    c.run.failed.fetch_add(n, Ordering::Relaxed);
                    c.metrics().errors.fetch_add(n, Ordering::Relaxed);
                    err_logged += 1;
                    if err_logged <= 5 {
                        c.log("error", format!("{label}: write failed for {n} records: {e:#}"));
                    }
                }
            }
        }
        if done {
            break;
        }
    }
    let st = faults.stats.clone();
    if faults.enabled() {
        c.log(
            "info",
            format!(
                "{label}: injected {} missing values, {} duplicates, {} late, {} out-of-order, {} invalid, {} corrupted",
                st.missing, st.duplicates, st.late, st.out_of_order, st.invalid, st.corrupted
            ),
        );
    }
    writer.close(&c).await?;
    Ok(())
}

pub enum Writer {
    File(FileSink),
    Kafka(KafkaSink),
    Pg(PgSink),
    Duck(DuckSink),
    Discard,
}

async fn open_writer(c: &NodeCtx) -> anyhow::Result<Writer> {
    let cfg = &c.config;
    let s = c.settings();
    let name = cfg.get("name").or_else(|| cfg.get("table")).or_else(|| cfg.get("topic")).and_then(|v| v.as_str()).filter(|x| !x.is_empty()).map(safe_name).unwrap_or_else(|| safe_name(&c.label));
    Ok(match c.kind.as_str() {
        "file_sink" => {
            let format = cfg.get("format").and_then(|v| v.as_str()).filter(|x| !x.is_empty()).unwrap_or(&s.output.default_format).to_string();
            let rotate = cfg.get("rotate_records").and_then(|v| v.as_u64()).unwrap_or(s.output.rotate_records);
            let dir = c.run.run_dir.join("outputs").join(&name);
            std::fs::create_dir_all(&dir)?;
            Writer::File(FileSink { dir, name, format, rotate, part: 0, in_part: 0, w: None, cols: None, pq_buf: vec![], avro_schema: None })
        }
        "kafka_sink" => {
            if !s.kafka.enabled {
                anyhow::bail!("Kafka is disabled in project settings");
            }
            let topic = format!("{}{}", s.kafka.topic_prefix, cfg.get("topic").and_then(|v| v.as_str()).filter(|x| !x.is_empty()).map(String::from).unwrap_or(name));
            Writer::Kafka(KafkaSink::open(c, topic).await?)
        }
        "postgres_sink" => {
            if !s.postgres.enabled {
                anyhow::bail!("PostgreSQL is disabled in project settings");
            }
            Writer::Pg(PgSink::open(c, name).await?)
        }
        "duckdb_sink" => {
            if !s.duckdb.enabled {
                anyhow::bail!("DuckDB is disabled in project settings");
            }
            let path = c.run.data_dir.join("duckdb").join(safe_file(&s.duckdb.file));
            let conn = duck::acquire(&path)?;
            let tmp = c.run.run_dir.join("tmp");
            std::fs::create_dir_all(&tmp)?;
            let (mode, key) = write_mode(c);
            Writer::Duck(DuckSink { path, conn, table: name, tmp: tmp.join(format!("duck-{}.ndjson", safe_name(&c.id))), cols: vec![], mode, key })
        }
        k => anyhow::bail!("not a sink: {k}"),
    })
}

fn safe_file(s: &str) -> String {
    let f: String = s.chars().filter(|c| c.is_ascii_alphanumeric() || "._-".contains(*c)).collect();
    if f.is_empty() { "simulator.duckdb".into() } else { f }
}

impl Writer {
    fn describe(&self) -> String {
        match self {
            Writer::File(f) => format!("file · outputs/{} ({})", f.name, f.format),
            Writer::Kafka(k) => format!("kafka · topic {} ({} partitions, {})", k.topic, k.parts.len(), k.format),
            Writer::Pg(p) => format!("postgres · {}.{}", p.schema, p.table),
            Writer::Duck(d) => format!("duckdb · {} → {}", d.path.file_name().map(|x| x.to_string_lossy().to_string()).unwrap_or_default(), d.table),
            Writer::Discard => "unavailable (records counted as failed)".into(),
        }
    }

    /// Returns (written, failed).
    async fn write(&mut self, rows: Vec<Row>, c: &mut NodeCtx) -> anyhow::Result<(u64, u64)> {
        match self {
            Writer::File(f) => f.write(rows),
            Writer::Kafka(k) => k.write(rows, c).await,
            Writer::Pg(p) => p.write(rows).await,
            Writer::Duck(d) => d.write(rows).await,
            Writer::Discard => Ok((0, rows.len() as u64)),
        }
    }

    async fn close(self, c: &NodeCtx) -> anyhow::Result<()> {
        match self {
            Writer::File(mut f) => {
                f.close_part()?;
                c.log("info", format!("{}: wrote {} file(s) to outputs/{}", c.label, f.part, f.name));
            }
            Writer::Duck(d) => {
                drop(d.conn);
                duck::release(&d.path);
            }
            _ => {}
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Files
// ---------------------------------------------------------------------------

enum FileW {
    Json(BufWriter<File>),
    Csv(csv::Writer<BufWriter<File>>),
    Parquet(ArrowWriter<File>, Arc<ArrowSchema>, Vec<(String, ColType)>),
    Avro(apache_avro::Writer<'static, BufWriter<File>>, Vec<(String, ColType)>),
}

pub struct FileSink {
    dir: PathBuf,
    name: String,
    format: String,
    rotate: u64,
    part: u32,
    in_part: u64,
    w: Option<FileW>,
    cols: Option<Vec<String>>,
    pq_buf: Vec<Record>,
    avro_schema: Option<&'static apache_avro::Schema>,
}

const PQ_ROWS: usize = 10_000;

impl FileSink {
    fn ext(&self) -> &str {
        match self.format.as_str() {
            "csv" => "csv",
            "parquet" => "parquet",
            "avro" => "avro",
            _ => "jsonl",
        }
    }

    fn path(&self) -> PathBuf {
        self.dir.join(format!("part-{:05}.{}", self.part, self.ext()))
    }

    fn open_part(&mut self, sample: &[Record]) -> anyhow::Result<()> {
        let path = self.path();
        let file = File::create(&path).with_context(|| format!("creating {}", path.display()))?;
        self.w = Some(match self.format.as_str() {
            "csv" => {
                let cols: Vec<String> = infer(sample).into_iter().map(|x| x.0).collect();
                let mut w = csv::Writer::from_writer(BufWriter::new(file));
                w.write_record(&cols)?;
                self.cols = Some(cols);
                FileW::Csv(w)
            }
            "parquet" => {
                let cols = infer(sample);
                let schema = Arc::new(ArrowSchema::new(
                    cols.iter()
                        .map(|(k, t)| {
                            Field::new(k, match t {
                                ColType::Int => DataType::Int64,
                                ColType::Float => DataType::Float64,
                                ColType::Bool => DataType::Boolean,
                                _ => DataType::Utf8,
                            }, true)
                        })
                        .collect::<Vec<_>>(),
                ));
                let props = WriterProperties::builder().set_compression(PqCompression::SNAPPY).build();
                FileW::Parquet(ArrowWriter::try_new(file, schema.clone(), Some(props))?, schema, cols)
            }
            "avro" => {
                let cols = infer(sample);
                let fields: Vec<Value> = cols
                    .iter()
                    .map(|(k, t)| {
                        let ty = match t {
                            ColType::Int => "long",
                            ColType::Float => "double",
                            ColType::Bool => "boolean",
                            _ => "string",
                        };
                        serde_json::json!({"name": safe_name(k), "type": ["null", ty], "default": null})
                    })
                    .collect();
                let schema_json = serde_json::json!({"type": "record", "name": safe_name(&self.name), "namespace": "datasim", "fields": fields});
                let schema: &'static apache_avro::Schema = match self.avro_schema {
                    Some(s) => s,
                    None => {
                        let s = Box::leak(Box::new(apache_avro::Schema::parse(schema_json.clone())?));
                        std::fs::write(self.dir.join(format!("{}.avsc", self.name)), serde_json::to_vec_pretty(&schema_json)?)?;
                        self.avro_schema = Some(s);
                        s
                    }
                };
                FileW::Avro(apache_avro::Writer::new(schema, BufWriter::new(file))?, cols)
            }
            _ => FileW::Json(BufWriter::new(file)),
        });
        Ok(())
    }

    fn flush_parquet(&mut self) -> anyhow::Result<()> {
        if self.pq_buf.is_empty() {
            return Ok(());
        }
        if self.w.is_none() {
            let sample = std::mem::take(&mut self.pq_buf);
            self.open_part(&sample)?;
            self.pq_buf = sample;
        }
        if let Some(FileW::Parquet(w, schema, cols)) = &mut self.w {
            let mut arrays: Vec<ArrayRef> = vec![];
            for (k, t) in cols.iter() {
                let vals = self.pq_buf.iter().map(|r| r.get(k));
                let a: ArrayRef = match t {
                    ColType::Int => {
                        let mut b = Int64Builder::new();
                        vals.for_each(|v| b.append_option(v.and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)))));
                        Arc::new(b.finish())
                    }
                    ColType::Float => {
                        let mut b = Float64Builder::new();
                        vals.for_each(|v| b.append_option(v.and_then(|v| v.as_f64())));
                        Arc::new(b.finish())
                    }
                    ColType::Bool => {
                        let mut b = BooleanBuilder::new();
                        vals.for_each(|v| b.append_option(v.and_then(|v| v.as_bool())));
                        Arc::new(b.finish())
                    }
                    _ => {
                        let mut b = StringBuilder::new();
                        vals.for_each(|v| b.append_option(v.and_then(as_text)));
                        Arc::new(b.finish())
                    }
                };
                arrays.push(a);
            }
            let batch = RecordBatch::try_new(schema.clone(), arrays)?;
            w.write(&batch)?;
        }
        self.pq_buf.clear();
        Ok(())
    }

    fn close_part(&mut self) -> anyhow::Result<()> {
        if self.format == "parquet" {
            self.flush_parquet()?;
        }
        match self.w.take() {
            Some(FileW::Json(mut w)) => w.flush()?,
            Some(FileW::Csv(mut w)) => w.flush()?,
            Some(FileW::Parquet(w, _, _)) => {
                w.close()?;
            }
            Some(FileW::Avro(w, _)) => {
                let mut inner = w.into_inner()?;
                inner.flush()?;
            }
            None => return Ok(()),
        }
        self.part += 1;
        self.in_part = 0;
        Ok(())
    }

    fn write(&mut self, rows: Vec<Row>) -> anyhow::Result<(u64, u64)> {
        let (mut ok, mut bad) = (0u64, 0u64);
        let sample: Vec<Record> = rows.iter().filter_map(|r| if let Row::Ok(o) = r { Some(o.rec.clone()) } else { None }).take(200).collect();
        for row in rows {
            if self.rotate > 0 && self.in_part >= self.rotate {
                self.close_part()?;
            }
            if self.w.is_none() && self.format != "parquet" {
                self.open_part(&sample)?;
            }
            self.in_part += 1;
            match (row, self.format.as_str()) {
                (Row::Ok(o), "parquet") => {
                    self.pq_buf.push(o.rec);
                    if self.pq_buf.len() >= PQ_ROWS {
                        self.flush_parquet()?;
                    }
                    ok += 1;
                }
                (Row::Corrupt(_), "parquet" | "avro") => bad += 1,
                (row, _) => match self.w.as_mut().unwrap() {
                    FileW::Json(w) => {
                        match row {
                            Row::Ok(o) => serde_json::to_writer(&mut *w, &o.rec)?,
                            Row::Corrupt(s) => w.write_all(s.as_bytes())?,
                        }
                        w.write_all(b"\n")?;
                        ok += 1;
                    }
                    FileW::Csv(w) => {
                        let cols = self.cols.as_ref().unwrap();
                        match row {
                            Row::Ok(o) => {
                                w.write_record(cols.iter().map(|k| o.rec.get(k).and_then(as_text).unwrap_or_default()))?;
                            }
                            Row::Corrupt(s) => {
                                let mut f = vec![String::new(); cols.len()];
                                f[0] = s;
                                w.write_record(&f)?;
                            }
                        }
                        ok += 1;
                    }
                    FileW::Avro(w, cols) => {
                        if let Row::Ok(o) = row {
                            let fields: Vec<(String, apache_avro::types::Value)> = cols
                                .iter()
                                .map(|(k, t)| {
                                    use apache_avro::types::Value as A;
                                    let v = o.rec.get(k);
                                    let inner = match (t, v) {
                                        (_, None) | (_, Some(Value::Null)) => None,
                                        (ColType::Int, Some(v)) => v.as_i64().map(A::Long),
                                        (ColType::Float, Some(v)) => v.as_f64().map(A::Double),
                                        (ColType::Bool, Some(v)) => v.as_bool().map(A::Boolean),
                                        (_, Some(v)) => as_text(v).map(A::String),
                                    };
                                    let u = match inner {
                                        Some(x) => A::Union(1, Box::new(x)),
                                        None => A::Union(0, Box::new(A::Null)),
                                    };
                                    (safe_name(k), u)
                                })
                                .collect();
                            match w.append_value(apache_avro::types::Value::Record(fields)) {
                                Ok(_) => ok += 1,
                                Err(_) => bad += 1,
                            }
                        }
                    }
                    FileW::Parquet(..) => unreachable!(),
                },
            }
        }
        Ok((ok, bad))
    }
}

// ---------------------------------------------------------------------------
// Kafka
// ---------------------------------------------------------------------------

pub struct KafkaSink {
    topic: String,
    parts: Vec<rskafka::client::partition::PartitionClient>,
    key_field: Option<String>,
    format: String,
    avro: Option<AvroState>,
    rr: usize,
    delivery: String,
    failure_rate: f64,
    compression: rskafka::client::partition::Compression,
    registry: Option<String>,
    errors_logged: u32,
    pending_key: Vec<Value>,
}

/// Current Avro writer schema of a Kafka destination.
struct AvroState {
    /// (record field, avro field name, avro type)
    fields: Vec<(String, String, &'static str)>,
    schema: apache_avro::Schema,
    /// Schema registry id (Confluent wire format) when a registry is used.
    id: Option<u32>,
    /// A schema change the registry refused: records needing it fail until the run ends.
    rejected: Option<(Vec<(String, String, &'static str)>, String)>,
}

fn avro_type(v: &Value) -> Option<&'static str> {
    match v {
        Value::Null => None,
        Value::Bool(_) => Some("boolean"),
        Value::Number(n) if n.is_i64() || n.is_u64() => Some("long"),
        Value::Number(_) => Some("double"),
        _ => Some("string"),
    }
}

fn avro_schema_json(topic: &str, fields: &[(String, String, &'static str)]) -> Value {
    let fs: Vec<Value> = fields.iter().map(|(_, n, t)| serde_json::json!({"name": n, "type": ["null", t], "default": null})).collect();
    serde_json::json!({"type": "record", "name": safe_name(topic), "namespace": "datasim", "fields": fs})
}

impl KafkaSink {
    async fn open(c: &NodeCtx, topic: String) -> anyhow::Result<Self> {
        use rskafka::client::{partition::UnknownTopicHandling, ClientBuilder};
        let s = c.settings();
        let bootstrap = c.run.infra.kafka.bootstrap.clone();
        // a run that starts during an outage waits for Kafka to come back
        if !c.run.kafka_is_up() && s.kafka.delivery != "at_most_once" {
            c.run.wait_kafka_up().await;
        }
        let mut last_err = None;
        let mut client = None;
        for attempt in 0..3 {
            match tokio::time::timeout(std::time::Duration::from_secs(5), ClientBuilder::new(vec![bootstrap.clone()]).client_id("datasim").build()).await {
                Ok(Ok(cl)) => {
                    client = Some(cl);
                    break;
                }
                Ok(Err(e)) => last_err = Some(anyhow::anyhow!("{e}")),
                Err(_) => last_err = Some(anyhow::anyhow!("timed out connecting to {bootstrap}")),
            }
            if attempt == 0 {
                c.log("warn", format!("waiting for Kafka at {bootstrap}…"));
            }
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
        let client = client.ok_or_else(|| last_err.unwrap_or_else(|| anyhow::anyhow!("cannot reach Kafka")))?;
        let partitions = c.config.get("partitions").and_then(|v| v.as_i64()).map(|x| x as i32).unwrap_or(s.kafka.default_partitions).max(1);
        let mut topics = client.list_topics().await?;
        if !topics.iter().any(|t| t.name == topic) {
            if !s.kafka.auto_create_topics {
                anyhow::bail!("topic `{topic}` does not exist and auto-creation is off");
            }
            match client.controller_client()?.create_topic(&topic, partitions, s.kafka.replication_factor.max(1), 10_000).await {
                Ok(()) => c.log("info", format!("created topic `{topic}` with {partitions} partitions")),
                Err(e) => c.log("warn", format!("create topic `{topic}`: {e} (continuing)")),
            }
            for _ in 0..20 {
                topics = client.list_topics().await?;
                if topics.iter().any(|t| t.name == topic) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
        }
        let ids: Vec<i32> = topics.iter().find(|t| t.name == topic).map(|t| t.partitions.iter().cloned().collect()).unwrap_or_else(|| (0..partitions).collect());
        let mut parts = vec![];
        for p in ids {
            parts.push(client.partition_client(topic.clone(), p, UnknownTopicHandling::Retry).await?);
        }
        let format = c.config.get("format").and_then(|v| v.as_str()).unwrap_or("json").to_string();
        let compression = match c.config.get("compression").and_then(|v| v.as_str()).unwrap_or("none") {
            "gzip" => rskafka::client::partition::Compression::Gzip,
            "lz4" => rskafka::client::partition::Compression::Lz4,
            "snappy" => rskafka::client::partition::Compression::Snappy,
            "zstd" => rskafka::client::partition::Compression::Zstd,
            _ => rskafka::client::partition::Compression::NoCompression,
        };
        // Avro goes through the schema registry (Confluent wire format) when one is configured and reachable
        let mut registry = None;
        if format == "avro" && s.kafka.use_schema_registry {
            let url = c.run.infra.schema_registry.url.clone();
            if url.trim().is_empty() {
                c.log("info", format!("{}: no schema registry configured; writing plain Avro datums", c.label));
            } else if super::registry::reachable(&url).await {
                c.log("info", format!("{}: Avro schemas are registered in the schema registry at {url} (subject `{topic}-value`)", c.label));
                registry = Some(url);
            } else {
                c.log("warn", format!("{}: schema registry at {url} is not reachable; writing plain Avro datums without a schema id", c.label));
            }
        }
        Ok(Self {
            topic,
            parts,
            key_field: c.config.get("key_field").and_then(|v| v.as_str()).filter(|x| !x.is_empty()).map(String::from),
            format,
            avro: None,
            rr: 0,
            delivery: s.kafka.delivery.clone(),
            failure_rate: s.kafka.failure_rate.clamp(0.0, 1.0),
            compression,
            registry,
            errors_logged: 0,
            pending_key: vec![],
        })
    }

    /// Make sure the Avro writer schema covers `rec`. New fields are added (nullable); a field whose value no
    /// longer fits its type changes type (long → double is a compatible promotion, anything → string is not).
    /// With a registry, every new schema is registered first; the registry may refuse it as incompatible.
    async fn ensure_avro(&mut self, rec: &Record, c: &NodeCtx) -> Result<(), String> {
        let mut fields = self.avro.as_ref().map(|a| a.fields.clone()).unwrap_or_default();
        let mut changed = self.avro.is_none();
        for (k, v) in rec {
            let Some(t) = avro_type(v) else {
                if !fields.iter().any(|f| &f.0 == k) && self.avro.is_none() {
                    fields.push((k.clone(), safe_name(k), "string"));
                }
                continue;
            };
            match fields.iter_mut().find(|f| &f.0 == k) {
                None => {
                    fields.push((k.clone(), safe_name(k), t));
                    changed = true;
                }
                Some(f) if f.2 != t => {
                    let fits = (f.2 == "double" && t == "long") || f.2 == "string";
                    if !fits {
                        f.2 = if f.2 == "long" && t == "double" { "double" } else { "string" };
                        changed = true;
                    }
                }
                _ => {}
            }
        }
        if !changed {
            return Ok(());
        }
        if let Some(a) = &self.avro {
            if let Some((rf, msg)) = &a.rejected {
                if rf == &fields {
                    return Err(msg.clone());
                }
            }
        }
        let schema_json = avro_schema_json(&self.topic, &fields);
        let schema = apache_avro::Schema::parse(schema_json.clone()).map_err(|e| e.to_string())?;
        let mut id = None;
        if let Some(url) = &self.registry {
            let subject = format!("{}-value", self.topic);
            match super::registry::register(url, &subject, &schema_json.to_string()).await {
                Ok(i) => {
                    let version = if self.avro.is_some() { "new schema version" } else { "schema" };
                    c.log("info", format!("{}: registered {version} for `{subject}` (id {i})", c.label));
                    id = Some(i);
                }
                Err(e) => {
                    let msg = format!("schema registry refused the new schema for `{subject}`: {e}");
                    c.log("error", format!("{}: {msg}. Records that need it fail until the run ends, like a real producer would.", c.label));
                    match &mut self.avro {
                        Some(a) => a.rejected = Some((fields, msg.clone())),
                        None => {
                            // no schema at all yet: fall back to plain datums so the run still produces
                            self.registry = None;
                            self.avro = Some(AvroState { fields, schema, id: None, rejected: None });
                            return Ok(());
                        }
                    }
                    return Err(msg);
                }
            }
        }
        self.avro = Some(AvroState { fields, schema, id, rejected: None });
        Ok(())
    }

    fn encode_avro(&self, rec: &Record) -> anyhow::Result<Vec<u8>> {
        use apache_avro::types::Value as A;
        let a = self.avro.as_ref().ok_or_else(|| anyhow::anyhow!("no Avro schema"))?;
        let fields: Vec<(String, A)> = a
            .fields
            .iter()
            .map(|(orig, name, t)| {
                let inner = match (rec.get(orig), *t) {
                    (None | Some(Value::Null), _) => None,
                    (Some(Value::Bool(b)), "boolean") => Some(A::Boolean(*b)),
                    (Some(Value::Number(n)), "long") if n.is_i64() || n.is_u64() => n.as_i64().map(A::Long),
                    (Some(Value::Number(n)), "double") => n.as_f64().map(A::Double),
                    (Some(v), "string") => as_text(v).map(A::String),
                    _ => None,
                };
                (name.clone(), match inner { Some(x) => A::Union(1, Box::new(x)), None => A::Union(0, Box::new(A::Null)) })
            })
            .collect();
        let datum = apache_avro::to_avro_datum(&a.schema, A::Record(fields))?;
        Ok(match a.id {
            Some(id) => {
                let mut out = Vec::with_capacity(datum.len() + 5);
                out.push(0u8);
                out.extend_from_slice(&id.to_be_bytes());
                out.extend_from_slice(&datum);
                out
            }
            None => datum,
        })
    }

    async fn encode(&mut self, o: &Out, c: &NodeCtx) -> Result<Vec<u8>, String> {
        match self.format.as_str() {
            "avro" => {
                self.ensure_avro(&o.rec, c).await?;
                self.encode_avro(&o.rec).map_err(|e| e.to_string())
            }
            "debezium" => {
                // Debezium-style change event envelope
                let op = o.rec.get("op").and_then(|v| v.as_str()).unwrap_or("c").to_string();
                let strip = |r: &Record| -> Value {
                    let mut r = r.clone();
                    r.shift_remove("op");
                    r.shift_remove("changed_fields");
                    Value::Object(r)
                };
                let (before, after) = match op.as_str() {
                    "d" => (o.before.as_ref().map(strip).unwrap_or_else(|| strip(&o.rec)), Value::Null),
                    _ => (o.before.as_ref().map(strip).unwrap_or(Value::Null), strip(&o.rec)),
                };
                let env = serde_json::json!({
                    "before": before,
                    "after": after,
                    "op": op,
                    "ts_ms": o.ts,
                    "source": {"connector": "datasim", "name": "datasim", "table": self.topic},
                    "changed_fields": o.rec.get("changed_fields").cloned().unwrap_or(Value::Null),
                });
                serde_json::to_vec(&env).map_err(|e| e.to_string())
            }
            _ => serde_json::to_vec(&o.rec).map_err(|e| e.to_string()),
        }
    }

    async fn write(&mut self, rows: Vec<Row>, c: &mut NodeCtx) -> anyhow::Result<(u64, u64)> {
        use rskafka::record::Record as KRec;
        let total = rows.len() as u64;
        // Kafka outage incident in progress
        if !c.run.kafka_is_up() {
            if self.delivery == "at_most_once" {
                let ids: Vec<Value> = rows
                    .iter()
                    .filter_map(|r| if let Row::Ok(o) = r { Some(super::faults::record_id(&o.rec)) } else { None })
                    .map(|id| serde_json::json!({"fault": "kafka_outage_dropped", "event_id": id, "detail": "at-most-once producer dropped it during the Kafka outage"}))
                    .collect();
                c.run.answer(&c.label, ids);
                return Ok((0, total));
            }
            c.log("warn", format!("{}: Kafka is down. The producer is blocked (at-least-once), so upstream components slow down until it is back", c.label));
            if !c.run.wait_kafka_up().await {
                return Ok((0, total));
            }
            c.log("info", format!("{}: Kafka is back; delivering the held records", c.label));
        }
        let n = self.parts.len().max(1);
        let mut per: Vec<Vec<KRec>> = (0..n).map(|_| vec![]).collect();
        let mut per_ids: Vec<Vec<Value>> = (0..n).map(|_| vec![]).collect();
        let mut enc_failed = 0u64;
        for row in rows {
            let (key, value, ts, et, id) = match row {
                Row::Ok(o) => {
                    let key = self.key_field.as_ref().and_then(|k| o.rec.get(k)).and_then(as_text);
                    let et = o.rec.get("event_type").and_then(as_text);
                    let value = match self.encode(&o, c).await {
                        Ok(v) => v,
                        Err(e) => {
                            enc_failed += 1;
                            if self.errors_logged < 3 && !e.contains("schema registry") {
                                self.errors_logged += 1;
                                c.log("error", format!("{}: could not encode a record: {e}", c.label));
                            }
                            continue;
                        }
                    };
                    (key, value, o.ts, et, super::faults::record_id(&o.rec))
                }
                Row::Corrupt(s) => (None, s.into_bytes(), now_ms(), None, Value::Null),
            };
            let p = match &key {
                Some(k) => (murmur2(k.as_bytes()) & 0x7fff_ffff) as usize % n,
                None => {
                    self.rr = (self.rr + 1) % n;
                    self.rr
                }
            };
            let mut headers = BTreeMap::new();
            if let Some(et) = et {
                headers.insert("event_type".to_string(), et.into_bytes());
            }
            headers.insert("producer".to_string(), b"datasim".to_vec());
            per[p].push(KRec {
                key: key.map(|k| k.into_bytes()),
                value: Some(value),
                headers,
                timestamp: chrono::DateTime::from_timestamp_millis(ts).unwrap_or_else(chrono::Utc::now),
            });
            per_ids[p].push(id);
        }
        let (mut ok, mut bad) = (0u64, enc_failed);
        let mut futs = vec![];
        let at_most_once = self.delivery == "at_most_once";
        for (i, (recs, ids)) in per.into_iter().zip(per_ids).enumerate() {
            if recs.is_empty() {
                continue;
            }
            let lost_ack = self.failure_rate > 0.0 && c.rng.random_bool(self.failure_rate);
            let client = &self.parts[i];
            let comp = self.compression;
            let run = c.run.clone();
            futs.push(async move {
                let len = recs.len() as u64;
                if lost_ack && at_most_once {
                    return (0, len, Some(("delivery_dropped", ids)), None); // dropped, never retried
                }
                let again = if lost_ack { Some(recs.clone()) } else { None };
                // at-least-once: retry with backoff (a broker restart, a leader change…)
                let mut attempt = 0;
                let mut last_err = None;
                loop {
                    if !run.kafka_is_up() && !at_most_once && !run.wait_kafka_up().await {
                        break;
                    }
                    match client.produce(recs.clone(), comp).await {
                        Ok(_) => {
                            last_err = None;
                            break;
                        }
                        Err(e) => {
                            last_err = Some(e.to_string());
                            attempt += 1;
                            if at_most_once || attempt > 6 {
                                break;
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(250 * (1 << attempt.min(5)))).await;
                        }
                    }
                }
                match last_err {
                    None => {
                        // the ack was "lost", so the producer retries → duplicates
                        if let Some(r) = again {
                            let _ = client.produce(r, comp).await;
                            return (len, 0, Some(("delivery_duplicate", ids)), None);
                        }
                        (len, 0, None, None)
                    }
                    Some(e) => (0, len, Some(("produce_failed", ids)), Some(e)),
                }
            });
        }
        for (o, b, entries, err) in futures::future::join_all(futs).await {
            ok += o;
            bad += b;
            if let Some((fault, ids)) = entries {
                let detail = match fault {
                    "delivery_duplicate" => "the broker ack was lost, so the at-least-once producer sent it again",
                    "delivery_dropped" => "the send failed and the at-most-once producer did not retry",
                    _ => "Kafka rejected or did not answer the produce request",
                };
                self.pending_key.extend(ids.into_iter().map(|id| serde_json::json!({"fault": fault, "event_id": id, "detail": detail})));
            }
            if let Some(e) = err {
                if self.errors_logged < 5 {
                    self.errors_logged += 1;
                    c.log("error", format!("{}: Kafka produce failed: {e}", c.label));
                }
            }
        }
        if !self.pending_key.is_empty() {
            c.run.answer(&c.label, std::mem::take(&mut self.pending_key));
        }
        Ok((ok, bad))
    }
}

/// Kafka's default partitioner hash (murmur2), so keys land where Java clients would put them.
fn murmur2(data: &[u8]) -> u32 {
    let seed: u32 = 0x9747_b28c;
    let m: u32 = 0x5bd1_e995;
    let r = 24;
    let len = data.len();
    let mut h: u32 = seed ^ len as u32;
    let mut i = 0;
    while i + 4 <= len {
        let mut k = u32::from_le_bytes([data[i], data[i + 1], data[i + 2], data[i + 3]]);
        k = k.wrapping_mul(m);
        k ^= k >> r;
        k = k.wrapping_mul(m);
        h = h.wrapping_mul(m);
        h ^= k;
        i += 4;
    }
    let rem = len - i;
    if rem >= 3 {
        h ^= (data[i + 2] as u32) << 16;
    }
    if rem >= 2 {
        h ^= (data[i + 1] as u32) << 8;
    }
    if rem >= 1 {
        h ^= data[i] as u32;
        h = h.wrapping_mul(m);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(m);
    h ^= h >> 15;
    h
}

// ---------------------------------------------------------------------------
// PostgreSQL
// ---------------------------------------------------------------------------

pub struct PgSink {
    client: tokio_postgres::Client,
    schema: String,
    table: String,
    cols: Vec<(String, ColType)>,
    /// append (default) | upsert (keep the latest row per key; op = "d" deletes)
    mode: String,
    key: Option<String>,
}

fn write_mode(c: &NodeCtx) -> (String, Option<String>) {
    let mode = c.config.get("write_mode").and_then(|v| v.as_str()).unwrap_or("append").to_string();
    let key = c.config.get("key_field").and_then(|v| v.as_str()).filter(|x| !x.is_empty()).map(String::from);
    (mode, key)
}

fn qi(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

impl PgSink {
    async fn open(c: &NodeCtx, table: String) -> anyhow::Result<Self> {
        let p = &c.run.infra.postgres;
        let conn_str = format!("host={} port={} dbname={} user={} password={} connect_timeout=8", p.host, p.port, p.database, p.user, p.password);
        let mut last = None;
        for attempt in 0..5 {
            match tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await {
                Ok((client, conn)) => {
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    let schema = c.settings().postgres.schema.clone();
                    client.batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS {}", qi(&schema))).await?;
                    let (mode, key) = write_mode(c);
                    if mode == "upsert" {
                        c.log("info", format!("{}: upsert mode: one row per key, deletes applied", c.label));
                    }
                    return Ok(Self { client, schema, table, cols: vec![], mode, key });
                }
                Err(e) => last = Some(e),
            }
            if attempt == 0 {
                c.log("warn", format!("waiting for PostgreSQL at {}:{}…", p.host, p.port));
            }
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
        Err(anyhow::anyhow!("cannot connect to PostgreSQL at {}:{}: {}", p.host, p.port, last.map(|e| e.to_string()).unwrap_or_default()))
    }

    fn pg_type(t: ColType) -> &'static str {
        match t {
            ColType::Int => "BIGINT",
            ColType::Float => "DOUBLE PRECISION",
            ColType::Bool => "BOOLEAN",
            ColType::Timestamp => "TIMESTAMPTZ",
            ColType::Text => "TEXT",
        }
    }

    async fn ensure_columns(&mut self, recs: &[Record]) -> anyhow::Result<()> {
        let inferred = infer(recs);
        let full = format!("{}.{}", qi(&self.schema), qi(&self.table));
        if self.cols.is_empty() {
            // reuse an existing table's columns if it is already there
            let rows = self
                .client
                .query(
                    "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
                    &[&self.schema, &self.table],
                )
                .await?;
            if rows.is_empty() {
                let defs: Vec<String> = inferred.iter().map(|(k, t)| format!("{} {}", qi(k), Self::pg_type(*t))).collect();
                self.client.batch_execute(&format!("CREATE TABLE IF NOT EXISTS {full} ({})", defs.join(", "))).await?;
                self.cols = inferred.clone();
            } else {
                self.cols = rows
                    .iter()
                    .map(|r| {
                        let name: String = r.get(0);
                        let dt: String = r.get(1);
                        let t = match dt.as_str() {
                            "bigint" | "integer" | "smallint" => ColType::Int,
                            "double precision" | "real" | "numeric" => ColType::Float,
                            "boolean" => ColType::Bool,
                            d if d.starts_with("timestamp") => ColType::Timestamp,
                            _ => ColType::Text,
                        };
                        (name, t)
                    })
                    .collect();
            }
        }
        for (k, t) in inferred {
            if !self.cols.iter().any(|c| c.0 == k) {
                self.client.batch_execute(&format!("ALTER TABLE {full} ADD COLUMN IF NOT EXISTS {} {}", qi(&k), Self::pg_type(t))).await?;
                self.cols.push((k, t));
            }
        }
        Ok(())
    }

    async fn write(&mut self, rows: Vec<Row>) -> anyhow::Result<(u64, u64)> {
        let mut bad = 0u64;
        let recs: Vec<Record> = rows
            .into_iter()
            .filter_map(|r| match r {
                Row::Ok(o) => Some(o.rec),
                Row::Corrupt(_) => {
                    bad += 1;
                    None
                }
            })
            .collect();
        if recs.is_empty() {
            return Ok((0, bad));
        }
        self.ensure_columns(&recs).await?;
        let upsert = self.mode == "upsert";
        if upsert && self.key.is_none() {
            self.key = super::changes::detect_key(&recs[0]);
        }
        let upsert = upsert && self.key.as_ref().map(|k| self.cols.iter().any(|c| &c.0 == k)).unwrap_or(false);
        let mut buf = String::with_capacity(recs.len() * 200);
        for (seq, r) in recs.iter().enumerate() {
            let mut first = true;
            if upsert {
                buf.push_str(&seq.to_string());
                first = false;
            }
            for (k, t) in &self.cols {
                if !first {
                    buf.push(',');
                }
                first = false;
                match r.get(k) {
                    None | Some(Value::Null) => {}
                    Some(Value::String(s)) => {
                        if *t != ColType::Text && s.is_empty() {
                            // empty string in a typed column → NULL
                        } else {
                            buf.push('"');
                            buf.push_str(&s.replace('"', "\"\""));
                            buf.push('"');
                        }
                    }
                    Some(v @ (Value::Object(_) | Value::Array(_))) => {
                        buf.push('"');
                        buf.push_str(&v.to_string().replace('"', "\"\""));
                        buf.push('"');
                    }
                    Some(v) => buf.push_str(&v.to_string()),
                }
            }
            buf.push('\n');
        }
        let cols: Vec<String> = self.cols.iter().map(|c| qi(&c.0)).collect();
        let full = format!("{}.{}", qi(&self.schema), qi(&self.table));
        if !upsert {
            let stmt = format!("COPY {full} ({}) FROM STDIN WITH (FORMAT csv)", cols.join(", "));
            let sink = self.client.copy_in::<_, bytes::Bytes>(&stmt).await?;
            futures::pin_mut!(sink);
            sink.send(bytes::Bytes::from(buf)).await?;
            let n = sink.finish().await?;
            return Ok((n, bad));
        }
        // upsert: load the batch into a staging table, then replace the rows of every key it touches
        let key = qi(self.key.as_ref().unwrap());
        let stg = qi(&format!("datasim_stg_{}", self.table));
        self.client
            .batch_execute(&format!("DROP TABLE IF EXISTS pg_temp.{stg}; CREATE TEMP TABLE {stg} AS SELECT 0::bigint AS \"__seq\", * FROM {full} LIMIT 0"))
            .await?;
        let stmt = format!("COPY {stg} (\"__seq\", {}) FROM STDIN WITH (FORMAT csv)", cols.join(", "));
        let sink = self.client.copy_in::<_, bytes::Bytes>(&stmt).await?;
        futures::pin_mut!(sink);
        sink.send(bytes::Bytes::from(buf)).await?;
        let n = sink.finish().await?;
        let keep = if self.cols.iter().any(|c| c.0 == "op") { "WHERE x.\"op\" IS DISTINCT FROM 'd'" } else { "" };
        let res = self
            .client
            .batch_execute(&format!(
                "BEGIN; \
                 DELETE FROM {full} t USING (SELECT DISTINCT {key} AS k FROM {stg}) s WHERE t.{key} = s.k; \
                 INSERT INTO {full} ({c}) SELECT {c} FROM (SELECT DISTINCT ON ({key}) * FROM {stg} ORDER BY {key}, \"__seq\" DESC) x {keep}; \
                 COMMIT;",
                c = cols.join(", ")
            ))
            .await;
        if let Err(e) = res {
            let _ = self.client.batch_execute("ROLLBACK").await;
            return Err(e.into());
        }
        Ok((n, bad))
    }
}

// ---------------------------------------------------------------------------
// DuckDB
// ---------------------------------------------------------------------------

pub struct DuckSink {
    path: PathBuf,
    conn: Arc<std::sync::Mutex<duckdb::Connection>>,
    table: String,
    tmp: PathBuf,
    cols: Vec<String>,
    mode: String,
    key: Option<String>,
}

impl DuckSink {
    async fn write(&mut self, rows: Vec<Row>) -> anyhow::Result<(u64, u64)> {
        let mut bad = 0u64;
        let mut buf = String::new();
        let mut n = 0u64;
        if self.mode == "upsert" && self.key.is_none() {
            if let Some(Row::Ok(o)) = rows.iter().find(|r| matches!(r, Row::Ok(_))) {
                self.key = super::changes::detect_key(&o.rec);
            }
        }
        let upsert_key = if self.mode == "upsert" { self.key.clone() } else { None };
        for r in rows {
            match r {
                Row::Ok(o) => {
                    buf.push_str(&serde_json::to_string(&o.rec)?);
                    buf.push('\n');
                    n += 1;
                }
                Row::Corrupt(_) => bad += 1,
            }
        }
        if n == 0 {
            return Ok((0, bad));
        }
        std::fs::write(&self.tmp, buf)?;
        let conn = self.conn.clone();
        let tmp = self.tmp.to_string_lossy().to_string();
        let table = self.table.clone();
        let mut cols = std::mem::take(&mut self.cols);
        let res = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<String>> {
            let c = conn.lock().unwrap();
            let src = format!("read_json_auto({}, format='newline_delimited', sample_size=-1)", duck::sql_str(&tmp));
            let t = duck::ident(&table);
            if cols.is_empty() {
                c.execute_batch(&format!("CREATE TABLE IF NOT EXISTS {t} AS SELECT * FROM {src} LIMIT 0"))?;
                let mut st = c.prepare("SELECT column_name, data_type FROM information_schema.columns WHERE table_name = ? ORDER BY ordinal_position")?;
                let found: Vec<(String, String)> =
                    st.query_map([&table], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?.filter_map(|x| x.ok()).collect();
                // IDs that happen to look like UUIDs stay text, so other ID formats (SHP-…, prefixes) still fit
                for (name, ty) in &found {
                    if ty == "UUID" {
                        c.execute_batch(&format!("ALTER TABLE {t} ALTER COLUMN {} TYPE VARCHAR", duck::ident(name)))?;
                    }
                }
                cols = found.into_iter().map(|x| x.0).collect();
            }
            // add columns that appeared (schema evolution)
            let mut st = c.prepare(&format!("DESCRIBE SELECT * FROM {src}"))?;
            let incoming: Vec<(String, String)> = st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?.filter_map(|x| x.ok()).collect();
            let has_op = incoming.iter().any(|x| x.0 == "op");
            let key_in = upsert_key.as_ref().map(|k| incoming.iter().any(|x| &x.0 == k)).unwrap_or(false);
            for (name, ty) in incoming {
                if !cols.contains(&name) {
                    let ty = if ty == "UUID" { "VARCHAR".to_string() } else { ty };
                    c.execute_batch(&format!("ALTER TABLE {t} ADD COLUMN {} {ty}", duck::ident(&name)))?;
                    cols.push(name);
                }
            }
            match upsert_key.filter(|_| key_in) {
                None => c.execute_batch(&format!("INSERT INTO {t} BY NAME SELECT * FROM {src}"))?,
                Some(k) => {
                    // upsert: replace the rows of every key in the batch with the batch's last version of it
                    let k = duck::ident(&k);
                    let keep = if has_op { "AND \"op\" IS DISTINCT FROM 'd'" } else { "" };
                    let sql = format!(
                        "BEGIN; \
                         DELETE FROM {t} WHERE {k} IN (SELECT {k} FROM {src}); \
                         INSERT INTO {t} BY NAME SELECT * EXCLUDE (__seq, __rn) FROM ( \
                           SELECT *, row_number() OVER (PARTITION BY {k} ORDER BY __seq DESC) AS __rn \
                           FROM (SELECT *, row_number() OVER () AS __seq FROM {src})) WHERE __rn = 1 {keep}; \
                         COMMIT;"
                    );
                    if let Err(e) = c.execute_batch(&sql) {
                        let _ = c.execute_batch("ROLLBACK");
                        return Err(e.into());
                    }
                }
            }
            Ok(cols)
        })
        .await?;
        match res {
            Ok(c) => {
                self.cols = c;
                Ok((n, bad))
            }
            Err(e) => Err(e),
        }
    }
}
