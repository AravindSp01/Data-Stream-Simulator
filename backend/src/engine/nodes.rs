//! Node implementations. Each node runs as its own task: sources generate,
//! processors transform their input stream, sinks deliver it.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::Context as _;
use rand::distr::weighted::WeightedIndex;
use rand::prelude::*;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use super::expr::Expr;
use super::datagen::*;
use super::graph::{entity_count, field_specs, pool_refs};
use super::*;
use crate::model::GenerationMode;

pub async fn run_node(c: NodeCtx) -> anyhow::Result<()> {
    match c.kind.as_str() {
        "entity" => entity(c).await,
        "ticker" => ticker(c).await,
        "event" => event(c).await,
        "filter" => filter(c).await,
        "router" => router(c).await,
        "transform" => transform(c).await,
        "counter" => counter(c).await,
        "aggregate" => aggregate(c).await,
        "python" => python(c).await,
        "sql" => sql(c).await,
        "changes" => super::changes::run(c).await,
        "kafka_sink" | "file_sink" | "postgres_sink" | "duckdb_sink" => super::sinks::run_sink(c).await,
        other => anyhow::bail!("unknown component kind `{other}`"),
    }
}

fn cs<'a>(c: &'a Value, k: &str) -> Option<&'a str> {
    c.get(k).and_then(|v| v.as_str()).filter(|s| !s.is_empty())
}

pub fn snake(s: &str) -> String {
    let mut out = String::new();
    for ch in s.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
        } else if !out.ends_with('_') {
            out.push('_');
        }
    }
    out.trim_matches('_').to_string()
}

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub fn rec_ts(r: &Record) -> i64 {
    r.get(TS).and_then(|v| v.as_i64()).unwrap_or_else(now_ms)
}

// ---------------------------------------------------------------------------
// Record maker shared by generator nodes
// ---------------------------------------------------------------------------

pub struct Maker {
    id_field: Option<String>,
    id_kind: String,
    id_prefix: String,
    seq: u64,
    fields: Vec<CompiledField>,
    gs: GenState,
    pub event_type: String,
    time_field: String,
    meta: bool,
}

impl Maker {
    pub fn new(c: &NodeCtx, default_event: &str, default_time: &str, default_id: Option<&str>, meta: bool) -> anyhow::Result<Self> {
        let cfg = &c.config;
        let mode = c.mode();
        let fields = field_specs(cfg)?
            .iter()
            .map(|f| CompiledField::compile(f, mode))
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(Self {
            id_field: cs(cfg, "id_field").map(String::from).or(default_id.map(String::from)),
            id_kind: cs(cfg, "id_format").unwrap_or("uuid").to_string(),
            id_prefix: cs(cfg, "id_prefix").unwrap_or("").to_string(),
            seq: cfg.get("id_start").and_then(|v| v.as_u64()).unwrap_or(1),
            fields,
            gs: GenState::new(parse_tz(&c.settings().timezone)),
            event_type: cs(cfg, "event_type").map(String::from).unwrap_or_else(|| default_event.to_string()),
            time_field: cs(cfg, "time_field").unwrap_or(default_time).to_string(),
            meta,
        })
    }

    fn new_id(&mut self, rng: &mut SimRng) -> Value {
        match self.id_kind.as_str() {
            "sequence" | "seq" => {
                let v = self.seq;
                self.seq += 1;
                if self.id_prefix.is_empty() { Value::from(v) } else { Value::String(format!("{}{v}", self.id_prefix)) }
            }
            "short" => Value::String(format!("{}{:010x}", self.id_prefix, rng.random::<u64>() & 0xff_ffff_ffff)),
            _ => {
                let u = uuid::Builder::from_random_bytes(rng.random()).into_uuid().to_string();
                Value::String(format!("{}{u}", self.id_prefix))
            }
        }
    }

    pub fn make(&mut self, mut r: Record, ts: i64, corr: Option<Value>, rng: &mut SimRng, pools: &Pools) -> Record {
        let mut own_id = None;
        if let Some(idf) = self.id_field.clone() {
            let id = self.new_id(rng);
            own_id = Some(id.clone());
            r.insert(idf, id);
        }
        let mut ctx = RecCtx::default();
        let mut extras = vec![];
        for f in &self.fields {
            let v = f.generate(&r, ts, &mut ctx, &mut self.gs, pools, rng, &mut extras);
            r.insert(f.name.clone(), v);
            for (k, v) in extras.drain(..) {
                r.insert(k, v);
            }
        }
        if self.meta {
            r.insert(self.time_field.clone(), Value::String(format_ts(ts, &self.gs.tz)));
            r.insert("event_type".into(), Value::String(self.event_type.clone()));
            let eid = Value::String(uuid::Builder::from_random_bytes(rng.random()).into_uuid().to_string());
            let corr = corr.or(own_id).unwrap_or_else(|| eid.clone());
            r.insert("event_id".into(), eid);
            r.insert("correlation_id".into(), corr);
        }
        r.insert(TS.into(), Value::from(ts));
        r
    }
}

// ---------------------------------------------------------------------------
// Sources
// ---------------------------------------------------------------------------

async fn entity(mut c: NodeCtx) -> anyhow::Result<()> {
    let cfg = c.config.clone();
    let count = entity_count(&cfg, c.settings().users);
    let name = cs(&cfg, "entity").map(snake).unwrap_or_else(|| snake(&c.label));
    let refs = pool_refs(&cfg);
    c.wait_pools(&refs).await;
    let mut maker = Maker::new(&c, &format!("{name}_created"), "created_at", Some(&format!("{name}_id")), cfg.get("meta").and_then(|v| v.as_bool()).unwrap_or(true))?;
    let bs = c.batch_size();
    let realistic = c.realistic_timing();
    let continuous = c.continuous();
    let emit_active = c.outputs.connected("active");

    let make_batch = |c: &mut NodeCtx, maker: &mut Maker, n: usize, now: Option<i64>| -> Batch {
        (0..n)
            .map(|_| {
                let ts = now.unwrap_or_else(|| c.time.sample(realistic, &mut c.rng));
                maker.make(Record::new(), ts, None, &mut c.rng, &c.pools)
            })
            .collect()
    };

    // 1) the initial population
    let pool = if c.needs_pool {
        // materialise the full population first so that referencing components never wait on our output
        let mut all = Vec::with_capacity(count as usize);
        let mut left = count as usize;
        while left > 0 {
            let n = left.min(bs);
            all.extend(make_batch(&mut c, &mut maker, n, None));
            left -= n;
        }
        all.sort_by_key(rec_ts);
        let pool = c.publish_pool(all);
        c.log("info", format!("{count} {name} records materialised (kept in memory for lookups)"));
        let mut i = 0;
        while i < count as usize {
            if !c.run.checkpoint().await {
                break;
            }
            let chunk: Batch = pool.read()[i..(i + bs).min(count as usize)].to_vec();
            let allowed = c.limiter.acquire(&c.run, chunk.len()).await;
            if allowed == 0 {
                break;
            }
            let chunk: Batch = chunk.into_iter().take(allowed).collect();
            i += bs;
            if emit_active && !continuous {
                c.outputs.emit_again("active", chunk.clone()).await;
            }
            c.outputs.emit("out", chunk).await;
        }
        Some(pool)
    } else {
        let mut left = count as usize;
        while left > 0 {
            if !c.run.checkpoint().await {
                break;
            }
            let n = c.limiter.acquire(&c.run, left.min(bs)).await;
            if n == 0 {
                break;
            }
            let mut b = make_batch(&mut c, &mut maker, n, None);
            b.sort_by_key(rec_ts);
            left -= n;
            if emit_active {
                c.outputs.emit_again("active", b.clone()).await;
            }
            c.outputs.emit("out", b).await;
        }
        None
    };

    // 2) continuous: returning entities ("active") and new sign-ups ("out")
    if continuous && !c.run.cancel.is_cancelled() {
        let pool = pool.expect("continuous mode always keeps a pool");
        let rate = cfg.get("rate").and_then(|v| v.as_f64()).unwrap_or(c.settings().continuous_rate).max(0.0);
        let new_rate = cfg.get("new_per_sec").and_then(|v| v.as_f64()).unwrap_or(0.0).max(0.0);
        c.log("info", format!("streaming: ~{rate}/s returning {name}, ~{new_rate}/s new"));
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        let (mut acc_a, mut acc_n) = (0.0f64, 0.0f64);
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                _ = c.run.cancel.cancelled() => break,
            }
            if !c.run.checkpoint().await {
                break;
            }
            let realistic_rate = if realistic { c.time.weight(now_ms()) / 0.8 } else { 1.0 };
            acc_a += rate * 0.1 * realistic_rate;
            acc_n += new_rate * 0.1;
            let na = acc_a.floor() as usize;
            let nn = acc_n.floor() as usize;
            acc_a -= na as f64;
            acc_n -= nn as f64;
            if nn > 0 {
                let n = c.limiter.acquire(&c.run, nn).await;
                if n == 0 {
                    break;
                }
                let b = make_batch(&mut c, &mut maker, n, Some(now_ms()));
                pool.write().extend(b.iter().cloned());
                if emit_active {
                    c.outputs.emit_again("active", b.clone()).await;
                }
                c.outputs.emit("out", b).await;
            }
            if na > 0 && emit_active {
                let n = c.limiter.acquire(&c.run, na).await;
                if n == 0 {
                    break;
                }
                let b: Batch = {
                    let p = pool.read();
                    if p.is_empty() {
                        vec![]
                    } else {
                        (0..n)
                            .map(|_| {
                                let mut r = p[c.rng.random_range(0..p.len())].clone();
                                r.insert(TS.into(), Value::from(now_ms()));
                                r
                            })
                            .collect()
                    }
                };
                c.outputs.emit("active", b).await;
            }
        }
    }
    Ok(())
}

async fn ticker(mut c: NodeCtx) -> anyhow::Result<()> {
    let cfg = c.config.clone();
    let name = snake(&c.label);
    let refs = pool_refs(&cfg);
    c.wait_pools(&refs).await;
    let mut maker = Maker::new(&c, &format!("{name}_tick"), "event_time", None, true)?;
    let interval = cfg.get("interval_secs").and_then(|v| v.as_f64()).unwrap_or(3600.0).max(0.001);
    let per: CountSpec = cfg.get("per_tick").and_then(|v| serde_json::from_value(v.clone()).ok()).unwrap_or_default();
    let realistic = c.realistic_timing();
    let bs = c.batch_size();
    if c.continuous() {
        let mut tick = tokio::time::interval(Duration::from_secs_f64(interval));
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                _ = c.run.cancel.cancelled() => break,
            }
            if !c.run.checkpoint().await {
                break;
            }
            let n = per.sample(realistic, &mut c.rng) as usize;
            let n = c.limiter.acquire(&c.run, n).await;
            if n == 0 && c.run.cancel.is_cancelled() {
                break;
            }
            let now = now_ms();
            let b: Batch = (0..n).map(|_| maker.make(Record::new(), now, None, &mut c.rng, &c.pools)).collect();
            c.outputs.emit("out", b).await;
        }
    } else {
        let step = (interval * 1000.0) as i64;
        let mut t = c.time.start_ms;
        let mut buf: Batch = Vec::with_capacity(bs);
        while t < c.time.end_ms {
            let n = per.sample(realistic, &mut c.rng) as usize;
            for _ in 0..n {
                buf.push(maker.make(Record::new(), t, None, &mut c.rng, &c.pools));
            }
            if buf.len() >= bs {
                if !c.run.checkpoint().await {
                    return Ok(());
                }
                let n = c.limiter.acquire(&c.run, buf.len()).await;
                if n == 0 {
                    return Ok(());
                }
                buf.truncate(n);
                c.outputs.emit("out", std::mem::take(&mut buf)).await;
            }
            t += step;
        }
        if !buf.is_empty() {
            let n = c.limiter.acquire(&c.run, buf.len()).await;
            buf.truncate(n);
            c.outputs.emit("out", buf).await;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Event generator (children per parent record)
// ---------------------------------------------------------------------------

async fn event(mut c: NodeCtx) -> anyhow::Result<()> {
    let cfg = c.config.clone();
    let name = snake(cs(&cfg, "event_type").unwrap_or(&c.label));
    let refs = pool_refs(&cfg);
    c.wait_pools(&refs).await;
    let mut maker = Maker::new(&c, &name, "event_time", None, true)?;
    let count: CountSpec = cfg.get("count").and_then(|v| serde_json::from_value(v.clone()).ok()).unwrap_or_default();
    let delay: DelaySpec = cfg.get("delay").and_then(|v| serde_json::from_value(v.clone()).ok()).unwrap_or_default();
    let sequential = cs(&cfg, "spacing") != Some("independent");
    let inherit = cfg.get("inherit").cloned().unwrap_or(json!("auto"));
    let inherit_list: Option<HashSet<String>> =
        inherit.as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect());
    let inherit_all = inherit.as_str() == Some("all");
    let realistic = c.realistic_timing();
    let faults = c.settings().faults.clone();
    let spikes = if faults.enabled { faults.spikes } else { 0.0 };
    let bs = c.batch_size();
    let continuous = c.continuous();
    let time_scale = c.settings().continuous_time_scale.max(0.000_001);
    // continuous mode: children wait in a time-ordered queue until their event time
    let mut heap: BinaryHeap<Reverse<(i64, u64)>> = BinaryHeap::new();
    let mut pending: HashMap<u64, Record> = HashMap::new();
    let mut seqno = 0u64;
    let mut tick = tokio::time::interval(Duration::from_millis(100));

    loop {
        let batch = if continuous {
            tokio::select! {
                b = c.recv() => b,
                _ = tick.tick() => {
                    // hold queued events while the run is paused
                    let _ = c.run.checkpoint().await;
                    let now = now_ms();
                    let mut due = vec![];
                    while let Some(Reverse((t, k))) = heap.peek().cloned() {
                        if t > now { break; }
                        heap.pop();
                        if let Some(r) = pending.remove(&k) { due.push(r); }
                    }
                    for chunk in due.chunks(bs) {
                        c.outputs.emit("out", chunk.to_vec()).await;
                    }
                    continue;
                }
            }
        } else {
            c.recv().await
        };
        let Some(batch) = batch else { break };
        // pauses here while the run is paused (state stays in memory)
        let _ = c.run.checkpoint().await;
        let mut out: Batch = Vec::with_capacity(batch.len());
        for parent in &batch {
            let mut k = count.sample(realistic, &mut c.rng);
            if spikes > 0.0 && c.rng.random_bool(spikes.min(1.0)) {
                k = (k as f64 * faults.spike_multiplier).round() as u64;
            }
            let mut t = rec_ts(parent);
            for _ in 0..k {
                let mut d = delay.sample_ms(realistic, &mut c.rng);
                if continuous {
                    d = (d as f64 / time_scale).round() as i64;
                }
                let ts = if sequential {
                    t += d;
                    t
                } else {
                    rec_ts(parent) + d
                };
                let mut base = Record::new();
                for (key, v) in parent {
                    let keep = if let Some(l) = &inherit_list {
                        l.contains(key)
                    } else if inherit_all {
                        !key.starts_with('_') && key != "event_id" && key != "event_type" && key != "parent_event_id"
                    } else {
                        key.ends_with("_id") && key != "event_id" && key != "parent_event_id"
                    };
                    if keep {
                        base.insert(key.clone(), v.clone());
                    }
                }
                if let Some(pe) = parent.get("event_id") {
                    base.insert("parent_event_id".into(), pe.clone());
                }
                let corr = parent.get("correlation_id").cloned();
                out.push(maker.make(base, ts, corr, &mut c.rng, &c.pools));
            }
        }
        // respect volume/rate limits
        let mut i = 0;
        while i < out.len() {
            let end = (i + bs).min(out.len());
            let allowed = c.limiter.acquire(&c.run, end - i).await;
            if allowed == 0 {
                break;
            }
            let chunk: Batch = out[i..i + allowed].to_vec();
            i += allowed;
            if continuous {
                for r in chunk {
                    seqno += 1;
                    heap.push(Reverse((rec_ts(&r), seqno)));
                    pending.insert(seqno, r);
                }
            } else {
                c.outputs.emit("out", chunk).await;
            }
        }
    }
    // a stopped continuous run drops events scheduled for the future: they have not happened yet
    if continuous && c.run.cancel.is_cancelled() && !pending.is_empty() {
        c.log("info", format!("{} scheduled future events were discarded when the run stopped", pending.len()));
        pending.clear();
    }
    // flush whatever is still queued
    if !pending.is_empty() {
        let mut rest: Vec<(i64, u64)> = heap.into_iter().map(|Reverse(x)| x).collect();
        rest.sort();
        let recs: Batch = rest.into_iter().filter_map(|(_, k)| pending.remove(&k)).collect();
        for chunk in recs.chunks(bs) {
            c.outputs.emit("out", chunk.to_vec()).await;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Logic and processing
// ---------------------------------------------------------------------------

async fn filter(mut c: NodeCtx) -> anyhow::Result<()> {
    let cond = cs(&c.config, "condition").map(Expr::compile).transpose()?;
    let p = c.config.get("probability").and_then(|v| v.as_f64()).unwrap_or(1.0).clamp(0.0, 1.0);
    while let Some(b) = c.recv().await {
        let (mut pass, mut rej) = (vec![], vec![]);
        for r in b {
            let ok = cond.as_ref().map(|e| e.eval_bool(&r, &[])).unwrap_or(true) && (p >= 1.0 || c.rng.random_bool(p));
            if ok { pass.push(r) } else { rej.push(r) }
        }
        c.outputs.emit("out", pass).await;
        if c.outputs.connected("rejected") {
            c.outputs.emit("rejected", rej).await;
        }
    }
    Ok(())
}

async fn router(mut c: NodeCtx) -> anyhow::Result<()> {
    let routes = c.config.get("routes").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let prob = cs(&c.config, "mode") == Some("probability");
    let names: Vec<String> = routes.iter().map(|r| r.get("name").and_then(|v| v.as_str()).unwrap_or("route").to_string()).collect();
    let conds: Vec<Option<Expr>> = routes
        .iter()
        .map(|r| r.get("condition").and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()).map(Expr::compile).transpose())
        .collect::<anyhow::Result<_>>()?;
    let weights = if prob && !routes.is_empty() {
        Some(WeightedIndex::new(routes.iter().map(|r| r.get("weight").and_then(|v| v.as_f64()).unwrap_or(1.0).max(0.0))).context("router weights")?)
    } else {
        None
    };
    while let Some(b) = c.recv().await {
        let mut buckets: HashMap<String, Batch> = HashMap::new();
        for r in b {
            let port = if let Some(w) = &weights {
                names[w.sample(&mut c.rng)].clone()
            } else {
                conds
                    .iter()
                    .position(|e| e.as_ref().map(|e| e.eval_bool(&r, &[])).unwrap_or(false))
                    .map(|i| names[i].clone())
                    .unwrap_or_else(|| "default".into())
            };
            buckets.entry(port).or_default().push(r);
        }
        for (p, b) in buckets {
            c.outputs.emit(&p, b).await;
        }
    }
    Ok(())
}

async fn transform(mut c: NodeCtx) -> anyhow::Result<()> {
    let cfg = c.config.clone();
    let sets: Vec<(String, Expr)> = cfg
        .get("set")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(|r| Some((r.get("field")?.as_str()?.to_string(), r.get("expr")?.as_str()?.to_string())))
        .map(|(f, e)| Expr::compile(&e).map(|x| (f, x)))
        .collect::<anyhow::Result<_>>()?;
    let renames: Vec<(String, String)> = cfg
        .get("rename")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(|r| Some((r.get("from")?.as_str()?.to_string(), r.get("to")?.as_str()?.to_string())))
        .collect();
    let drops: Vec<String> = cfg.get("drop").and_then(|v| v.as_array()).map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
    let refs = pool_refs(&cfg);
    c.wait_pools(&refs).await;
    let mut maker = Maker::new(&c, "", "", None, false)?;
    let mut errs = 0u64;
    while let Some(b) = c.recv().await {
        let mut out = Vec::with_capacity(b.len());
        for mut r in b {
            let ts = rec_ts(&r);
            for (f, e) in &sets {
                match e.eval(&r, &[]) {
                    Ok(v) => {
                        r.insert(f.clone(), v);
                    }
                    Err(err) => {
                        errs += 1;
                        if errs <= 5 {
                            c.log("warn", err.to_string());
                        }
                        r.insert(f.clone(), Value::Null);
                    }
                }
            }
            r = maker.make(r, ts, None, &mut c.rng, &c.pools);
            for (from, to) in &renames {
                if let Some(v) = r.shift_remove(from) {
                    r.insert(to.clone(), v);
                }
            }
            for d in &drops {
                r.shift_remove(d);
            }
            out.push(r);
        }
        c.metrics().errors.store(errs, Ordering::Relaxed);
        c.outputs.emit("out", out).await;
    }
    Ok(())
}

async fn counter(mut c: NodeCtx) -> anyhow::Result<()> {
    let cfg = c.config.clone();
    let key = cs(&cfg, "key_field").unwrap_or("id").to_string();
    let delta = Expr::compile(cs(&cfg, "delta").unwrap_or("-1"))?;
    let reject = Expr::compile(cs(&cfg, "reject_when").unwrap_or("state < 0"))?;
    let field = cs(&cfg, "state_field").unwrap_or("state_value").to_string();
    let initial = cfg.get("initial").and_then(|v| v.as_f64()).unwrap_or(100.0);
    let initial_max = cfg.get("initial_max").and_then(|v| v.as_f64()).unwrap_or(initial).max(initial);
    let refill = cfg.get("refill_to").and_then(|v| v.as_f64());
    let mut state: HashMap<String, f64> = HashMap::new();
    while let Some(b) = c.recv().await {
        let (mut ok, mut rej) = (vec![], vec![]);
        for mut r in b {
            let k = r.get(&key).map(|v| v.as_str().map(String::from).unwrap_or_else(|| v.to_string())).unwrap_or_default();
            let cur = *state.entry(k.clone()).or_insert_with(|| if initial_max > initial { c.rng.random_range(initial..=initial_max).round() } else { initial });
            let d = delta.eval(&r, &[("state", Value::from(cur))]).ok().and_then(|v| v.as_f64()).unwrap_or(0.0);
            let next = cur + d;
            if reject.eval_bool(&r, &[("state", Value::from(next))]) {
                r.insert(field.clone(), Value::from(cur));
                if let Some(rf) = refill {
                    state.insert(k, rf); // e.g. restock after a stock-out
                }
                rej.push(r);
            } else {
                state.insert(k, next);
                r.insert(field.clone(), Value::from(next));
                ok.push(r);
            }
        }
        c.outputs.emit("out", ok).await;
        c.outputs.emit("rejected", rej).await;
    }
    Ok(())
}

#[derive(Default, Clone)]
struct Agg {
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
    distinct: HashSet<String>,
}

async fn aggregate(mut c: NodeCtx) -> anyhow::Result<()> {
    let cfg = c.config.clone();
    let group: Vec<String> = cfg.get("group_by").and_then(|v| v.as_array()).map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
    let win = (cfg.get("window_secs").and_then(|v| v.as_f64()).unwrap_or(3600.0).max(1.0) * 1000.0) as i64;
    let lateness = (cfg.get("allowed_lateness_secs").and_then(|v| v.as_f64()).unwrap_or(win as f64 / 1000.0) * 1000.0) as i64;
    let aggs: Vec<(String, String, String)> = cfg
        .get("aggregations")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|a| {
            let op = a.get("op").and_then(|v| v.as_str()).unwrap_or("count").to_string();
            let f = a.get("field").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let name = a.get("as").and_then(|v| v.as_str()).map(String::from).unwrap_or_else(|| format!("{op}_{}", if f.is_empty() { "records" } else { &f }));
            (op, f, name)
        })
        .collect();
    let tz = parse_tz(&c.settings().timezone);
    let event_type = cs(&cfg, "event_type").unwrap_or("aggregate").to_string();
    type Key = (i64, Vec<String>);
    let mut windows: HashMap<Key, (Vec<Value>, Vec<Agg>)> = HashMap::new();
    let mut watermark = i64::MIN;
    let mut dropped_late = 0u64;

    let emit_closed = |windows: &mut HashMap<Key, (Vec<Value>, Vec<Agg>)>, upto: i64, rng: &mut SimRng| -> Batch {
        let mut keys: Vec<Key> = windows.keys().filter(|k| k.0 + win <= upto).cloned().collect();
        keys.sort();
        keys.into_iter()
            .filter_map(|k| {
                let (gv, st) = windows.remove(&k)?;
                let mut r = Record::new();
                for (g, v) in group.iter().zip(gv) {
                    r.insert(g.clone(), v);
                }
                r.insert("window_start".into(), Value::String(format_ts(k.0, &tz)));
                r.insert("window_end".into(), Value::String(format_ts(k.0 + win, &tz)));
                for ((op, _, name), a) in aggs.iter().zip(st) {
                    let v = match op.as_str() {
                        "sum" => json!((a.sum * 100.0).round() / 100.0),
                        "avg" => json!(if a.count > 0 { ((a.sum / a.count as f64) * 100.0).round() / 100.0 } else { 0.0 }),
                        "min" => json!(a.min),
                        "max" => json!(a.max),
                        "count_distinct" => json!(a.distinct.len()),
                        _ => json!(a.count),
                    };
                    r.insert(name.clone(), v);
                }
                r.insert("event_time".into(), Value::String(format_ts(k.0 + win, &tz)));
                r.insert("event_type".into(), Value::String(event_type.clone()));
                r.insert("event_id".into(), Value::String(uuid::Builder::from_random_bytes(rng.random()).into_uuid().to_string()));
                r.insert("correlation_id".into(), Value::Null);
                r.insert(TS.into(), Value::from(k.0 + win));
                Some(r)
            })
            .collect()
    };

    while let Some(b) = c.recv().await {
        for r in &b {
            let ts = rec_ts(r);
            if ts + lateness < watermark {
                dropped_late += 1;
                continue;
            }
            watermark = watermark.max(ts - lateness);
            let start = ts.div_euclid(win) * win;
            let gv: Vec<Value> = group.iter().map(|g| r.get(g).cloned().unwrap_or(Value::Null)).collect();
            let key = (start, gv.iter().map(|v| v.to_string()).collect());
            let e = windows.entry(key).or_insert_with(|| (gv, vec![Agg { min: f64::MAX, max: f64::MIN, ..Default::default() }; aggs.len()]));
            for ((op, f, _), a) in aggs.iter().zip(e.1.iter_mut()) {
                a.count += 1;
                let v = r.get(f);
                if op == "count_distinct" {
                    if let Some(v) = v {
                        a.distinct.insert(v.to_string());
                    }
                } else if let Some(x) = v.and_then(|v| v.as_f64()) {
                    a.sum += x;
                    a.min = a.min.min(x);
                    a.max = a.max.max(x);
                }
            }
        }
        let out = emit_closed(&mut windows, watermark, &mut c.rng);
        c.outputs.emit("out", out).await;
    }
    let out = emit_closed(&mut windows, i64::MAX, &mut c.rng);
    c.outputs.emit("out", out).await;
    if dropped_late > 0 {
        c.log("info", format!("{dropped_late} late records were outside the allowed lateness and dropped"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Custom logic: Python and SQL
// ---------------------------------------------------------------------------

async fn python(mut c: NodeCtx) -> anyhow::Result<()> {
    let code = cs(&c.config, "code").unwrap_or("def process(record):\n    return record\n").to_string();
    let allow_net = c.config.get("allow_network").and_then(|v| v.as_bool()).unwrap_or(false);
    let allow_fs = c.config.get("allow_filesystem").and_then(|v| v.as_bool()).unwrap_or(false);
    let timeout = c.config.get("timeout_secs").and_then(|v| v.as_f64()).unwrap_or(30.0).max(0.1);
    let mut sandbox = String::new();
    if !allow_net {
        sandbox.push_str("import socket as __s\ndef __blocked(*a, **k):\n    raise PermissionError('network access is disabled for this component')\n__s.socket = __blocked\n__s.create_connection = __blocked\n");
    }
    if !allow_fs {
        sandbox.push_str("import builtins as __b\ndef __no_open(*a, **k):\n    raise PermissionError('filesystem access is disabled for this component')\n__b.open = __no_open\n");
    }
    let script = format!(
        "import sys, json\n{sandbox}\n{code}\n\ndef __run():\n    for line in sys.stdin:\n        batch = json.loads(line)\n        out = []\n        for r in batch:\n            try:\n                res = process(r)\n            except Exception as e:\n                sys.stderr.write('record error: %r\\n' % (e,))\n                sys.stderr.flush()\n                continue\n            if res is None:\n                continue\n            if isinstance(res, list):\n                out.extend(res)\n            else:\n                out.append(res)\n        sys.stdout.write(json.dumps(out, default=str) + '\\n')\n        sys.stdout.flush()\n\n__run()\n"
    );
    let dir = c.run.run_dir.join("tmp");
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(format!("{}.py", snake(&c.id)));
    std::fs::write(&path, script)?;
    let py = std::env::var("DATASIM_PYTHON").unwrap_or_else(|_| "python3".into());
    let mut child = tokio::process::Command::new(&py)
        .arg("-I")
        .arg("-u")
        .arg(&path)
        .current_dir(&dir)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("could not start `{py}` for the Python component"))?;
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();
    let stderr = child.stderr.take().unwrap();
    let run = c.run.clone();
    let id = c.id.clone();
    let metrics = c.metrics().clone();
    tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        let mut n = 0;
        while let Ok(Some(l)) = lines.next_line().await {
            metrics.errors.fetch_add(1, Ordering::Relaxed);
            n += 1;
            if n <= 20 {
                run.log("warn", Some(&id), format!("python: {l}"));
            }
        }
    });
    while let Some(b) = c.recv().await {
        let last_ts = b.last().map(rec_ts).unwrap_or_else(now_ms);
        let payload: Vec<Record> = b.iter().map(public_view).collect();
        let mut line = serde_json::to_string(&payload)?;
        line.push('\n');
        stdin.write_all(line.as_bytes()).await.context("python process exited")?;
        let resp = tokio::time::timeout(Duration::from_secs_f64(timeout), stdout.next_line())
            .await
            .map_err(|_| anyhow::anyhow!("python component timed out after {timeout}s on a batch"))??
            .ok_or_else(|| anyhow::anyhow!("python process exited unexpectedly"))?;
        let out: Vec<Value> = serde_json::from_str(&resp).context("python output was not a JSON list")?;
        let out: Batch = out
            .into_iter()
            .filter_map(|v| match v {
                Value::Object(mut m) => {
                    m.entry(TS.to_string()).or_insert(Value::from(last_ts));
                    Some(m)
                }
                _ => None,
            })
            .collect();
        c.outputs.emit("out", out).await;
    }
    drop(stdin);
    let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
    Ok(())
}

async fn sql(mut c: NodeCtx) -> anyhow::Result<()> {
    let query = cs(&c.config, "query").unwrap_or("SELECT * FROM input").to_string();
    let dir = c.run.run_dir.join("tmp");
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(format!("{}.ndjson", snake(&c.id)));
    let conn = std::sync::Arc::new(std::sync::Mutex::new(super::duck::offline(duckdb::Connection::open_in_memory()?)?));
    while let Some(b) = c.recv().await {
        let last_ts = b.last().map(rec_ts).unwrap_or_else(now_ms);
        let mut buf = String::new();
        for r in &b {
            buf.push_str(&serde_json::to_string(r)?);
            buf.push('\n');
        }
        std::fs::write(&path, buf)?;
        let conn2 = conn.clone();
        let q = query.clone();
        let p = path.to_string_lossy().replace('\'', "''");
        let rows: anyhow::Result<Vec<String>> = tokio::task::spawn_blocking(move || {
            let conn = conn2.lock().unwrap();
            conn.execute_batch(&format!(
                "CREATE OR REPLACE TEMP TABLE input AS SELECT * FROM read_json_auto('{p}', format='newline_delimited', sample_size=-1)"
            ))?;
            let mut stmt = conn.prepare(&format!("SELECT to_json(t)::VARCHAR FROM ({q}) t"))?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?.collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .await?;
        match rows {
            Ok(rows) => {
                let out: Batch = rows
                    .into_iter()
                    .filter_map(|s| serde_json::from_str::<Value>(&s).ok())
                    .filter_map(|v| match v {
                        Value::Object(mut m) => {
                            m.entry(TS.to_string()).or_insert(Value::from(last_ts));
                            Some(m)
                        }
                        _ => None,
                    })
                    .collect();
                c.outputs.emit("out", out).await;
            }
            Err(e) => {
                c.metrics().errors.fetch_add(1, Ordering::Relaxed);
                c.log("error", format!("SQL failed on a batch of {} records: {e:#}", b.len()));
            }
        }
    }
    let _ = std::fs::remove_file(&path);
    let _ = GenerationMode::Random;
    Ok(())
}
