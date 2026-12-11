//! "Entity changes (CDC)" component: turns a stream of entities into the change
//! history of a source database table. For every incoming entity it emits a
//! create (op "c"), then N updates (op "u") that change some fields over time,
//! and sometimes a delete (op "d"). Each change carries the full row after the
//! change, `changed_fields`, `updated_at`, and the row before the change in the
//! internal `_before` field (used by Debezium-format Kafka destinations).
//! Upsert-mode PostgreSQL / DuckDB destinations apply these as UPDATE / DELETE.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::time::Duration;

use rand::prelude::*;
use serde_json::Value;

use super::datagen::{format_ts, parse_tz, CountSpec, DelaySpec};
use super::graph::{field_specs, pool_refs};
use super::nodes::{now_ms, rec_ts, snake, Maker};
use super::*;

/// Internal field holding the row before the change.
pub const BEFORE: &str = "_before";

fn new_id(c: &mut NodeCtx) -> Value {
    Value::String(uuid::Builder::from_random_bytes(c.rng.random()).into_uuid().to_string())
}

/// The entity's key: configured, else the first `*_id` field that is not event bookkeeping.
pub fn detect_key(r: &Record) -> Option<String> {
    r.keys()
        .find(|k| k.ends_with("_id") && !["event_id", "parent_event_id", "correlation_id"].contains(&k.as_str()) && !k.starts_with('_'))
        .cloned()
}

pub async fn run(mut c: NodeCtx) -> anyhow::Result<()> {
    let cfg = c.config.clone();
    let refs = pool_refs(&cfg);
    c.wait_pools(&refs).await;
    let mut maker = Maker::new(&c, "change", "updated_at", None, false)?;
    let names: Vec<String> = field_specs(&cfg)?.iter().map(|f| f.name.clone()).collect();
    let count: CountSpec = cfg
        .get("count")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or(CountSpec { kind: "poisson".into(), mean: 2.0, ..Default::default() });
    let delay: DelaySpec = cfg
        .get("delay")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or(DelaySpec { kind: "exponential".into(), mean_secs: 14.0 * 86400.0 });
    let delete_p = cfg.get("delete_probability").and_then(|v| v.as_f64()).unwrap_or(0.05).clamp(0.0, 1.0);
    let per_update = cfg.get("fields_per_update").and_then(|v| v.as_u64()).unwrap_or(1).max(1) as usize;
    let emit_creates = cfg.get("emit_creates").and_then(|v| v.as_bool()).unwrap_or(true);
    let mut key_field: Option<String> = cfg.get("key_field").and_then(|v| v.as_str()).filter(|x| !x.is_empty()).map(String::from);
    let entity_cfg = cfg.get("entity").and_then(|v| v.as_str()).filter(|x| !x.is_empty()).map(snake);
    let tz = parse_tz(&c.settings().timezone);
    let realistic = c.realistic_timing();
    let continuous = c.continuous();
    let time_scale = c.settings().continuous_time_scale.max(0.000_001);
    let bs = c.batch_size();
    if names.is_empty() {
        c.log("warn", format!("{}: no fields to change are configured; only creates and deletes are emitted", c.label));
    }
    let mut heap: BinaryHeap<Reverse<(i64, u64)>> = BinaryHeap::new();
    let mut pending: HashMap<u64, Record> = HashMap::new();
    let mut seqno = 0u64;
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    let (mut n_upd, mut n_del) = (0u64, 0u64);

    loop {
        let batch = if continuous {
            tokio::select! {
                b = c.recv() => b,
                _ = tick.tick() => {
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
        let _ = c.run.checkpoint().await;
        let mut creates: Batch = Vec::with_capacity(batch.len());
        let mut changes: Batch = vec![];
        for parent in &batch {
            if key_field.is_none() {
                key_field = detect_key(parent);
                if let Some(k) = &key_field {
                    c.log("info", format!("{}: rows are identified by `{k}`", c.label));
                }
            }
            let ent = entity_cfg.clone().unwrap_or_else(|| {
                let et = parent.get("event_type").and_then(|v| v.as_str()).unwrap_or("row");
                et.strip_suffix("_created").unwrap_or(et).to_string()
            });
            let mut t = rec_ts(parent);
            let mut state = parent.clone();
            state.shift_remove(BEFORE);
            state.insert("updated_at".into(), Value::String(format_ts(t, &tz)));
            if emit_creates {
                let mut r = state.clone();
                r.insert("op".into(), Value::String("c".into()));
                r.insert("changed_fields".into(), Value::Array(vec![]));
                creates.push(r);
            }
            let k = count.sample(realistic, &mut c.rng);
            let mut last_event = state.get("event_id").cloned();
            for _ in 0..k {
                let mut d = delay.sample_ms(realistic, &mut c.rng).max(1000);
                if continuous {
                    d = ((d as f64) / time_scale).round().max(1.0) as i64;
                }
                t += d;
                let fresh = maker.make(Record::new(), t, None, &mut c.rng, &c.pools);
                let mut pick: Vec<&String> = names.iter().collect();
                pick.shuffle(&mut c.rng);
                let before = public_view(&state);
                let mut changed = vec![];
                for f in pick.into_iter().take(per_update) {
                    if let Some(v) = fresh.get(f) {
                        if state.get(f) != Some(v) {
                            state.insert(f.clone(), v.clone());
                            changed.push(Value::String(f.clone()));
                        }
                    }
                }
                if changed.is_empty() {
                    continue;
                }
                let eid = new_id(&mut c);
                state.insert("updated_at".into(), Value::String(format_ts(t, &tz)));
                let mut r = state.clone();
                r.insert("op".into(), Value::String("u".into()));
                r.insert("event_type".into(), Value::String(format!("{ent}_updated")));
                r.insert("event_id".into(), eid.clone());
                if let Some(p) = last_event.take() {
                    r.insert("parent_event_id".into(), p);
                }
                r.insert("changed_fields".into(), Value::Array(changed));
                r.insert(TS.into(), Value::from(t));
                r.insert(BEFORE.into(), Value::Object(before));
                last_event = Some(eid);
                changes.push(r);
                n_upd += 1;
            }
            if delete_p > 0.0 && c.rng.random_bool(delete_p) {
                let mut d = delay.sample_ms(realistic, &mut c.rng).max(1000);
                if continuous {
                    d = ((d as f64) / time_scale).round().max(1.0) as i64;
                }
                t += d;
                let before = public_view(&state);
                let mut r = state.clone();
                r.insert("updated_at".into(), Value::String(format_ts(t, &tz)));
                r.insert("op".into(), Value::String("d".into()));
                r.insert("event_type".into(), Value::String(format!("{ent}_deleted")));
                r.insert("event_id".into(), new_id(&mut c));
                if let Some(p) = last_event.take() {
                    r.insert("parent_event_id".into(), p);
                }
                r.insert("changed_fields".into(), Value::Array(vec![]));
                r.insert(TS.into(), Value::from(t));
                r.insert(BEFORE.into(), Value::Object(before));
                changes.push(r);
                n_del += 1;
            }
        }
        // creates pass straight through (they were counted by the entity generator)
        for chunk in creates.chunks(bs) {
            c.outputs.emit("out", chunk.to_vec()).await;
        }
        // updates and deletes count as generated records and respect the volume / rate limits
        let mut i = 0;
        while i < changes.len() {
            let end = (i + bs).min(changes.len());
            let allowed = c.limiter.acquire(&c.run, end - i).await;
            if allowed == 0 {
                break;
            }
            let chunk: Batch = changes[i..i + allowed].to_vec();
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
    if continuous && c.run.cancel.is_cancelled() && !pending.is_empty() {
        c.log("info", format!("{} scheduled future changes were discarded when the run stopped", pending.len()));
        pending.clear();
    }
    if !pending.is_empty() {
        let mut rest: Vec<(i64, u64)> = heap.into_iter().map(|Reverse(x)| x).collect();
        rest.sort();
        let recs: Batch = rest.into_iter().filter_map(|(_, k)| pending.remove(&k)).collect();
        for chunk in recs.chunks(bs) {
            c.outputs.emit("out", chunk.to_vec()).await;
        }
    }
    c.log("info", format!("{}: {n_upd} updates and {n_del} deletes generated", c.label));
    Ok(())
}
