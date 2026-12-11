//! Data-quality fault injection, applied where records leave the platform
//! (sinks): missing values, duplicates, late and out-of-order events,
//! invalid and corrupted records, and schema evolution.

use rand::prelude::*;
use serde_json::Value;

use super::datagen::SimRng;
use super::{Record, TS};
use crate::model::FaultSettings;

pub enum Item {
    Rec(Record),
    /// A record that no longer parses (only JSON-ish sinks can carry it).
    Corrupt(String),
}

pub struct FaultInjector {
    cfg: FaultSettings,
    count: u64,
    held: Vec<(u64, Record)>,
    evolved: Option<Evolution>,
    pub stats: FaultStats,
    /// Answer-key entries produced since the last drain (one per injected fault).
    pub entries: Vec<Value>,
}

/// The record's identity for the answer key: its event_id, else its first `*_id` field.
pub fn record_id(r: &Record) -> Value {
    if let Some(v) = r.get("event_id") {
        return v.clone();
    }
    r.iter().find(|(k, _)| k.ends_with("_id") && !k.starts_with('_')).map(|(_, v)| v.clone()).unwrap_or(Value::Null)
}

fn key_fields(r: &Record) -> serde_json::Map<String, Value> {
    let mut m = serde_json::Map::new();
    m.insert("event_id".into(), record_id(r));
    if let Some(t) = r.get("event_type") {
        m.insert("event_type".into(), t.clone());
    }
    m
}

fn entry(fault: &str, r: &Record, extra: Value) -> Value {
    let mut m = key_fields(r);
    m.insert("fault".into(), Value::String(fault.into()));
    if let Value::Object(x) = extra {
        m.extend(x);
    }
    Value::Object(m)
}

#[derive(Default, Debug, Clone, serde::Serialize)]
pub struct FaultStats {
    pub missing: u64,
    pub duplicates: u64,
    pub late: u64,
    pub out_of_order: u64,
    pub invalid: u64,
    pub corrupted: u64,
}

#[derive(Debug, Clone)]
pub struct Evolution {
    pub change: String,
    pub field: String,
}

const PROTECTED: &[&str] = &["event_id", "event_type", "correlation_id", "processing_time"];

fn is_key(k: &str) -> bool {
    k.ends_with("_id") || k.starts_with('_') || PROTECTED.contains(&k) || k.ends_with("_time") || k.ends_with("_at")
}

impl FaultInjector {
    pub fn new(cfg: FaultSettings) -> Self {
        Self { cfg, count: 0, held: vec![], evolved: None, stats: FaultStats::default(), entries: vec![] }
    }

    pub fn enabled(&self) -> bool {
        self.cfg.enabled
    }

    /// Returns Some(description) the moment schema evolution kicks in.
    pub fn apply(&mut self, batch: Vec<Record>, rng: &mut SimRng) -> (Vec<Item>, Option<String>) {
        let mut out = Vec::with_capacity(batch.len() + 4);
        let mut evolution_note = None;
        if !self.cfg.enabled {
            return (batch.into_iter().map(Item::Rec).collect(), None);
        }
        let c = self.cfg.clone();
        for mut r in batch {
            self.count += 1;
            // schema evolution
            if c.schema_evolution.enabled && self.evolved.is_none() && self.count >= c.schema_evolution.after_records {
                let candidates: Vec<String> = r.keys().filter(|k| !is_key(k)).cloned().collect();
                let field = match c.schema_evolution.change.as_str() {
                    "type_change" => r.iter().find(|(k, v)| !is_key(k) && v.is_number()).map(|(k, _)| k.clone()).or_else(|| candidates.first().cloned()),
                    "add_field" => Some("schema_v2_attribute".to_string()),
                    _ => candidates.first().cloned(),
                }
                .unwrap_or_else(|| "schema_v2_attribute".into());
                let ev = Evolution { change: c.schema_evolution.change.clone(), field };
                evolution_note = Some(format!(
                    "schema evolution after {} records: {} `{}`",
                    self.count,
                    ev.change.replace('_', " "),
                    ev.field
                ));
                self.entries.push(serde_json::json!({
                    "fault": "schema_evolution",
                    "change": ev.change,
                    "field": ev.field,
                    "from_record": self.count,
                    "detail": "every record from here on has the changed schema",
                }));
                self.evolved = Some(ev);
            }
            if let Some(ev) = &self.evolved {
                match ev.change.as_str() {
                    "remove_field" => {
                        r.shift_remove(&ev.field);
                    }
                    "rename_field" => {
                        if let Some(v) = r.shift_remove(&ev.field) {
                            r.insert(format!("{}_v2", ev.field), v);
                        }
                    }
                    "type_change" => {
                        if let Some(v) = r.get_mut(&ev.field) {
                            if !v.is_null() {
                                *v = Value::String(v.to_string().trim_matches('"').to_string());
                            }
                        }
                    }
                    _ => {
                        let tier = ["bronze", "silver", "gold", "platinum"][rng.random_range(0..4)];
                        r.insert(ev.field.clone(), Value::String(tier.into()));
                    }
                }
            }
            // missing values
            if c.missing_values > 0.0 && rng.random_bool(c.missing_values.min(1.0)) {
                let keys: Vec<String> = r.keys().filter(|k| !is_key(k)).cloned().collect();
                if !keys.is_empty() {
                    let k = keys[rng.random_range(0..keys.len())].clone();
                    let orig = r.insert(k.clone(), Value::Null).unwrap_or(Value::Null);
                    self.stats.missing += 1;
                    self.entries.push(entry("missing_value", &r, serde_json::json!({"field": k, "original": orig, "injected": null})));
                }
            }
            // invalid (type-preserving) values
            if c.invalid_records > 0.0 && rng.random_bool(c.invalid_records.min(1.0)) {
                // timestamps are left alone: a typed database column would reject the whole batch
                let keys: Vec<String> = r
                    .iter()
                    .filter(|(k, v)| !is_key(k) && !v.as_str().map(|x| x.len() >= 20 && chrono::DateTime::parse_from_rfc3339(x).is_ok()).unwrap_or(false))
                    .map(|(k, _)| k.clone())
                    .collect();
                if !keys.is_empty() {
                    let k = keys[rng.random_range(0..keys.len())].clone();
                    let v = r.get(&k).cloned().unwrap_or(Value::Null);
                    let bad = match v.clone() {
                        Value::Number(n) if n.is_i64() => Value::from(-(n.as_i64().unwrap().abs()) - 1),
                        Value::Number(n) => Value::from(-(n.as_f64().unwrap_or(0.0).abs()) - 1.0),
                        Value::String(s) if s.contains('@') => Value::String(s.replace('@', "#")),
                        Value::String(_) => Value::String(["", "N/A", "UNKNOWN", "null", "-"][rng.random_range(0..5)].into()),
                        Value::Bool(_) => Value::Null,
                        other => other,
                    };
                    r.insert(k.clone(), bad.clone());
                    self.stats.invalid += 1;
                    self.entries.push(entry("invalid_value", &r, serde_json::json!({"field": k, "original": v, "injected": bad})));
                }
            }
            // corrupted payloads
            if c.corrupted > 0.0 && rng.random_bool(c.corrupted.min(1.0)) {
                let s = serde_json::to_string(&super::public_view(&r)).unwrap_or_default();
                let cut = rng.random_range(1..s.len().max(2));
                self.stats.corrupted += 1;
                self.entries.push(entry("corrupted", &r, serde_json::json!({"original": Value::Object(super::public_view(&r)), "detail": "delivered as a truncated, unparseable payload"})));
                out.push(Item::Corrupt(format!("{}\u{fffd}", &s[..s.floor_char_boundary(cut)])));
                continue;
            }
            // late arrival: event time stays in the past, record is delivered much later
            if c.late_events > 0.0 && rng.random_bool(c.late_events.min(1.0)) {
                let back = rng.random_range(0..=c.late_max_delay_secs.max(1)) as i64 * 1000;
                let before = time_fields(&r);
                if let Some(ts) = r.get(TS).and_then(|v| v.as_i64()) {
                    r.insert(TS.into(), Value::from(ts - back));
                    rewrite_time_fields(&mut r, back);
                }
                let hold = rng.random_range(200..5000);
                self.entries.push(entry(
                    "late",
                    &r,
                    serde_json::json!({"original": before, "injected": time_fields(&r), "shifted_back_secs": back / 1000, "delivered_after_records": hold}),
                ));
                self.held.push((self.count + hold, r));
                self.stats.late += 1;
                continue;
            }
            // out-of-order: held back for a few records
            if c.out_of_order > 0.0 && rng.random_bool(c.out_of_order.min(1.0)) {
                let hold = rng.random_range(2..40);
                self.entries.push(entry("out_of_order", &r, serde_json::json!({"delivered_after_records": hold})));
                self.held.push((self.count + hold, r));
                self.stats.out_of_order += 1;
                continue;
            }
            let dup = c.duplicates > 0.0 && rng.random_bool(c.duplicates.min(1.0));
            if dup {
                self.stats.duplicates += 1;
                self.entries.push(entry("duplicate", &r, serde_json::json!({"copies_delivered": 2})));
                out.push(Item::Rec(r.clone()));
            }
            out.push(Item::Rec(r));
        }
        // release held records whose time has come
        if !self.held.is_empty() {
            let now = self.count;
            let mut i = 0;
            while i < self.held.len() {
                if self.held[i].0 <= now {
                    out.push(Item::Rec(self.held.swap_remove(i).1));
                } else {
                    i += 1;
                }
            }
        }
        (out, evolution_note)
    }

    pub fn flush(&mut self) -> Vec<Item> {
        self.held.sort_by_key(|h| h.0);
        self.held.drain(..).map(|(_, r)| Item::Rec(r)).collect()
    }
}

/// The record's event-time field(s), for the answer key.
fn time_fields(r: &Record) -> Value {
    let m: serde_json::Map<String, Value> = r
        .iter()
        .filter(|(k, _)| *k == "event_time" || (k.ends_with("_time") && *k != "processing_time"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    Value::Object(m)
}

/// Shift the formatted event-time field(s) back so they match the shifted `_ts`.
fn rewrite_time_fields(r: &mut Record, back_ms: i64) {
    for (k, v) in r.iter_mut() {
        if k == "event_time" || k.ends_with("_time") && k != "processing_time" {
            if let Value::String(s) = v {
                if let Ok(t) = chrono::DateTime::parse_from_rfc3339(s) {
                    let nt = t - chrono::Duration::milliseconds(back_ms);
                    *s = nt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
                }
            }
        }
    }
}
