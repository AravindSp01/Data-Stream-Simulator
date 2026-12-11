//! Workflow compilation: composite flattening, validation, static schema
//! inference, volume estimates, and spawning a run.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;
use rand::SeedableRng;
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use super::datagen::{CompiledField, CountSpec, FieldSpec};
use super::*;
use crate::model::{Edge, ExecutionMode, Node, NodeData, Project, Workflow};

pub const SOURCE_KINDS: &[&str] = &["entity", "ticker"];
pub const SINK_KINDS: &[&str] = &["kafka_sink", "file_sink", "postgres_sink", "duckdb_sink"];
pub const ALL_KINDS: &[&str] = &[
    "entity", "ticker", "event", "changes", "filter", "router", "transform", "counter", "aggregate", "python", "sql",
    "kafka_sink", "file_sink", "postgres_sink", "duckdb_sink", "composite", "note",
];

// ---------------------------------------------------------------------------
// Composite flattening
// ---------------------------------------------------------------------------

fn rewrite_refs(v: &mut Value, map: &HashMap<String, String>) {
    match v {
        Value::Object(o) => {
            for (k, val) in o.iter_mut() {
                if k == "node" {
                    if let Value::String(s) = val {
                        if let Some(n) = map.get(s) {
                            *s = n.clone();
                        }
                    }
                } else {
                    rewrite_refs(val, map);
                }
            }
        }
        Value::Array(a) => a.iter_mut().for_each(|x| rewrite_refs(x, map)),
        _ => {}
    }
}

/// Replace every composite node by its inner graph (recursively). Inner node ids
/// become `<composite id>/<inner id>`.
pub fn flatten(wf: &Workflow) -> anyhow::Result<Workflow> {
    let mut nodes: Vec<Node> = Vec::new();
    let mut edges: Vec<Edge> = wf.edges.clone();
    let mut any = false;
    for n in &wf.nodes {
        if n.data.kind != "composite" {
            if n.data.kind != "note" {
                nodes.push(n.clone());
            }
            continue;
        }
        any = true;
        let cfg = &n.data.config;
        let inner: Workflow = serde_json::from_value(json!({
            "nodes": cfg.get("nodes").cloned().unwrap_or(json!([])),
            "edges": cfg.get("edges").cloned().unwrap_or(json!([])),
        }))?;
        let inner = flatten(&inner)?;
        let prefix = format!("{}/", n.id);
        let idmap: HashMap<String, String> = inner.nodes.iter().map(|x| (x.id.clone(), format!("{prefix}{}", x.id))).collect();
        for mut x in inner.nodes {
            x.id = format!("{prefix}{}", x.id);
            rewrite_refs(&mut x.data.config, &idmap);
            nodes.push(x);
        }
        for mut e in inner.edges {
            e.id = format!("{prefix}{}", e.id);
            e.source = format!("{prefix}{}", e.source);
            e.target = format!("{prefix}{}", e.target);
            edges.push(e);
        }
        // inputs: [{ "target": inner id }]  outputs: [{ "port": name, "source": inner id, "handle": inner handle }]
        let inputs: Vec<String> = cfg
            .get("inputs")
            .and_then(|v| v.as_array())
            .map(|a| a.iter().filter_map(|i| i.get("target").and_then(|t| t.as_str()).map(|t| format!("{prefix}{t}"))).collect())
            .unwrap_or_default();
        let outputs: Vec<(String, String, String)> = cfg
            .get("outputs")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|o| {
                        Some((
                            o.get("port")?.as_str()?.to_string(),
                            format!("{prefix}{}", o.get("source")?.as_str()?),
                            o.get("handle").and_then(|h| h.as_str()).unwrap_or("out").to_string(),
                        ))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let mut rewired = Vec::new();
        for e in edges.drain(..) {
            if e.target == n.id {
                for (i, t) in inputs.iter().enumerate() {
                    let mut e2 = e.clone();
                    e2.id = format!("{}#{i}", e.id);
                    e2.target = t.clone();
                    e2.target_handle = None;
                    rewired.push(e2);
                }
            } else if e.source == n.id {
                let port = e.handle();
                for (i, (p, src, h)) in outputs.iter().enumerate() {
                    if *p == port || (outputs.len() == 1 && port == "out") {
                        let mut e2 = e.clone();
                        e2.id = format!("{}#{i}", e.id);
                        e2.source = src.clone();
                        e2.source_handle = Some(h.clone());
                        rewired.push(e2);
                    }
                }
            } else {
                rewired.push(e);
            }
        }
        edges = rewired;
    }
    let ids: HashSet<String> = nodes.iter().map(|n| n.id.clone()).collect();
    edges.retain(|e| ids.contains(&e.source) && ids.contains(&e.target));
    let _ = any;
    Ok(Workflow { nodes, edges })
}

// ---------------------------------------------------------------------------
// Validation, schema inference, estimates
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct Issue {
    pub level: String,
    pub node: Option<String>,
    pub message: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct FieldInfo {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: String,
    pub origin: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Analysis {
    pub ok: bool,
    pub issues: Vec<Issue>,
    pub schemas: BTreeMap<String, Vec<FieldInfo>>,
    pub estimate: Estimate,
    pub order: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct Estimate {
    pub per_node: BTreeMap<String, f64>,
    pub total_generated: f64,
    pub total_written: f64,
    pub pool_memory_mb: f64,
    pub per_second: Option<f64>,
    pub warnings: Vec<String>,
}

pub fn ports_of(n: &NodeData) -> Vec<String> {
    match n.kind.as_str() {
        "entity" => vec!["out".into(), "active".into()],
        "filter" | "counter" => vec!["out".into(), "rejected".into()],
        "router" => {
            let mut p: Vec<String> = n
                .config
                .get("routes")
                .and_then(|v| v.as_array())
                .map(|a| a.iter().filter_map(|r| r.get("name").and_then(|x| x.as_str()).map(String::from)).collect())
                .unwrap_or_default();
            p.push("default".into());
            p
        }
        k if SINK_KINDS.contains(&k) => vec![],
        _ => vec!["out".into()],
    }
}

pub fn field_specs(cfg: &Value) -> anyhow::Result<Vec<FieldSpec>> {
    Ok(match cfg.get("fields") {
        Some(v) if !v.is_null() => serde_json::from_value(v.clone())?,
        _ => vec![],
    })
}

pub fn pool_refs(cfg: &Value) -> Vec<String> {
    let mut out = vec![];
    if let Ok(fs) = field_specs(cfg) {
        for f in fs {
            if f.kind == "ref" || f.kind == "reference" {
                if let Some(n) = f.params.get("node").and_then(|v| v.as_str()) {
                    out.push(n.to_string());
                }
            }
        }
    }
    out
}

pub fn entity_count(cfg: &Value, users: u64) -> u64 {
    match cfg.get("count") {
        Some(v) if v.as_f64().is_some() => v.as_f64().unwrap().max(0.0) as u64,
        _ => {
            let mult = cfg.get("users_multiplier").and_then(|v| v.as_f64()).unwrap_or(1.0);
            (users as f64 * mult).round().max(0.0) as u64
        }
    }
}

fn s<'a>(v: &'a Value, k: &str) -> Option<&'a str> {
    v.get(k).and_then(|x| x.as_str())
}

fn fi(name: &str, ty: &str, origin: &str) -> FieldInfo {
    FieldInfo { name: name.into(), ty: ty.into(), origin: origin.into() }
}

fn push_unique(v: &mut Vec<FieldInfo>, f: FieldInfo) {
    if let Some(e) = v.iter_mut().find(|x| x.name == f.name) {
        *e = f;
    } else {
        v.push(f);
    }
}

pub fn analyze(project: &Project) -> Analysis {
    let mut issues = vec![];
    let err = |issues: &mut Vec<Issue>, node: Option<&str>, m: String| issues.push(Issue { level: "error".into(), node: node.map(String::from), message: m });
    let warn = |issues: &mut Vec<Issue>, node: Option<&str>, m: String| issues.push(Issue { level: "warning".into(), node: node.map(String::from), message: m });

    let wf = match flatten(&project.workflow) {
        Ok(w) => w,
        Err(e) => {
            err(&mut issues, None, format!("could not expand composite components: {e}"));
            return Analysis { ok: false, issues, schemas: BTreeMap::new(), estimate: Estimate::default(), order: vec![] };
        }
    };
    let settings = &project.settings;
    let by_id: HashMap<&str, &Node> = wf.nodes.iter().map(|n| (n.id.as_str(), n)).collect();
    let mut incoming: HashMap<&str, Vec<&Edge>> = HashMap::new();
    let mut outgoing: HashMap<&str, Vec<&Edge>> = HashMap::new();
    for e in &wf.edges {
        incoming.entry(e.target.as_str()).or_default().push(e);
        outgoing.entry(e.source.as_str()).or_default().push(e);
    }
    if wf.nodes.is_empty() {
        err(&mut issues, None, "the workflow is empty: add a source component (Entity or Ticker)".into());
    }

    // topological order (Kahn) + cycle detection
    let mut indeg: HashMap<&str, usize> = wf.nodes.iter().map(|n| (n.id.as_str(), 0)).collect();
    for e in &wf.edges {
        *indeg.get_mut(e.target.as_str()).unwrap() += 1;
    }
    // pool references are dependencies too (for ordering only)
    let mut q: VecDeque<&str> = indeg.iter().filter(|(_, d)| **d == 0).map(|(k, _)| *k).collect();
    let mut qv: Vec<&str> = q.drain(..).collect();
    qv.sort();
    q.extend(qv);
    let mut order = vec![];
    while let Some(n) = q.pop_front() {
        order.push(n.to_string());
        for e in outgoing.get(n).map(|v| v.as_slice()).unwrap_or(&[]) {
            let d = indeg.get_mut(e.target.as_str()).unwrap();
            *d -= 1;
            if *d == 0 {
                q.push_back(e.target.as_str());
            }
        }
    }
    if order.len() < wf.nodes.len() {
        let cyc: Vec<String> = wf.nodes.iter().filter(|n| !order.contains(&n.id)).map(|n| n.data.label.clone()).collect();
        err(&mut issues, None, format!("the workflow has a cycle through: {}. Loops are not supported by the streaming engine; break the loop or use a Counter node for repeated state.", cyc.join(", ")));
    }

    let mut topics: HashMap<String, String> = HashMap::new();
    for n in &wf.nodes {
        let k = n.data.kind.as_str();
        let id = Some(n.id.as_str());
        if !ALL_KINDS.contains(&k) {
            err(&mut issues, id, format!("unknown component kind `{k}`"));
            continue;
        }
        let has_in = incoming.get(n.id.as_str()).map(|v| !v.is_empty()).unwrap_or(false);
        let has_out = outgoing.get(n.id.as_str()).map(|v| !v.is_empty()).unwrap_or(false);
        if SOURCE_KINDS.contains(&k) {
            if has_in {
                warn(&mut issues, id, format!("{}: source components ignore incoming connections", n.data.label));
            }
        } else if !has_in {
            err(&mut issues, id, format!("{}: needs an input connection", n.data.label));
        }
        if !SINK_KINDS.contains(&k) && !has_out && !(k == "entity" && pool_referenced(&wf, &n.id)) {
            warn(&mut issues, id, format!("{}: output is not connected to anything", n.data.label));
        }
        let mode = settings.generation_mode;
        if let Ok(specs) = field_specs(&n.data.config) {
            for sp in &specs {
                if let Err(e) = CompiledField::compile(sp, mode) {
                    err(&mut issues, id, format!("{}: {e}", n.data.label));
                }
                if sp.kind == "ref" {
                    match sp.params.get("node").and_then(|v| v.as_str()).and_then(|r| by_id.get(r)) {
                        Some(t) if t.data.kind == "entity" => {}
                        Some(_) => err(&mut issues, id, format!("{}: field `{}` must reference an Entity component", n.data.label, sp.name)),
                        None => err(&mut issues, id, format!("{}: field `{}` references a component that does not exist", n.data.label, sp.name)),
                    }
                }
            }
        } else {
            err(&mut issues, id, format!("{}: `fields` is not a valid list of field definitions", n.data.label));
        }
        let check_expr = |issues: &mut Vec<Issue>, e: Option<&str>| {
            if let Some(e) = e.filter(|e| !e.trim().is_empty()) {
                if let Err(x) = super::expr::Expr::compile(e) {
                    issues.push(Issue { level: "error".into(), node: Some(n.id.clone()), message: format!("{}: {x}", n.data.label) });
                }
            }
        };
        match k {
            "filter" => check_expr(&mut issues, s(&n.data.config, "condition")),
            "counter" => {
                check_expr(&mut issues, s(&n.data.config, "delta"));
                check_expr(&mut issues, s(&n.data.config, "reject_when"));
                if s(&n.data.config, "key_field").unwrap_or("").is_empty() {
                    err(&mut issues, id, format!("{}: set `key_field`", n.data.label));
                }
            }
            "router" => {
                for r in n.data.config.get("routes").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
                    check_expr(&mut issues, r.get("condition").and_then(|v| v.as_str()));
                }
            }
            "transform" => {
                for r in n.data.config.get("set").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
                    check_expr(&mut issues, r.get("expr").and_then(|v| v.as_str()));
                }
            }
            "kafka_sink" => {
                if !settings.kafka.enabled {
                    warn(&mut issues, id, format!("{}: Kafka is disabled in settings; records will be counted but not sent", n.data.label));
                }
                let topic = format!("{}{}", settings.kafka.topic_prefix, s(&n.data.config, "topic").unwrap_or(&n.data.label));
                if let Some(other) = topics.insert(topic.clone(), n.data.label.clone()) {
                    warn(&mut issues, id, format!("topic `{topic}` is also written by {other} (allowed: both publish to the same topic)"));
                }
            }
            "postgres_sink" if !settings.postgres.enabled => {
                warn(&mut issues, id, format!("{}: PostgreSQL is disabled in settings; enable it under Settings → Destinations", n.data.label))
            }
            "duckdb_sink" if !settings.duckdb.enabled => {
                warn(&mut issues, id, format!("{}: DuckDB is disabled in settings; enable it under Settings → Destinations", n.data.label))
            }
            "python" if s(&n.data.config, "code").unwrap_or("").trim().is_empty() => err(&mut issues, id, format!("{}: add Python code defining process(record)", n.data.label)),
            "sql" if s(&n.data.config, "query").unwrap_or("").trim().is_empty() => err(&mut issues, id, format!("{}: add a SQL query over the `input` table", n.data.label)),
            _ => {}
        }
        if let Some(ports) = outgoing.get(n.id.as_str()) {
            let valid = ports_of(&n.data);
            for e in ports {
                if !valid.contains(&e.handle()) {
                    warn(&mut issues, id, format!("{}: connection uses unknown output `{}`", n.data.label, e.handle()));
                }
            }
        }
    }

    // schemas & estimates in topological order
    let mut schemas: BTreeMap<String, Vec<FieldInfo>> = BTreeMap::new();
    let mut port_volume: HashMap<(String, String), f64> = HashMap::new();
    let mut est = Estimate::default();
    let users = settings.users;
    let continuous = settings.execution_mode == ExecutionMode::Continuous;
    let span_secs = {
        let t = super::datagen::TimeSampler::new(&settings.start_time, &settings.end_time, &settings.realism, false);
        ((t.end_ms - t.start_ms) as f64 / 1000.0).max(1.0)
    };
    for id in &order {
        let n = by_id[id.as_str()];
        let cfg = &n.data.config;
        let ins = incoming.get(id.as_str()).cloned().unwrap_or_default();
        let mut in_schema: Vec<FieldInfo> = vec![];
        let mut in_vol = 0.0;
        for e in &ins {
            for f in schemas.get(&e.source).cloned().unwrap_or_default() {
                push_unique(&mut in_schema, f);
            }
            in_vol += port_volume.get(&(e.source.clone(), e.handle())).cloned().unwrap_or(0.0);
        }
        let mut out = vec![];
        let mut vol_out: Vec<(String, f64)> = vec![];
        let gen_fields = |out: &mut Vec<FieldInfo>, origin: &str| {
            if let Ok(specs) = field_specs(cfg) {
                for sp in specs {
                    let ty = CompiledField::compile(&sp, settings.generation_mode).map(|c| c.type_name().to_string()).unwrap_or("any".into());
                    let ty = if sp.kind == "ref" {
                        // look up the referenced field's type
                        let r = sp.params.get("node").and_then(|v| v.as_str()).unwrap_or("");
                        schemas.get(r).and_then(|sc| sc.iter().find(|f| f.name == sp.name).map(|f| f.ty.clone())).unwrap_or(ty)
                    } else {
                        ty
                    };
                    push_unique(out, fi(&sp.name, &ty, origin));
                    if sp.kind == "ref" {
                        let r = sp.params.get("node").and_then(|v| v.as_str()).unwrap_or("");
                        for extra in sp.params.get("fields").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
                            if let Some(en) = extra.as_str() {
                                let ty = schemas.get(r).and_then(|sc| sc.iter().find(|f| f.name == en).map(|f| f.ty.clone())).unwrap_or("any".into());
                                push_unique(out, fi(en, &ty, &format!("ref:{r}")));
                            }
                        }
                    }
                }
            }
        };
        let meta = |out: &mut Vec<FieldInfo>, time_field: &str| {
            push_unique(out, fi(time_field, "timestamp", "meta"));
            push_unique(out, fi("event_type", "string", "meta"));
            push_unique(out, fi("event_id", "string", "meta"));
            push_unique(out, fi("correlation_id", "string", "meta"));
        };
        match n.data.kind.as_str() {
            "entity" => {
                let ename = s(cfg, "entity").map(super::nodes::snake).unwrap_or_else(|| super::nodes::snake(&n.data.label));
                let idf = s(cfg, "id_field").map(String::from).unwrap_or(format!("{ename}_id"));
                let idt = if s(cfg, "id_format") == Some("sequence") && s(cfg, "id_prefix").unwrap_or("").is_empty() { "int" } else { "string" };
                out.push(fi(&idf, idt, "generated"));
                gen_fields(&mut out, "generated");
                meta(&mut out, s(cfg, "time_field").unwrap_or("created_at"));
                let c = entity_count(cfg, users) as f64;
                let nf = out.len() as f64;
                vol_out.push(("out".into(), c));
                if continuous {
                    let rate = cfg.get("rate").and_then(|v| v.as_f64()).unwrap_or(settings.continuous_rate);
                    vol_out.push(("active".into(), rate));
                } else {
                    vol_out.push(("active".into(), c));
                }
                if pool_referenced(&wf, id) || continuous {
                    est.pool_memory_mb += c * nf * 70.0 / 1_048_576.0;
                }
                est.total_generated += if continuous { 0.0 } else { c };
            }
            "ticker" => {
                if let Some(idf) = s(cfg, "id_field").filter(|x| !x.is_empty()) {
                    out.push(fi(idf, "string", "generated"));
                }
                gen_fields(&mut out, "generated");
                meta(&mut out, s(cfg, "time_field").unwrap_or("event_time"));
                let interval = cfg.get("interval_secs").and_then(|v| v.as_f64()).unwrap_or(3600.0).max(0.001);
                let per: CountSpec = cfg.get("per_tick").and_then(|v| serde_json::from_value(v.clone()).ok()).unwrap_or_default();
                let v = if continuous { per.mean() / interval } else { span_secs / interval * per.mean() };
                vol_out.push(("out".into(), v));
                est.total_generated += if continuous { 0.0 } else { v };
            }
            "event" => {
                let inherit = cfg.get("inherit").cloned().unwrap_or(json!("auto"));
                for f in &in_schema {
                    let keep = match &inherit {
                        Value::Array(a) => a.iter().any(|x| x.as_str() == Some(&f.name)) || f.name == "correlation_id",
                        Value::String(m) if m == "all" => !["event_id", "event_type"].contains(&f.name.as_str()),
                        _ => (f.name.ends_with("_id") && f.name != "event_id") || f.name == "correlation_id",
                    };
                    if keep {
                        push_unique(&mut out, fi(&f.name, &f.ty, "inherited"));
                    }
                }
                if let Some(idf) = s(cfg, "id_field").filter(|x| !x.is_empty()) {
                    push_unique(&mut out, fi(idf, "string", "generated"));
                }
                push_unique(&mut out, fi("parent_event_id", "string", "meta"));
                gen_fields(&mut out, "generated");
                meta(&mut out, s(cfg, "time_field").unwrap_or("event_time"));
                let c: CountSpec = cfg.get("count").and_then(|v| serde_json::from_value(v.clone()).ok()).unwrap_or_default();
                let v = in_vol * c.mean();
                vol_out.push(("out".into(), v));
                est.total_generated += if continuous { 0.0 } else { v };
            }
            "changes" => {
                out = in_schema.clone();
                gen_fields(&mut out, "changed");
                push_unique(&mut out, fi("updated_at", "timestamp", "meta"));
                push_unique(&mut out, fi("op", "string", "meta"));
                push_unique(&mut out, fi("changed_fields", "array", "meta"));
                push_unique(&mut out, fi("parent_event_id", "string", "meta"));
                let c: CountSpec = cfg
                    .get("count")
                    .and_then(|v| serde_json::from_value(v.clone()).ok())
                    .unwrap_or(CountSpec { kind: "poisson".into(), mean: 2.0, ..Default::default() });
                let dp = cfg.get("delete_probability").and_then(|v| v.as_f64()).unwrap_or(0.05);
                let v = in_vol * (c.mean() + dp);
                vol_out.push(("out".into(), in_vol + v));
                est.total_generated += if continuous { 0.0 } else { v };
            }
            "filter" => {
                out = in_schema.clone();
                let p = cfg.get("probability").and_then(|v| v.as_f64()).unwrap_or(1.0);
                let c = if s(cfg, "condition").unwrap_or("").trim().is_empty() { 1.0 } else { 0.5 };
                vol_out.push(("out".into(), in_vol * p * c));
                vol_out.push(("rejected".into(), in_vol * (1.0 - p * c)));
            }
            "router" => {
                out = in_schema.clone();
                let ports = ports_of(&n.data);
                let routes = cfg.get("routes").and_then(|v| v.as_array()).cloned().unwrap_or_default();
                let total_w: f64 = routes.iter().map(|r| r.get("weight").and_then(|w| w.as_f64()).unwrap_or(1.0)).sum::<f64>().max(1e-9);
                let prob = s(cfg, "mode") == Some("probability");
                for (i, p) in ports.iter().enumerate() {
                    let share = if prob {
                        routes.get(i).map(|r| r.get("weight").and_then(|w| w.as_f64()).unwrap_or(1.0) / total_w).unwrap_or(0.0)
                    } else {
                        1.0 / ports.len() as f64
                    };
                    vol_out.push((p.clone(), in_vol * share));
                }
            }
            "transform" => {
                out = in_schema.clone();
                for r in cfg.get("rename").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
                    if let (Some(f), Some(t)) = (r.get("from").and_then(|v| v.as_str()), r.get("to").and_then(|v| v.as_str())) {
                        if let Some(x) = out.iter_mut().find(|x| x.name == f) {
                            x.name = t.into();
                        }
                    }
                }
                for d in cfg.get("drop").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
                    if let Some(d) = d.as_str() {
                        out.retain(|x| x.name != d);
                    }
                }
                for r in cfg.get("set").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
                    if let Some(f) = r.get("field").and_then(|v| v.as_str()) {
                        push_unique(&mut out, fi(f, "any", "computed"));
                    }
                }
                gen_fields(&mut out, "generated");
                vol_out.push(("out".into(), in_vol));
            }
            "counter" => {
                out = in_schema.clone();
                push_unique(&mut out, fi(s(cfg, "state_field").unwrap_or("state_value"), "float", "state"));
                vol_out.push(("out".into(), in_vol * 0.95));
                vol_out.push(("rejected".into(), in_vol * 0.05));
            }
            "aggregate" => {
                for g in cfg.get("group_by").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
                    if let Some(g) = g.as_str() {
                        let ty = in_schema.iter().find(|f| f.name == g).map(|f| f.ty.clone()).unwrap_or("any".into());
                        out.push(fi(g, &ty, "group"));
                    }
                }
                out.push(fi("window_start", "timestamp", "window"));
                out.push(fi("window_end", "timestamp", "window"));
                for a in cfg.get("aggregations").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
                    let op = a.get("op").and_then(|v| v.as_str()).unwrap_or("count");
                    let name = a.get("as").and_then(|v| v.as_str()).map(String::from).unwrap_or_else(|| {
                        format!("{op}_{}", a.get("field").and_then(|v| v.as_str()).unwrap_or("records"))
                    });
                    out.push(fi(&name, if op == "count" || op == "count_distinct" { "int" } else { "float" }, "aggregate"));
                }
                meta(&mut out, "event_time");
                vol_out.push(("out".into(), in_vol / 10.0));
            }
            "python" | "sql" => {
                out = in_schema.clone();
                push_unique(&mut out, fi("…", "dynamic", "custom code may change the schema"));
                vol_out.push(("out".into(), in_vol));
            }
            k if SINK_KINDS.contains(&k) => {
                out = in_schema.clone();
                push_unique(&mut out, fi("processing_time", "timestamp", "meta"));
                est.total_written += in_vol;
            }
            _ => {}
        }
        est.per_node.insert(id.clone(), vol_out.iter().map(|x| x.1).fold(0.0, f64::max).max(if SINK_KINDS.contains(&n.data.kind.as_str()) { in_vol } else { 0.0 }));
        for (p, v) in vol_out {
            port_volume.insert((id.clone(), p), v);
        }
        schemas.insert(id.clone(), out);
    }
    if continuous {
        est.per_second = Some(est.per_node.iter().filter(|(k, _)| by_id.get(k.as_str()).map(|n| n.data.kind != "entity" || true).unwrap_or(false)).map(|(k, v)| if by_id[k.as_str()].data.kind == "entity" { 0.0 } else { *v }).sum());
        let base: f64 = wf
            .nodes
            .iter()
            .filter(|n| n.data.kind == "entity")
            .map(|n| entity_count(&n.data.config, users) as f64)
            .sum();
        est.total_generated = base;
    }
    let r = &settings.resources;
    if est.total_generated > r.warn_records as f64 {
        est.warnings.push(format!(
            "About {:.1} million records will be generated. This can take a while and use a lot of CPU and disk; you can still run it.",
            est.total_generated / 1e6
        ));
    }
    if est.pool_memory_mb > r.warn_memory_mb as f64 {
        est.warnings.push(format!(
            "Entity pools need roughly {:.0} MB of memory (entities that other components reference are kept in memory).",
            est.pool_memory_mb
        ));
    }
    let ok = !issues.iter().any(|i| i.level == "error");
    Analysis { ok, issues, schemas, estimate: est, order }
}

fn pool_referenced(wf: &Workflow, id: &str) -> bool {
    wf.nodes.iter().any(|n| pool_refs(&n.data.config).iter().any(|r| r == id))
}

// ---------------------------------------------------------------------------
// Start a run
// ---------------------------------------------------------------------------

pub fn start_run(
    project: &Project,
    data_dir: &Path,
    infra: crate::infra::InfraConfig,
    manager: &Arc<RunManager>,
) -> anyhow::Result<Arc<RunState>> {
    let analysis = analyze(project);
    if !analysis.ok {
        let msgs: Vec<String> = analysis.issues.iter().filter(|i| i.level == "error").map(|i| i.message.clone()).collect();
        anyhow::bail!("workflow is not valid: {}", msgs.join("; "));
    }
    let wf = flatten(&project.workflow)?;
    let mut snapshot = project.clone();
    let seed = project.settings.seed.unwrap_or_else(rand::random);
    snapshot.settings.seed = Some(seed);
    let id = new_run_id();
    let run_dir = data_dir.join("runs").join(&id);
    std::fs::create_dir_all(run_dir.join("outputs"))?;
    std::fs::write(run_dir.join("snapshot.json"), serde_json::to_vec_pretty(&snapshot)?)?;

    let mut node_metrics = HashMap::new();
    for n in &wf.nodes {
        node_metrics.insert(
            n.id.clone(),
            Arc::new(NodeMetrics {
                id: n.id.clone(),
                label: n.data.label.clone(),
                kind: n.data.kind.clone(),
                records_in: 0.into(),
                records_out: 0.into(),
                errors: 0.into(),
                status: ST_IDLE.into(),
                samples: Mutex::new(Default::default()),
            }),
        );
    }
    let mut edge_metrics = HashMap::new();
    for e in &wf.edges {
        edge_metrics.insert(e.id.clone(), Arc::new(EdgeMetrics { id: e.id.clone(), count: 0.into(), samples: Mutex::new(Default::default()) }));
    }
    let (pause_tx, _) = watch::channel(false);
    let run = Arc::new(RunState {
        id: id.clone(),
        project_id: project.id.clone(),
        project_name: project.name.clone(),
        seed,
        started_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        started: Instant::now(),
        ended_at: Mutex::new(None),
        status: Mutex::new(RunStatus::Starting),
        nodes: node_metrics,
        edges: edge_metrics,
        logs: Mutex::new(Default::default()),
        generated: 0.into(),
        written: 0.into(),
        failed: 0.into(),
        pause_tx,
        cancel: CancellationToken::new(),
        user_stopped: false.into(),
        run_dir: run_dir.clone(),
        schemas: Mutex::new(BTreeMap::new()),
        snapshot,
        infra,
        data_dir: data_dir.to_path_buf(),
        outputs: Mutex::new(BTreeMap::new()),
        answer_key: Mutex::new(None),
        answer_count: 0.into(),
        kafka_up: watch::channel(true).0,
    });
    for i in analysis.issues.iter().filter(|i| i.level == "warning") {
        run.log("warn", i.node.as_deref(), i.message.clone());
    }
    let s = &run.snapshot.settings;
    run.log(
        "info",
        None,
        format!(
            "run started: {} mode, {:?} generation, seed {seed}, {} nodes, {} connections",
            if s.execution_mode == ExecutionMode::Continuous { "continuous" } else { "batch" },
            s.generation_mode,
            wf.nodes.len(),
            wf.edges.len()
        ),
    );

    // channels
    let cap = s.resources.channel_capacity.max(1);
    let mut rx_map: HashMap<String, mpsc::Receiver<Batch>> = HashMap::new();
    let mut tx_map: HashMap<String, mpsc::Sender<Batch>> = HashMap::new();
    for n in &wf.nodes {
        if wf.edges.iter().any(|e| e.target == n.id) {
            let (tx, rx) = mpsc::channel(cap);
            rx_map.insert(n.id.clone(), rx);
            tx_map.insert(n.id.clone(), tx);
        }
    }
    let limiter = Arc::new(Limiter::new(s.limits.max_events_per_sec, s.limits.max_records));
    let pools: Arc<datagen::Pools> = Arc::new(Default::default());
    let (pool_tx, pool_rx) = watch::channel(Vec::<String>::new());
    let pool_tx = Arc::new(pool_tx);
    let time = Arc::new(datagen::TimeSampler::new(&s.start_time, &s.end_time, &s.realism, false));
    let referenced: HashSet<String> = wf.nodes.iter().flat_map(|n| pool_refs(&n.data.config)).collect();

    let mut handles = vec![];
    for (idx, n) in wf.nodes.iter().enumerate() {
        let mut ports: HashMap<String, Vec<OutEdge>> = HashMap::new();
        for e in wf.edges.iter().filter(|e| e.source == n.id) {
            ports.entry(e.handle()).or_default().push(OutEdge { metrics: run.edges[&e.id].clone(), tx: tx_map[&e.target].clone() });
        }
        let node_seed = seed ^ (idx as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ hash(&n.id);
        let ctx = NodeCtx {
            run: run.clone(),
            id: n.id.clone(),
            label: if n.data.label.is_empty() { n.id.clone() } else { n.data.label.clone() },
            kind: n.data.kind.clone(),
            config: n.data.config.clone(),
            rng: datagen::SimRng::seed_from_u64(node_seed),
            limiter: limiter.clone(),
            pools: pools.clone(),
            pool_ready: pool_rx.clone(),
            pool_tx: pool_tx.clone(),
            needs_pool: referenced.contains(&n.id) || s.execution_mode == ExecutionMode::Continuous,
            time: time.clone(),
            outputs: Outputs { ports, metrics: run.nodes[&n.id].clone() },
            input: rx_map.remove(&n.id),
        };
        let metrics = run.nodes[&n.id].clone();
        let run2 = run.clone();
        handles.push(tokio::spawn(async move {
            metrics.status.store(ST_RUNNING, Ordering::Relaxed);
            let id = ctx.id.clone();
            let res = super::nodes::run_node(ctx).await;
            match res {
                Ok(()) => metrics.status.store(ST_DONE, Ordering::Relaxed),
                Err(e) => {
                    metrics.status.store(ST_FAILED, Ordering::Relaxed);
                    metrics.errors.fetch_add(1, Ordering::Relaxed);
                    run2.log("error", Some(&id), format!("{e:#}"));
                }
            }
        }));
    }
    drop(tx_map);
    *run.status.lock() = RunStatus::Running;
    manager.insert(run.clone());

    // duration limit
    if let Some(d) = s.limits.max_duration_secs.filter(|d| *d > 0) {
        let r = run.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_secs(d)) => {
                    if r.is_active() {
                        r.log("info", None, format!("duration limit of {d}s reached; winding down"));
                        r.cancel.cancel();
                    }
                }
                _ = r.cancel.cancelled() => {}
            }
        });
    }

    // completion watcher
    let r = run.clone();
    tokio::spawn(async move {
        for h in handles {
            let _ = h.await;
        }
        let failed_nodes = r.nodes.values().filter(|m| m.status.load(Ordering::Relaxed) == ST_FAILED).count();
        let status = if r.user_stopped.load(Ordering::Relaxed) {
            RunStatus::Stopped
        } else if failed_nodes > 0 && r.written.load(Ordering::Relaxed) == 0 {
            RunStatus::Failed
        } else {
            RunStatus::Completed
        };
        *r.ended_at.lock() = Some(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        *r.status.lock() = status;
        r.log(
            "info",
            None,
            format!(
                "run {:?}: {} records generated, {} written, {} failed{}",
                status,
                r.generated.load(Ordering::Relaxed),
                r.written.load(Ordering::Relaxed),
                r.failed.load(Ordering::Relaxed),
                if failed_nodes > 0 { format!(", {failed_nodes} component(s) reported errors") } else { String::new() }
            )
            .to_lowercase(),
        );
        r.close_answer_key();
        persist_run(&r);
    });

    // scheduled incidents
    for inc in run.snapshot.settings.incidents.clone().into_iter().filter(|i| i.enabled) {
        super::incidents::schedule(run.clone(), inc);
    }
    Ok(run)
}

pub fn persist_run(r: &RunState) {
    let sum = r.summary();
    let _ = std::fs::write(r.run_dir.join("summary.json"), serde_json::to_vec_pretty(&sum).unwrap_or_default());
    let logs: Vec<LogLine> = r.logs.lock().iter().cloned().collect();
    let _ = std::fs::write(r.run_dir.join("logs.json"), serde_json::to_vec_pretty(&logs).unwrap_or_default());
    let schemas = r.schemas.lock().clone();
    let _ = std::fs::write(r.run_dir.join("schemas.json"), serde_json::to_vec_pretty(&schemas).unwrap_or_default());
    // keep node samples for the data explorer / tracing after the run
    let samples: BTreeMap<String, Vec<Record>> =
        r.nodes.iter().map(|(k, m)| (k.clone(), m.samples.lock().iter().map(public_view).collect())).collect();
    let _ = std::fs::write(r.run_dir.join("samples.json"), serde_json::to_vec(&samples).unwrap_or_default());
}

fn hash(s: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    s.hash(&mut h);
    h.finish()
}
