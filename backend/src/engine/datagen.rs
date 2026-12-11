//! Field generators, count/delay distributions and the event-time sampler.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Datelike, FixedOffset, TimeZone, Timelike, Utc};
use rand::distr::weighted::WeightedIndex;
use rand::prelude::*;
use rand_chacha::ChaCha8Rng;
use rand_distr::{Distribution, Exp, LogNormal, Normal, Poisson};
use serde::Deserialize;
use serde_json::{Map, Value};

use super::expr::Expr;
use super::words::*;
use super::Record;
use crate::model::{GenerationMode, Realism};

pub type SimRng = ChaCha8Rng;

// ---------------------------------------------------------------------------
// Field specs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
pub struct FieldSpec {
    pub name: String,
    pub kind: String,
    /// Field-level override of the generation mode (realistic|random).
    #[serde(default)]
    pub mode: Option<GenerationMode>,
    #[serde(default)]
    pub null_rate: f64,
    #[serde(flatten)]
    pub params: Map<String, Value>,
}

#[derive(Debug, Clone)]
pub enum Dist {
    Uniform,
    Normal { mean: f64, std: f64 },
    LogNormal { mu: f64, sigma: f64 },
    Exponential { mean: f64 },
}

#[derive(Debug, Clone)]
pub enum FieldGen {
    Uuid,
    Sequence { prefix: String, start: u64, pad: usize },
    Int { min: i64, max: i64, dist: Dist },
    Float { min: f64, max: f64, decimals: u32, dist: Dist },
    Bool { p: f64 },
    Choice { values: Vec<Value>, weights: Option<WeightedIndex<f64>> },
    Fake(String),
    Timestamp,
    Date,
    Const(Value),
    Expr(Expr),
    Ref { node: String, fields: Vec<String> },
    Pattern(String),
    Lorem { words: usize },
}

#[derive(Debug, Clone)]
pub struct CompiledField {
    pub name: String,
    pub g: FieldGen,
    pub realistic: bool,
    pub null_rate: f64,
}

fn num(m: &Map<String, Value>, k: &str) -> Option<f64> {
    m.get(k).and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
}
fn st(m: &Map<String, Value>, k: &str) -> Option<String> {
    m.get(k).and_then(|v| v.as_str()).map(|s| s.to_string())
}

fn parse_dist(m: &Map<String, Value>, min: f64, max: f64) -> Dist {
    match st(m, "dist").as_deref() {
        Some("normal") => Dist::Normal {
            mean: num(m, "mean").unwrap_or((min + max) / 2.0),
            std: num(m, "std").unwrap_or((max - min) / 6.0).max(1e-9),
        },
        Some("lognormal") => {
            let median = num(m, "median").or(num(m, "mean")).unwrap_or(((min.max(1.0)) * max.max(1.0)).sqrt());
            Dist::LogNormal { mu: median.max(1e-9).ln(), sigma: num(m, "sigma").unwrap_or(0.8) }
        }
        Some("exponential") => Dist::Exponential { mean: num(m, "mean").unwrap_or((max - min) / 4.0).max(1e-9) },
        _ => Dist::Uniform,
    }
}

pub const FAKE_KINDS: &[&str] = &[
    "first_name", "last_name", "full_name", "email", "username", "phone", "city", "country", "country_code",
    "latitude", "longitude", "address", "zip", "ip", "ipv6", "user_agent", "device_type", "os", "os_version",
    "browser", "screen_resolution", "app_version", "company", "job_title", "product_name", "color", "currency",
    "iban", "account_number", "card_brand", "card_last4", "word", "sentence", "url", "gender", "age",
];

impl CompiledField {
    pub fn compile(spec: &FieldSpec, node_mode: GenerationMode) -> anyhow::Result<Self> {
        let p = &spec.params;
        let g = match spec.kind.as_str() {
            "uuid" => FieldGen::Uuid,
            "sequence" | "seq" => FieldGen::Sequence {
                prefix: st(p, "prefix").unwrap_or_default(),
                start: num(p, "start").unwrap_or(1.0) as u64,
                pad: num(p, "pad").unwrap_or(0.0) as usize,
            },
            "int" | "integer" => {
                let min = num(p, "min").unwrap_or(0.0);
                let max = num(p, "max").unwrap_or(100.0).max(min);
                FieldGen::Int { min: min as i64, max: max as i64, dist: parse_dist(p, min, max) }
            }
            "float" | "decimal" | "amount" => {
                let min = num(p, "min").unwrap_or(0.0);
                let max = num(p, "max").unwrap_or(100.0).max(min);
                FieldGen::Float {
                    min,
                    max,
                    decimals: num(p, "decimals").unwrap_or(2.0) as u32,
                    dist: parse_dist(p, min, max),
                }
            }
            "bool" | "boolean" => FieldGen::Bool { p: num(p, "p").unwrap_or(0.5) },
            "choice" | "enum" => {
                let values: Vec<Value> = p.get("values").and_then(|v| v.as_array()).cloned().unwrap_or_default();
                if values.is_empty() {
                    anyhow::bail!("field `{}`: choice needs `values`", spec.name);
                }
                let weights = p
                    .get("weights")
                    .and_then(|v| v.as_array())
                    .map(|w| w.iter().map(|x| x.as_f64().unwrap_or(1.0)).collect::<Vec<_>>())
                    .filter(|w| w.len() == values.len())
                    .and_then(|w| WeightedIndex::new(w).ok());
                FieldGen::Choice { values, weights }
            }
            "timestamp" | "event_time" => FieldGen::Timestamp,
            "date" => FieldGen::Date,
            "const" | "constant" => FieldGen::Const(p.get("value").cloned().unwrap_or(Value::Null)),
            "expr" | "expression" => FieldGen::Expr(Expr::compile(&st(p, "expr").unwrap_or_default())?),
            "ref" | "reference" => FieldGen::Ref {
                node: st(p, "node").unwrap_or_default(),
                fields: p
                    .get("fields")
                    .and_then(|v| v.as_array())
                    .map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect())
                    .unwrap_or_default(),
            },
            "pattern" | "template" => FieldGen::Pattern(st(p, "pattern").unwrap_or_else(|| "###".into())),
            "lorem" | "text" => FieldGen::Lorem { words: num(p, "words").unwrap_or(8.0) as usize },
            k if FAKE_KINDS.contains(&k) => FieldGen::Fake(k.to_string()),
            other => anyhow::bail!("field `{}`: unknown kind `{other}`", spec.name),
        };
        let mode = spec.mode.unwrap_or(node_mode);
        Ok(Self {
            name: spec.name.clone(),
            g,
            // hybrid = realistic timing & counts, random field values
            realistic: mode == GenerationMode::Realistic,
            null_rate: spec.null_rate,
        })
    }

    /// Value type, used for schema inference before running.
    pub fn type_name(&self) -> &'static str {
        match &self.g {
            FieldGen::Sequence { prefix, pad, .. } => if prefix.is_empty() && *pad == 0 { "int" } else { "string" },
            FieldGen::Int { .. } => "int",
            FieldGen::Float { .. } => "float",
            FieldGen::Bool { .. } => "bool",
            FieldGen::Timestamp => "timestamp",
            FieldGen::Date => "date",
            FieldGen::Fake(k) if k == "latitude" || k == "longitude" => "float",
            FieldGen::Fake(k) if k == "age" => "int",
            FieldGen::Choice { values, .. } => match values.first() {
                Some(Value::Number(n)) if n.is_i64() => "int",
                Some(Value::Number(_)) => "float",
                Some(Value::Bool(_)) => "bool",
                _ => "string",
            },
            FieldGen::Const(v) => match v {
                Value::Number(n) if n.is_i64() => "int",
                Value::Number(_) => "float",
                Value::Bool(_) => "bool",
                _ => "string",
            },
            FieldGen::Expr(_) | FieldGen::Ref { .. } => "any",
            _ => "string",
        }
    }
}

/// Per-record context so related fake fields stay consistent (city ↔ country, device ↔ os).
#[derive(Default)]
pub struct RecCtx {
    loc: Option<usize>,
    device: Option<(usize, usize)>,
    first: Option<&'static str>,
    last: Option<&'static str>,
}

pub struct GenState {
    pub seq: HashMap<String, u64>,
    pub loc_idx: WeightedIndex<f64>,
    pub dev_idx: WeightedIndex<f64>,
    pub os_idx: Vec<WeightedIndex<f64>>,
    pub browser_idx: WeightedIndex<f64>,
    pub currency_idx: WeightedIndex<f64>,
    pub card_idx: WeightedIndex<f64>,
    pub tz: FixedOffset,
}

impl GenState {
    pub fn new(tz: FixedOffset) -> Self {
        Self {
            seq: HashMap::new(),
            loc_idx: WeightedIndex::new(LOCATIONS.iter().map(|l| l.5)).unwrap(),
            dev_idx: WeightedIndex::new(DEVICES.iter().map(|d| d.1)).unwrap(),
            os_idx: DEVICES.iter().map(|d| WeightedIndex::new(d.2.iter().map(|o| o.1)).unwrap()).collect(),
            browser_idx: WeightedIndex::new(BROWSERS.iter().map(|b| b.1)).unwrap(),
            currency_idx: WeightedIndex::new(CURRENCIES.iter().map(|b| b.1)).unwrap(),
            card_idx: WeightedIndex::new(CARD_BRANDS.iter().map(|b| b.1)).unwrap(),
            tz,
        }
    }
}

/// Materialised entity populations, shared by `ref` fields and continuous re-sampling.
pub type Pool = Arc<parking_lot::RwLock<Vec<Record>>>;
pub type Pools = parking_lot::RwLock<HashMap<String, Pool>>;

fn round(v: f64, d: u32) -> f64 {
    let f = 10f64.powi(d as i32);
    (v * f).round() / f
}

fn sample_dist(dist: &Dist, min: f64, max: f64, realistic: bool, rng: &mut SimRng) -> f64 {
    if !realistic || max <= min {
        return if max <= min { min } else { rng.random_range(min..=max) };
    }
    let v = match dist {
        Dist::Uniform => rng.random_range(min..=max),
        Dist::Normal { mean, std } => Normal::new(*mean, *std).map(|d| d.sample(rng)).unwrap_or(*mean),
        Dist::LogNormal { mu, sigma } => LogNormal::new(*mu, *sigma).map(|d| d.sample(rng)).unwrap_or(min),
        Dist::Exponential { mean } => min + Exp::new(1.0 / mean).map(|d| d.sample(rng)).unwrap_or(0.0),
    };
    v.clamp(min, max)
}

pub fn format_ts(ms: i64, tz: &FixedOffset) -> String {
    let dt = Utc.timestamp_millis_opt(ms).single().unwrap_or_else(Utc::now);
    dt.with_timezone(tz).to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn pick<'a, T>(rng: &mut SimRng, items: &'a [T]) -> &'a T {
    &items[rng.random_range(0..items.len())]
}

impl CompiledField {
    pub fn generate(
        &self,
        rec: &Record,
        ts_ms: i64,
        ctx: &mut RecCtx,
        st: &mut GenState,
        pools: &Pools,
        rng: &mut SimRng,
        out_extra: &mut Vec<(String, Value)>,
    ) -> Value {
        if self.null_rate > 0.0 && rng.random_bool(self.null_rate.min(1.0)) {
            return Value::Null;
        }
        let r = self.realistic;
        match &self.g {
            FieldGen::Uuid => Value::String(uuid::Uuid::new_v4().to_string()),
            FieldGen::Sequence { prefix, start, pad } => {
                let c = st.seq.entry(self.name.clone()).or_insert(*start);
                let v = *c;
                *c += 1;
                if prefix.is_empty() && *pad == 0 {
                    Value::from(v)
                } else {
                    Value::String(format!("{prefix}{v:0width$}", width = *pad))
                }
            }
            FieldGen::Int { min, max, dist } => {
                Value::from(sample_dist(dist, *min as f64, *max as f64, r, rng).round() as i64)
            }
            FieldGen::Float { min, max, decimals, dist } => {
                let v = round(sample_dist(dist, *min, *max, r, rng), *decimals);
                serde_json::Number::from_f64(v).map(Value::Number).unwrap_or(Value::Null)
            }
            FieldGen::Bool { p } => Value::Bool(rng.random_bool(if r { p.clamp(0.0, 1.0) } else { 0.5 })),
            FieldGen::Choice { values, weights } => match (r, weights) {
                (true, Some(w)) => values[w.sample(rng)].clone(),
                _ => pick(rng, values).clone(),
            },
            FieldGen::Timestamp => Value::String(format_ts(ts_ms, &st.tz)),
            FieldGen::Date => Value::String(format_ts(ts_ms, &st.tz)[..10].to_string()),
            FieldGen::Const(v) => v.clone(),
            FieldGen::Expr(e) => e.eval(rec, &[]).unwrap_or(Value::Null),
            FieldGen::Ref { node, fields } => {
                let pool = pools.read().get(node).cloned();
                let guard = pool.as_ref().map(|p| p.read());
                match guard.as_deref() {
                    Some(p) if !p.is_empty() => {
                        // realistic: Zipf-like popularity (a few items are much more popular)
                        let idx = if r {
                            let u: f64 = rng.random();
                            ((u.powf(2.2)) * p.len() as f64) as usize
                        } else {
                            rng.random_range(0..p.len())
                        }
                        .min(p.len() - 1);
                        let item = &p[idx];
                        for f in fields {
                            if let Some(v) = item.get(f) {
                                out_extra.push((f.clone(), v.clone()));
                            }
                        }
                        // the field itself takes the referenced field of the same name, or the first `_id`
                        item.get(&self.name)
                            .cloned()
                            .or_else(|| item.iter().find(|(k, _)| k.ends_with("_id") && *k != "event_id").map(|(_, v)| v.clone()))
                            .unwrap_or(Value::Null)
                    }
                    _ => Value::Null,
                }
            }
            FieldGen::Pattern(p) => Value::String(
                p.chars()
                    .map(|c| match c {
                        '#' => char::from(b'0' + rng.random_range(0..10u8)),
                        '?' => char::from(b'A' + rng.random_range(0..26u8)),
                        '*' => {
                            let n = rng.random_range(0..36u8);
                            if n < 10 { char::from(b'0' + n) } else { char::from(b'a' + n - 10) }
                        }
                        c => c,
                    })
                    .collect(),
            ),
            FieldGen::Lorem { words } => {
                Value::String((0..*words).map(|_| *pick(rng, LOREM)).collect::<Vec<_>>().join(" "))
            }
            FieldGen::Fake(k) => fake(k, ctx, st, rng, r),
        }
    }
}

fn fake(kind: &str, ctx: &mut RecCtx, st: &mut GenState, rng: &mut SimRng, realistic: bool) -> Value {
    let loc = |ctx: &mut RecCtx, st: &GenState, rng: &mut SimRng| -> usize {
        *ctx.loc.get_or_insert_with(|| if realistic { st.loc_idx.sample(rng) } else { rng.random_range(0..LOCATIONS.len()) })
    };
    let device = |ctx: &mut RecCtx, st: &GenState, rng: &mut SimRng| -> (usize, usize) {
        *ctx.device.get_or_insert_with(|| {
            let d = if realistic { st.dev_idx.sample(rng) } else { rng.random_range(0..DEVICES.len()) };
            let o = if realistic { st.os_idx[d].sample(rng) } else { rng.random_range(0..DEVICES[d].2.len()) };
            (d, o)
        })
    };
    let s = |x: &str| Value::String(x.to_string());
    match kind {
        "first_name" => s(*ctx.first.get_or_insert_with(|| pick(rng, FIRST_NAMES))),
        "last_name" => s(*ctx.last.get_or_insert_with(|| pick(rng, LAST_NAMES))),
        "full_name" => {
            let f = *ctx.first.get_or_insert_with(|| pick(rng, FIRST_NAMES));
            let l = *ctx.last.get_or_insert_with(|| pick(rng, LAST_NAMES));
            Value::String(format!("{f} {l}"))
        }
        "email" | "username" => {
            let f = *ctx.first.get_or_insert_with(|| pick(rng, FIRST_NAMES));
            let l = *ctx.last.get_or_insert_with(|| pick(rng, LAST_NAMES));
            let clean = |x: &str| ascii_fold(x).to_lowercase().chars().filter(|c| c.is_ascii_alphanumeric()).collect::<String>();
            let user = format!("{}.{}{}", clean(f), clean(l), rng.random_range(1..999));
            if kind == "username" {
                Value::String(user)
            } else {
                Value::String(format!("{user}@{}", pick(rng, EMAIL_DOMAINS)))
            }
        }
        "phone" => {
            // the dialling code follows the record's country
            let code = dial_code(LOCATIONS[loc(ctx, st, rng)].2);
            Value::String(format!("+{code} {:03} {:03} {:04}", rng.random_range(100..999), rng.random_range(100..999), rng.random_range(0..9999)))
        }
        "city" => s(LOCATIONS[loc(ctx, st, rng)].0),
        "country" => s(LOCATIONS[loc(ctx, st, rng)].1),
        "country_code" => s(LOCATIONS[loc(ctx, st, rng)].2),
        "latitude" => {
            let l = &LOCATIONS[loc(ctx, st, rng)];
            Value::from(round(l.3 + rng.random_range(-0.15..0.15), 5))
        }
        "longitude" => {
            let l = &LOCATIONS[loc(ctx, st, rng)];
            Value::from(round(l.4 + rng.random_range(-0.15..0.15), 5))
        }
        "address" => Value::String(format!("{} {}", rng.random_range(1..2500), pick(rng, STREETS))),
        "zip" => Value::String(format!("{:05}", rng.random_range(1000..99999))),
        "ip" => Value::String(format!("{}.{}.{}.{}", rng.random_range(11..223), rng.random_range(0..255), rng.random_range(0..255), rng.random_range(1..254))),
        "ipv6" => Value::String((0..8).map(|_| format!("{:x}", rng.random_range(0..0xffffu32))).collect::<Vec<_>>().join(":")),
        "device_type" => s(DEVICES[device(ctx, st, rng).0].0),
        "os" => {
            let (d, o) = device(ctx, st, rng);
            s(DEVICES[d].2[o].0)
        }
        "os_version" => {
            let (d, o) = device(ctx, st, rng);
            let os = DEVICES[d].2[o].0;
            let v = OS_VERSIONS.iter().find(|x| x.0 == os).map(|x| *pick(rng, x.1)).unwrap_or("1.0");
            s(v)
        }
        "screen_resolution" => {
            let (d, _) = device(ctx, st, rng);
            s(pick(rng, DEVICES[d].3))
        }
        "browser" => s(BROWSERS[if realistic { st.browser_idx.sample(rng) } else { rng.random_range(0..BROWSERS.len()) }].0),
        "user_agent" => {
            let (d, o) = device(ctx, st, rng);
            let os = DEVICES[d].2[o].0;
            Value::String(match os {
                "iOS" | "iPadOS" => format!("Mozilla/5.0 ({}; CPU OS 18_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.2 Mobile/15E148 Safari/604.1", if os == "iOS" { "iPhone" } else { "iPad" }),
                "Android" => format!("Mozilla/5.0 (Linux; Android {}; SM-S9{}B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Mobile Safari/537.36", rng.random_range(12..16), rng.random_range(10..30)),
                "macOS" => "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36".into(),
                "Linux" => "Mozilla/5.0 (X11; Linux x86_64; rv:133.0) Gecko/20100101 Firefox/133.0".into(),
                _ => "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36 Edg/131.0".into(),
            })
        }
        "app_version" => Value::String(format!("{}.{}.{}", rng.random_range(3..6), rng.random_range(0..20), rng.random_range(0..10))),
        "company" => s(pick(rng, COMPANIES)),
        "job_title" => s(pick(rng, JOB_TITLES)),
        "product_name" => Value::String(format!("{} {} {}", pick(rng, ADJECTIVES), pick(rng, COLORS), pick(rng, NOUNS))),
        "color" => s(pick(rng, COLORS)),
        "currency" => s(CURRENCIES[if realistic { st.currency_idx.sample(rng) } else { rng.random_range(0..CURRENCIES.len()) }].0),
        "card_brand" => s(CARD_BRANDS[if realistic { st.card_idx.sample(rng) } else { rng.random_range(0..CARD_BRANDS.len()) }].0),
        "card_last4" => Value::String(format!("{:04}", rng.random_range(0..10000))),
        "iban" => {
            let cc = LOCATIONS[loc(ctx, st, rng)].2;
            Value::String(format!("{cc}{:02}{:04}{:010}", rng.random_range(10..99), rng.random_range(1000..9999), rng.random_range(0..9_999_999_999u64)))
        }
        "account_number" => Value::String(format!("{:012}", rng.random_range(0..999_999_999_999u64))),
        "word" => s(pick(rng, LOREM)),
        "sentence" => {
            let n = rng.random_range(6..14);
            let mut w: Vec<&str> = (0..n).map(|_| *pick(rng, LOREM)).collect();
            let first = w[0].to_string();
            let cap = first[..1].to_uppercase() + &first[1..];
            w[0] = Box::leak(cap.into_boxed_str());
            Value::String(w.join(" ") + ".")
        }
        "url" => Value::String(format!("https://example.com/{}/{}", pick(rng, LOREM), rng.random_range(1..9999))),
        "gender" => s(*pick(rng, &["female", "male", "non_binary", "undisclosed"][..if realistic { 2 } else { 4 }])),
        "age" => {
            let v = if realistic { Normal::<f64>::new(38.0, 13.0).unwrap().sample(rng).clamp(18.0, 90.0) } else { rng.random_range(18.0..90.0) };
            Value::from(v as i64)
        }
        _ => Value::Null,
    }
}

// ---------------------------------------------------------------------------
// Counts and delays
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct CountSpec {
    /// fixed | poisson | uniform | bernoulli | geometric
    pub kind: String,
    pub value: f64,
    pub min: f64,
    pub max: f64,
    pub p: f64,
    pub mean: f64,
}

impl Default for CountSpec {
    fn default() -> Self {
        Self { kind: "fixed".into(), value: 1.0, min: 0.0, max: 3.0, p: 0.5, mean: 2.0 }
    }
}

impl CountSpec {
    pub fn sample(&self, realistic: bool, rng: &mut SimRng) -> u64 {
        match self.kind.as_str() {
            "bernoulli" | "probability" => rng.random_bool(self.p.clamp(0.0, 1.0)) as u64,
            "uniform" => rng.random_range(self.min as u64..=(self.max.max(self.min)) as u64),
            "poisson" => {
                if realistic {
                    Poisson::new(self.mean.max(1e-6)).map(|d| d.sample(rng) as u64).unwrap_or(0)
                } else {
                    rng.random_range(0..=(self.mean * 2.0).round() as u64)
                }
            }
            "geometric" => {
                // number of successes before a stop with continuation prob p
                let mut n = 0;
                while n < 1000 && rng.random_bool(self.p.clamp(0.0, 0.999)) {
                    n += 1;
                }
                n
            }
            _ => self.value.max(0.0) as u64,
        }
    }

    pub fn mean(&self) -> f64 {
        match self.kind.as_str() {
            "bernoulli" | "probability" => self.p,
            "uniform" => (self.min + self.max.max(self.min)) / 2.0,
            "poisson" => self.mean,
            "geometric" => {
                let p = self.p.clamp(0.0, 0.999);
                p / (1.0 - p)
            }
            _ => self.value,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct DelaySpec {
    /// exponential | uniform | fixed
    pub kind: String,
    pub mean_secs: f64,
}

impl Default for DelaySpec {
    fn default() -> Self {
        Self { kind: "exponential".into(), mean_secs: 30.0 }
    }
}

impl DelaySpec {
    pub fn sample_ms(&self, realistic: bool, rng: &mut SimRng) -> i64 {
        let m = self.mean_secs.max(0.0);
        if m == 0.0 {
            return 0;
        }
        let secs = match (self.kind.as_str(), realistic) {
            ("fixed", _) => m,
            ("exponential", true) => Exp::new(1.0 / m).map(|d| d.sample(rng)).unwrap_or(m),
            _ => rng.random_range(0.0..2.0 * m),
        };
        (secs * 1000.0) as i64
    }
}

// ---------------------------------------------------------------------------
// Event-time sampler (historical window with daily/weekly/seasonal shape)
// ---------------------------------------------------------------------------

pub struct TimeSampler {
    pub start_ms: i64,
    pub end_ms: i64,
    hour_w: [f64; 24],
    weekend: f64,
    months: [f64; 12],
    max_w: f64,
}

const CONSUMER: [f64; 24] = [0.35, 0.22, 0.15, 0.1, 0.1, 0.15, 0.3, 0.5, 0.7, 0.8, 0.85, 0.9, 1.0, 0.95, 0.9, 0.9, 0.95, 1.0, 1.1, 1.25, 1.35, 1.3, 1.0, 0.65];
const BUSINESS: [f64; 24] = [0.05, 0.03, 0.03, 0.03, 0.05, 0.1, 0.3, 0.6, 1.0, 1.2, 1.25, 1.2, 1.0, 1.15, 1.2, 1.15, 1.0, 0.7, 0.4, 0.25, 0.15, 0.1, 0.08, 0.06];

impl TimeSampler {
    pub fn new(start: &str, end: &str, realism: &Realism, business_days: bool) -> Self {
        let parse = |s: &str| DateTime::parse_from_rfc3339(s).map(|d| d.timestamp_millis()).ok();
        let now = Utc::now().timestamp_millis();
        let start_ms = parse(start).unwrap_or(now - 30 * 86_400_000);
        let end_ms = parse(end).unwrap_or(now).max(start_ms + 1000);
        let hour_w = match realism.daily_profile.as_str() {
            "business" => BUSINESS,
            "flat" => [1.0; 24],
            _ => CONSUMER,
        };
        let mut months = [1.0; 12];
        for (k, v) in &realism.monthly_factors {
            if let Ok(m) = k.parse::<usize>() {
                if (1..=12).contains(&m) {
                    months[m - 1] = *v;
                }
            }
        }
        let weekend = if business_days { 0.25 } else { realism.weekend_factor };
        let max_w = hour_w.iter().cloned().fold(0.0, f64::max) * weekend.max(1.0) * months.iter().cloned().fold(0.0, f64::max);
        Self { start_ms, end_ms, hour_w, weekend, months, max_w: max_w.max(1e-9) }
    }

    pub fn weight(&self, ms: i64) -> f64 {
        let dt = Utc.timestamp_millis_opt(ms).single().unwrap_or_else(Utc::now);
        let wk = if dt.weekday().number_from_monday() >= 6 { self.weekend } else { 1.0 };
        self.hour_w[dt.hour() as usize] * wk * self.months[dt.month0() as usize]
    }

    pub fn sample(&self, realistic: bool, rng: &mut SimRng) -> i64 {
        if !realistic {
            return rng.random_range(self.start_ms..self.end_ms);
        }
        for _ in 0..64 {
            let t = rng.random_range(self.start_ms..self.end_ms);
            if rng.random::<f64>() * self.max_w <= self.weight(t) {
                return t;
            }
        }
        rng.random_range(self.start_ms..self.end_ms)
    }
}

pub fn parse_tz(s: &str) -> FixedOffset {
    let s = s.trim();
    if s.eq_ignore_ascii_case("utc") || s.is_empty() || s == "Z" {
        return FixedOffset::east_opt(0).unwrap();
    }
    let sign = if s.starts_with('-') { -1 } else { 1 };
    let body = s.trim_start_matches(['+', '-']);
    let mut parts = body.split(':');
    let h: i32 = parts.next().and_then(|x| x.parse().ok()).unwrap_or(0);
    let m: i32 = parts.next().and_then(|x| x.parse().ok()).unwrap_or(0);
    FixedOffset::east_opt(sign * (h * 3600 + m * 60)).unwrap_or(FixedOffset::east_opt(0).unwrap())
}

/// Replaces accented letters with their plain ASCII form (for emails and usernames).
fn ascii_fold(x: &str) -> String {
    x.chars()
        .map(|c| match c {
            'á' | 'à' | 'â' | 'ä' | 'ã' | 'å' => "a",
            'Á' | 'À' | 'Â' | 'Ä' | 'Ã' | 'Å' => "A",
            'é' | 'è' | 'ê' | 'ë' => "e",
            'É' | 'È' | 'Ê' | 'Ë' => "E",
            'í' | 'ì' | 'î' | 'ï' => "i",
            'ó' | 'ò' | 'ô' | 'ö' | 'õ' | 'ø' => "o",
            'Ó' | 'Ò' | 'Ô' | 'Ö' | 'Õ' | 'Ø' => "O",
            'ú' | 'ù' | 'û' | 'ü' => "u",
            'Ú' | 'Ù' | 'Û' | 'Ü' => "U",
            'ç' => "c",
            'ñ' => "n",
            'ß' => "ss",
            _ => return c.to_string(),
        }
        .to_string())
        .collect()
}

fn dial_code(country: &str) -> u16 {
    match country {
        "US" | "CA" => 1,
        "EG" => 20,
        "ZA" => 27,
        "NL" => 31,
        "FR" => 33,
        "ES" => 34,
        "IT" => 39,
        "GB" => 44,
        "SE" => 46,
        "PL" => 48,
        "DE" => 49,
        "MX" => 52,
        "AR" => 54,
        "BR" => 55,
        "AU" => 61,
        "ID" => 62,
        "SG" => 65,
        "JP" => 81,
        "KR" => 82,
        "CN" => 86,
        "TR" => 90,
        "IN" => 91,
        "NG" => 234,
        "KE" => 254,
        "AE" => 971,
        _ => 1,
    }
}
