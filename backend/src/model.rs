//! Shared data model: projects, workflows and global settings.
//! The JSON shape matches what the React Flow based editor stores.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Project {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub domain: String,
    #[serde(default)]
    pub version: u32,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
    #[serde(default)]
    pub settings: GlobalSettings,
    #[serde(default)]
    pub workflow: Workflow,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Workflow {
    #[serde(default)]
    pub nodes: Vec<Node>,
    #[serde(default)]
    pub edges: Vec<Edge>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Node {
    pub id: String,
    #[serde(rename = "type", default = "default_node_type")]
    pub node_type: String,
    #[serde(default)]
    pub position: Position,
    pub data: NodeData,
}

fn default_node_type() -> String {
    "sim".into()
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Position {
    pub x: f64,
    pub y: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeData {
    pub kind: String,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub config: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Edge {
    pub id: String,
    pub source: String,
    pub target: String,
    #[serde(rename = "sourceHandle", default, skip_serializing_if = "Option::is_none")]
    pub source_handle: Option<String>,
    #[serde(rename = "targetHandle", default, skip_serializing_if = "Option::is_none")]
    pub target_handle: Option<String>,
}

impl Edge {
    pub fn handle(&self) -> String {
        match &self.source_handle {
            Some(h) if !h.is_empty() => h.clone(),
            _ => "out".into(),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum GenerationMode {
    #[default]
    Realistic,
    Random,
    Hybrid,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    #[default]
    Batch,
    Continuous,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GlobalSettings {
    /// Size of the main user/customer population.
    pub users: u64,
    /// Random seed. None = random every run (the run snapshot stores the one used).
    pub seed: Option<u64>,
    pub generation_mode: GenerationMode,
    pub execution_mode: ExecutionMode,
    /// Historical window for event time (RFC 3339).
    pub start_time: String,
    pub end_time: String,
    /// Fixed UTC offset used when formatting timestamps, e.g. "+00:00", "+05:30".
    pub timezone: String,
    /// Continuous mode: rate at which sources re-emit (returning) entities, per second.
    pub continuous_rate: f64,
    /// Continuous mode: delays between related events are divided by this
    /// (1 = true real time; 3600, the default, = a simulated hour passes every real second).
    pub continuous_time_scale: f64,
    pub limits: Limits,
    pub realism: Realism,
    pub faults: FaultSettings,
    pub output: OutputSettings,
    pub kafka: KafkaSettings,
    pub postgres: PostgresSettings,
    pub duckdb: DuckdbSettings,
    pub resources: ResourceSettings,
    /// Scheduled incidents during a run (e.g. a Kafka outage).
    pub incidents: Vec<Incident>,
    /// Write the fault answer key (ground truth of every injected problem) with each run.
    pub answer_key: bool,
}

impl Default for GlobalSettings {
    fn default() -> Self {
        Self {
            users: 1000,
            seed: Some(42),
            generation_mode: GenerationMode::Realistic,
            execution_mode: ExecutionMode::Batch,
            start_time: "2026-06-01T00:00:00Z".into(),
            end_time: "2026-12-01T00:00:00Z".into(),
            timezone: "+00:00".into(),
            continuous_rate: 20.0,
            continuous_time_scale: 3600.0,
            limits: Limits::default(),
            realism: Realism::default(),
            faults: FaultSettings::default(),
            output: OutputSettings::default(),
            kafka: KafkaSettings::default(),
            postgres: PostgresSettings::default(),
            duckdb: DuckdbSettings::default(),
            resources: ResourceSettings::default(),
            incidents: vec![],
            answer_key: true,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Limits {
    /// Stop after this many generated records (all generator nodes together).
    pub max_records: Option<u64>,
    /// Cap on generated records per second across the whole run.
    pub max_events_per_sec: Option<u64>,
    /// Stop after this many wall-clock seconds.
    pub max_duration_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Realism {
    /// consumer (evening peaks), business (office hours), flat
    pub daily_profile: String,
    pub weekend_factor: f64,
    /// Month (1-12) multipliers, e.g. {"11": 1.6, "12": 1.8}
    pub monthly_factors: std::collections::BTreeMap<String, f64>,
}

impl Default for Realism {
    fn default() -> Self {
        let mut m = std::collections::BTreeMap::new();
        m.insert("11".into(), 1.5);
        m.insert("12".into(), 1.8);
        Self { daily_profile: "consumer".into(), weekend_factor: 1.3, monthly_factors: m }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct FaultSettings {
    pub enabled: bool,
    pub missing_values: f64,
    pub duplicates: f64,
    pub late_events: f64,
    pub late_max_delay_secs: u64,
    pub out_of_order: f64,
    pub invalid_records: f64,
    pub corrupted: f64,
    pub spikes: f64,
    pub spike_multiplier: f64,
    pub schema_evolution: SchemaEvolution,
}

impl Default for FaultSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            missing_values: 0.01,
            duplicates: 0.01,
            late_events: 0.01,
            late_max_delay_secs: 3600,
            out_of_order: 0.01,
            invalid_records: 0.005,
            corrupted: 0.0,
            spikes: 0.0,
            spike_multiplier: 5.0,
            schema_evolution: SchemaEvolution::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SchemaEvolution {
    pub enabled: bool,
    /// Apply the change after this many records have passed through a sink.
    pub after_records: u64,
    /// add_field | remove_field | rename_field | type_change
    pub change: String,
}

impl Default for SchemaEvolution {
    fn default() -> Self {
        Self { enabled: false, after_records: 1000, change: "add_field".into() }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct OutputSettings {
    /// json | csv | parquet | avro
    pub default_format: String,
    /// Records per output file before rotating (0 = never).
    pub rotate_records: u64,
}

impl Default for OutputSettings {
    fn default() -> Self {
        Self { default_format: "json".into(), rotate_records: 0 }
    }
}

/// Project-level Kafka usage options. Connection details live in the app-level infra config.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct KafkaSettings {
    pub enabled: bool,
    pub default_partitions: i32,
    pub replication_factor: i16,
    pub topic_prefix: String,
    pub auto_create_topics: bool,
    /// at_least_once | at_most_once
    pub delivery: String,
    /// Probability that a produce call "loses its ack" (at_least_once: re-sent, creating
    /// duplicates; at_most_once: the batch is dropped).
    pub failure_rate: f64,
    /// Register Avro schemas in the schema registry (Confluent wire format) when one is configured.
    pub use_schema_registry: bool,
}

impl Default for KafkaSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            default_partitions: 3,
            replication_factor: 1,
            topic_prefix: String::new(),
            auto_create_topics: true,
            delivery: "at_least_once".into(),
            failure_rate: 0.0,
            use_schema_registry: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PostgresSettings {
    pub enabled: bool,
    pub schema: String,
}

impl Default for PostgresSettings {
    fn default() -> Self {
        Self { enabled: true, schema: "public".into() }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DuckdbSettings {
    pub enabled: bool,
    /// File name inside the data/duckdb folder.
    pub file: String,
}

impl Default for DuckdbSettings {
    fn default() -> Self {
        Self { enabled: true, file: "simulator.duckdb".into() }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ResourceSettings {
    pub batch_size: usize,
    /// Batches buffered between two nodes (backpressure).
    pub channel_capacity: usize,
    /// Advisory: warn when the estimated record count exceeds this.
    pub warn_records: u64,
    /// Advisory: warn when estimated in-memory pools exceed this many MB.
    pub warn_memory_mb: u64,
}

impl Default for ResourceSettings {
    fn default() -> Self {
        Self { batch_size: 500, channel_capacity: 32, warn_records: 20_000_000, warn_memory_mb: 2048 }
    }
}

/// A scheduled incident. `kind`: kafka_outage.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Incident {
    pub enabled: bool,
    pub kind: String,
    /// Seconds after the run starts.
    pub start_after_secs: f64,
    pub duration_secs: f64,
    /// auto | docker (really stop the container) | simulated (the producer cannot reach Kafka)
    pub mode: String,
}

impl Default for Incident {
    fn default() -> Self {
        Self { enabled: true, kind: "kafka_outage".into(), start_after_secs: 10.0, duration_secs: 30.0, mode: "auto".into() }
    }
}
