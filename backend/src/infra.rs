//! Local infrastructure: Kafka (compose service), PostgreSQL (container the app
//! creates on demand through the Docker socket) and DuckDB (embedded file).
//! Exposes health, connection details, start/stop/restart and logs.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct KafkaInfra {
    /// Address the engine uses (inside the Docker network).
    pub bootstrap: String,
    /// Address your own tools on the host use.
    pub external_bootstrap: String,
    pub container: String,
}

impl Default for KafkaInfra {
    fn default() -> Self {
        Self {
            bootstrap: env("DATASIM_KAFKA_BOOTSTRAP", "localhost:9092"),
            external_bootstrap: env("DATASIM_KAFKA_EXTERNAL", "localhost:9094"),
            container: env("DATASIM_KAFKA_CONTAINER", "datasim-kafka"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PostgresInfra {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub password: String,
    pub external_host: String,
    pub external_port: u16,
    pub container: String,
    pub image: String,
    pub volume: String,
}

impl Default for PostgresInfra {
    fn default() -> Self {
        Self {
            host: env("DATASIM_PG_HOST", "localhost"),
            port: env("DATASIM_PG_PORT", "5432").parse().unwrap_or(5432),
            database: env("DATASIM_PG_DB", "simulation_db"),
            user: env("DATASIM_PG_USER", "sim_user"),
            password: env("DATASIM_PG_PASSWORD", "sim_password"),
            external_host: "localhost".into(),
            external_port: env("DATASIM_PG_EXTERNAL_PORT", "5432").parse().unwrap_or(5432),
            container: env("DATASIM_PG_CONTAINER", "datasim-postgres"),
            image: env("DATASIM_PG_IMAGE", "postgres:16-alpine"),
            volume: "datasim-pgdata".into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SchemaRegistryInfra {
    /// URL the engine uses (inside the Docker network). Empty = no registry.
    pub url: String,
    /// URL your own tools on the host use.
    pub external_url: String,
}

impl Default for SchemaRegistryInfra {
    fn default() -> Self {
        Self {
            url: env("DATASIM_SCHEMA_REGISTRY_URL", "http://localhost:8085"),
            external_url: env("DATASIM_SCHEMA_REGISTRY_EXTERNAL", "http://localhost:8085"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct InfraConfig {
    pub kafka: KafkaInfra,
    pub postgres: PostgresInfra,
    pub schema_registry: SchemaRegistryInfra,
    /// Docker network the app and its services share.
    pub network: String,
    /// Where ./data lives on the host (shown in connection details).
    pub host_data_dir: String,
}

impl Default for InfraConfig {
    fn default() -> Self {
        Self {
            kafka: KafkaInfra::default(),
            postgres: PostgresInfra::default(),
            schema_registry: SchemaRegistryInfra::default(),
            network: env("DATASIM_NETWORK", "datasim-net"),
            host_data_dir: env("DATASIM_HOST_DATA_DIR", "./data"),
        }
    }
}

impl InfraConfig {
    pub fn load(data_dir: &Path) -> Self {
        std::fs::read(data_dir.join("infra.json"))
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    }
    pub fn save(&self, data_dir: &Path) -> anyhow::Result<()> {
        std::fs::write(data_dir.join("infra.json"), serde_json::to_vec_pretty(self)?)?;
        Ok(())
    }
}

async fn tcp_ok(addr: &str) -> bool {
    matches!(tokio::time::timeout(Duration::from_millis(800), tokio::net::TcpStream::connect(addr)).await, Ok(Ok(_)))
}

fn docker() -> Option<bollard::Docker> {
    if !Path::new("/var/run/docker.sock").exists() {
        return None;
    }
    bollard::Docker::connect_with_local_defaults().ok()
}

async fn container_state(d: &Option<bollard::Docker>, name: &str) -> String {
    let Some(d) = d else { return "unknown (Docker socket not mounted)".into() };
    match d.inspect_container(name, None).await {
        Ok(c) => c
            .state
            .and_then(|s| s.status)
            .map(|s| format!("{s:?}").to_lowercase())
            .unwrap_or_else(|| "unknown".into()),
        Err(_) => "not created".into(),
    }
}

pub async fn status(cfg: &InfraConfig, data_dir: &Path, duck_file: &str) -> Value {
    let d = docker();
    let docker_ok = match &d {
        Some(x) => x.ping().await.is_ok(),
        None => false,
    };
    let k = &cfg.kafka;
    let p = &cfg.postgres;
    let pg_addr = format!("{}:{}", p.host, p.port);
    let (kafka_up, pg_up, sr_up) =
        tokio::join!(tcp_ok(&k.bootstrap), tcp_ok(&pg_addr), crate::engine::registry::reachable(&cfg.schema_registry.url));
    let duck_path: PathBuf = data_dir.join("duckdb").join(duck_file);
    let host_duck = format!("{}/duckdb/{}", cfg.host_data_dir.trim_end_matches('/'), duck_file);
    json!({
        "docker": { "available": docker_ok },
        "services": [
            {
                "id": "kafka",
                "name": "Apache Kafka",
                "role": "Core streaming broker (KRaft, single node)",
                "reachable": kafka_up,
                "container": k.container,
                "container_state": container_state(&d, &k.container).await,
                "can_create": false,
                "connection": {
                    "Bootstrap servers (from your machine)": k.external_bootstrap,
                    "Bootstrap servers (inside Docker network)": k.bootstrap,
                    "Security protocol": "PLAINTEXT",
                    "CLI example": format!("kafka-console-consumer.sh --bootstrap-server {} --topic <topic> --from-beginning", k.external_bootstrap),
                    "Python example": format!("KafkaConsumer('<topic>', bootstrap_servers='{}', auto_offset_reset='earliest')", k.external_bootstrap),
                }
            },
            {
                "id": "postgres",
                "name": "PostgreSQL",
                "role": "Relational destination for generated tables",
                "reachable": pg_up,
                "container": p.container,
                "container_state": container_state(&d, &p.container).await,
                "can_create": docker_ok,
                "connection": {
                    "Host": p.external_host,
                    "Port": p.external_port.to_string(),
                    "Database": p.database,
                    "Username": p.user,
                    "Password": p.password,
                    "JDBC URL": format!("jdbc:postgresql://{}:{}/{}", p.external_host, p.external_port, p.database),
                    "URI": format!("postgresql://{}:{}@{}:{}/{}", p.user, p.password, p.external_host, p.external_port, p.database),
                    "psql": format!("psql -h {} -p {} -U {} {}", p.external_host, p.external_port, p.user, p.database),
                }
            },
            {
                "id": "schema_registry",
                "name": "Schema Registry",
                "role": "Confluent-compatible registry for the Avro schemas of Kafka topics",
                "reachable": sr_up,
                "container": "datasim-schema-registry",
                "container_state": container_state(&d, "datasim-schema-registry").await,
                "can_create": false,
                "connection": {
                    "URL (from your machine)": cfg.schema_registry.external_url,
                    "URL (inside Docker network)": cfg.schema_registry.url,
                    "List subjects": format!("curl {}/subjects", cfg.schema_registry.external_url),
                    "Python example": format!("SchemaRegistryClient({{'url': '{}'}})  # confluent_kafka.schema_registry", cfg.schema_registry.external_url),
                    "Note": "Kafka destinations with Avro encoding register their schema here (subject <topic>-value) and write the Confluent wire format. Kafka UI decodes those messages.",
                }
            },
            {
                "id": "duckdb",
                "name": "DuckDB",
                "role": "Embedded analytical database (a file on your disk)",
                "reachable": true,
                "container": null,
                "container_state": if crate::engine::duck::is_open(&duck_path) { "file open (a run is writing)" } else if duck_path.exists() { "file ready" } else { "created on first write" },
                "can_create": false,
                "connection": {
                    "Database file (on your machine)": host_duck,
                    "Database file (inside the app)": duck_path.to_string_lossy(),
                    "Python example": format!("duckdb.connect('{host_duck}', read_only=True)"),
                    "CLI example": format!("duckdb -readonly {host_duck}"),
                    "JDBC URL": format!("jdbc:duckdb:{host_duck}"),
                    "Note": "DuckDB allows one writer process: open the file from other tools when no run is writing to it, or query it from the Data Explorer.",
                }
            }
        ]
    })
}

pub async fn action(cfg: &InfraConfig, service: &str, action: &str) -> anyhow::Result<String> {
    let d = docker().ok_or_else(|| anyhow::anyhow!("the Docker socket is not available to the app; start the service with docker compose instead"))?;
    let name = match service {
        "kafka" => cfg.kafka.container.clone(),
        "postgres" => cfg.postgres.container.clone(),
        _ => anyhow::bail!("service `{service}` is not a container"),
    };
    if service == "postgres" && (action == "create" || action == "start") && d.inspect_container(&name, None).await.is_err() {
        create_postgres(&d, cfg).await?;
        return Ok(format!("created and started {name}"));
    }
    match action {
        "start" => {
            d.start_container(&name, None).await?;
        }
        "stop" => {
            d.stop_container(&name, None).await?;
        }
        "restart" => {
            d.restart_container(&name, None).await?;
        }
        "create" => return Ok(format!("{name} already exists")),
        other => anyhow::bail!("unknown action `{other}`"),
    }
    Ok(format!("{action} {name}: ok"))
}

async fn create_postgres(d: &bollard::Docker, cfg: &InfraConfig) -> anyhow::Result<()> {
    use bollard::models::{ContainerCreateBody, HostConfig, PortBinding, RestartPolicy, RestartPolicyNameEnum};
    use bollard::query_parameters::CreateContainerOptions;
    let p = &cfg.postgres;
    if d.inspect_image(&p.image, None::<bollard::query_parameters::InspectImageOptions>).await.is_err() {
        anyhow::bail!(
            "image {} is not available locally. Run `docker pull {}` once while online (or `make pull`), then try again",
            p.image,
            p.image
        );
    }
    // the compose file creates the network; when the app runs outside compose it may not exist yet
    if d.inspect_network(&cfg.network, None::<bollard::query_parameters::InspectNetworkOptions>).await.is_err() {
        d.create_network(bollard::models::NetworkCreateRequest {
            name: cfg.network.clone(),
            driver: Some("bridge".into()),
            ..Default::default()
        })
        .await?;
    }
    let mut ports = std::collections::HashMap::new();
    ports.insert(
        "5432/tcp".to_string(),
        Some(vec![PortBinding { host_ip: Some("0.0.0.0".into()), host_port: Some(p.external_port.to_string()) }]),
    );
    let body = ContainerCreateBody {
        image: Some(p.image.clone()),
        env: Some(vec![
            format!("POSTGRES_DB={}", p.database),
            format!("POSTGRES_USER={}", p.user),
            format!("POSTGRES_PASSWORD={}", p.password),
        ]),
        exposed_ports: Some(vec!["5432/tcp".into()]),
        labels: Some([("com.datasim.managed".to_string(), "true".to_string())].into_iter().collect()),
        host_config: Some(HostConfig {
            port_bindings: Some(ports),
            binds: Some(vec![format!("{}:/var/lib/postgresql/data", p.volume)]),
            network_mode: Some(cfg.network.clone()),
            restart_policy: Some(RestartPolicy { name: Some(RestartPolicyNameEnum::UNLESS_STOPPED), maximum_retry_count: None }),
            ..Default::default()
        }),
        ..Default::default()
    };
    d.create_container(Some(CreateContainerOptions { name: Some(p.container.clone()), ..Default::default() }), body).await?;
    d.start_container(&p.container, None).await?;
    Ok(())
}

pub async fn logs(cfg: &InfraConfig, service: &str) -> anyhow::Result<Vec<String>> {
    use futures::StreamExt;
    let d = docker().ok_or_else(|| anyhow::anyhow!("the Docker socket is not available to the app"))?;
    let name = match service {
        "kafka" => cfg.kafka.container.clone(),
        "postgres" => cfg.postgres.container.clone(),
        _ => anyhow::bail!("no logs for `{service}`"),
    };
    let opts = bollard::query_parameters::LogsOptions { stdout: true, stderr: true, tail: "200".into(), ..Default::default() };
    let mut s = d.logs(&name, Some(opts));
    let mut out = vec![];
    while let Some(Ok(l)) = s.next().await {
        out.push(l.to_string().trim_end().to_string());
    }
    Ok(out)
}
