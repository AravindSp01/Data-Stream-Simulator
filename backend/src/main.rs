//! DataSim — a visual, local data simulation platform.
//! Serves the web UI and the API, and runs simulations.

mod api;
mod engine;
mod infra;
mod model;
mod store;

use std::path::PathBuf;
use std::sync::Arc;

use tower_http::cors::CorsLayer;
use tower_http::services::{ServeDir, ServeFile};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_env("DATASIM_LOG")
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,rskafka=warn"));
    tracing_subscriber::fmt().with_target(false).with_env_filter(filter).init();
    let data = PathBuf::from(std::env::var("DATASIM_DATA_DIR").unwrap_or_else(|_| "./data".into()));
    let templates = PathBuf::from(std::env::var("DATASIM_TEMPLATES_DIR").unwrap_or_else(|_| "./templates".into()));
    let static_dir = PathBuf::from(std::env::var("DATASIM_STATIC_DIR").unwrap_or_else(|_| "../frontend/dist".into()));
    let addr = std::env::var("DATASIM_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into());

    let store = store::Store::new(data.clone(), templates)?;
    let infra = infra::InfraConfig::load(&data);
    let state = Arc::new(api::AppState {
        store,
        runs: Arc::new(engine::RunManager::default()),
        infra: parking_lot::RwLock::new(infra),
        sys: parking_lot::Mutex::new(sysinfo::System::new().expect("system information")),
    });

    let index = static_dir.join("index.html");
    let app = api::router(state)
        .fallback_service(ServeDir::new(&static_dir).fallback(ServeFile::new(index)))
        .layer(CorsLayer::permissive());

    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!("DataSim listening on http://{addr} (data dir: {})", data.display());
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
