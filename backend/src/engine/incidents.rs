//! Scheduled incidents during a run. Currently: a Kafka outage, either real
//! (the Kafka container is stopped and started again through the Docker
//! socket) or simulated (the producer behaves as if the broker were gone).
//! Kafka destinations react in `sinks.rs`: at-least-once blocks and delivers
//! after recovery (upstream slows down through backpressure), at-most-once
//! drops what it cannot send. Every incident is written to the answer key.

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;

use super::RunState;
use crate::model::Incident;

pub fn schedule(run: Arc<RunState>, inc: Incident) {
    if inc.kind != "kafka_outage" {
        run.log("warn", None, format!("unknown incident kind `{}` ignored", inc.kind));
        return;
    }
    tokio::spawn(async move {
        let start = Duration::from_secs_f64(inc.start_after_secs.max(0.0));
        tokio::select! {
            _ = tokio::time::sleep(start) => {}
            _ = run.cancel.cancelled() => return,
        }
        if !run.is_active() {
            return;
        }
        kafka_outage(&run, &inc).await;
    });
}

async fn kafka_outage(run: &Arc<RunState>, inc: &Incident) {
    let cfg = run.infra.clone();
    let docker_ok = std::path::Path::new("/var/run/docker.sock").exists();
    let real = match inc.mode.as_str() {
        "docker" => true,
        "simulated" => false,
        _ => docker_ok,
    };
    let dur = inc.duration_secs.max(1.0);
    let started_at = chrono::Utc::now();
    let mut mode = if real { "docker" } else { "simulated" };
    run.kafka_up.send_replace(false);
    if real {
        match crate::infra::action(&cfg, "kafka", "stop").await {
            Ok(_) => run.log("warn", None, format!("INCIDENT: Kafka outage started. Container {} stopped for {dur:.0}s", cfg.kafka.container)),
            Err(e) => {
                mode = "simulated";
                run.log("warn", None, format!("INCIDENT: Kafka outage started (simulated for {dur:.0}s; could not stop the container: {e:#})"));
            }
        }
    } else {
        run.log("warn", None, format!("INCIDENT: Kafka outage started (simulated: DataSim cannot reach Kafka for {dur:.0}s)"));
    }
    // the outage lasts its full duration even if the run is stopped meanwhile, so the container comes back
    tokio::time::sleep(Duration::from_secs_f64(dur)).await;
    if mode == "docker" {
        if let Err(e) = crate::infra::action(&cfg, "kafka", "start").await {
            run.log("error", None, format!("INCIDENT: could not start Kafka again: {e:#}. Start it on the Infrastructure page."));
        }
        // wait until the broker accepts connections again
        let addr = cfg.kafka.bootstrap.clone();
        for _ in 0..120 {
            if tokio::time::timeout(Duration::from_millis(800), tokio::net::TcpStream::connect(&addr)).await.map(|r| r.is_ok()).unwrap_or(false) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        // give the broker a moment to load its partitions
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    let ended_at = chrono::Utc::now();
    run.kafka_up.send_replace(true);
    run.log("info", None, format!("INCIDENT: Kafka outage over after {:.0}s; producers resume", (ended_at - started_at).num_milliseconds() as f64 / 1000.0));
    run.answer(
        "",
        vec![json!({
            "fault": "kafka_outage",
            "mode": mode,
            "outage_start": started_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            "outage_end": ended_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            "detail": "no records reached Kafka in this window (processing_time); at-least-once sinks delivered the held records afterwards, at-most-once sinks dropped them (see kafka_outage_dropped entries)",
        })],
    );
}
