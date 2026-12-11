//! Minimal client for a Confluent-compatible schema registry (Confluent Schema
//! Registry, Karapace, Redpanda, Apicurio's ccompat API) over plain HTTP.
//! Only what the Kafka destination needs: a reachability check and schema
//! registration, which also runs the registry's compatibility check.

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Url {
    host: String,
    port: u16,
    path: String,
}

fn parse(url: &str) -> anyhow::Result<Url> {
    let rest = url.trim().strip_prefix("http://").ok_or_else(|| anyhow::anyhow!("only http:// schema registry URLs are supported"))?;
    let (hostport, path) = match rest.find('/') {
        Some(i) => (&rest[..i], rest[i..].trim_end_matches('/').to_string()),
        None => (rest, String::new()),
    };
    let (host, port) = match hostport.rsplit_once(':') {
        Some((h, p)) => (h.to_string(), p.parse()?),
        None => (hostport.to_string(), 80),
    };
    Ok(Url { host, port, path })
}

/// Send one request and return (status, body).
async fn request(url: &str, method: &str, path: &str, body: Option<&str>) -> anyhow::Result<(u16, String)> {
    let u = parse(url)?;
    let fut = async {
        let mut s = tokio::net::TcpStream::connect((u.host.as_str(), u.port)).await?;
        let body = body.unwrap_or("");
        let req = format!(
            "{method} {}{path} HTTP/1.1\r\nHost: {}:{}\r\nAccept: application/vnd.schemaregistry.v1+json, application/json\r\nContent-Type: application/vnd.schemaregistry.v1+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            u.path,
            u.host,
            u.port,
            body.len()
        );
        s.write_all(req.as_bytes()).await?;
        let mut buf = vec![];
        s.read_to_end(&mut buf).await?;
        let text = String::from_utf8_lossy(&buf).to_string();
        let (head, rest) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
        let status: u16 = head.split_whitespace().nth(1).and_then(|x| x.parse().ok()).unwrap_or(0);
        let chunked = head.lines().any(|l| l.to_ascii_lowercase().starts_with("transfer-encoding:") && l.to_ascii_lowercase().contains("chunked"));
        let body = if chunked { dechunk(rest) } else { rest.to_string() };
        anyhow::Ok((status, body))
    };
    tokio::time::timeout(Duration::from_secs(10), fut).await.map_err(|_| anyhow::anyhow!("schema registry did not answer within 10 s"))?
}

fn dechunk(s: &str) -> String {
    let mut out = String::new();
    let mut rest = s;
    while let Some((size, after)) = rest.split_once("\r\n") {
        let n = usize::from_str_radix(size.trim(), 16).unwrap_or(0);
        if n == 0 || after.len() < n {
            break;
        }
        out.push_str(&after[..n]);
        rest = after[n..].trim_start_matches("\r\n");
    }
    out
}

pub async fn reachable(url: &str) -> bool {
    matches!(request(url, "GET", "/subjects", None).await, Ok((200, _)))
}

/// Register `schema` (Avro JSON) under `subject`. Returns the schema id. The
/// registry refuses (HTTP 409) a schema that breaks the subject's compatibility
/// rule, BACKWARD by default.
pub async fn register(url: &str, subject: &str, schema: &str) -> anyhow::Result<u32> {
    let body = serde_json::json!({ "schema": schema }).to_string();
    let path = format!("/subjects/{}/versions", subject.replace('/', "%2F"));
    let (status, text) = request(url, "POST", &path, Some(&body)).await?;
    let v: serde_json::Value = serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);
    match status {
        200 => v.get("id").and_then(|x| x.as_u64()).map(|x| x as u32).ok_or_else(|| anyhow::anyhow!("unexpected registry answer: {text}")),
        409 => anyhow::bail!("incompatible with the previous version (HTTP 409): {}", v.get("message").and_then(|m| m.as_str()).unwrap_or(&text)),
        s => anyhow::bail!("HTTP {s}: {}", v.get("message").and_then(|m| m.as_str()).unwrap_or(&text)),
    }
}
