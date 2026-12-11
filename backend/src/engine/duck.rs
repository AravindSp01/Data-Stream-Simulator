//! DuckDB helpers: one shared connection per database file (DuckDB allows a
//! single writer process), plus SQL querying for the Data Explorer.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use std::sync::LazyLock as Lazy;
use serde_json::Value;

type Shared = Arc<Mutex<duckdb::Connection>>;

static OPEN: Lazy<Mutex<HashMap<PathBuf, (Shared, usize)>>> = Lazy::new(|| Mutex::new(HashMap::new()));

/// Get (or open) the shared connection for a database file and take a reference.
pub fn acquire(path: &Path) -> anyhow::Result<Shared> {
    let mut m = OPEN.lock().unwrap();
    if let Some((c, n)) = m.get_mut(path) {
        *n += 1;
        return Ok(c.clone());
    }
    if let Some(p) = path.parent() {
        std::fs::create_dir_all(p)?;
    }
    let c = Arc::new(Mutex::new(offline(duckdb::Connection::open(path)?)?));
    m.insert(path.to_path_buf(), (c.clone(), 1));
    Ok(c)
}

/// Drop a reference; the file is closed (and released for other programs) when none remain.
pub fn release(path: &Path) {
    let mut m = OPEN.lock().unwrap();
    if let Some((_, n)) = m.get_mut(path) {
        *n -= 1;
        if *n == 0 {
            m.remove(path);
        }
    }
}

pub fn is_open(path: &Path) -> bool {
    OPEN.lock().unwrap().contains_key(path)
}

/// Never try to download extensions (the platform runs offline; json and parquet are built in).
pub fn offline(c: duckdb::Connection) -> anyhow::Result<duckdb::Connection> {
    c.execute_batch("SET autoinstall_known_extensions = false; SET autoload_known_extensions = true;")?;
    Ok(c)
}

pub fn sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

pub fn ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

#[derive(serde::Serialize)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Value>,
    pub truncated: bool,
}

fn run_query(conn: &duckdb::Connection, sql: &str, limit: usize) -> anyhow::Result<QueryResult> {
    let sql = sql.trim().trim_end_matches(';');
    let lower = sql.to_lowercase();
    // statements that don't return rows
    if !(lower.starts_with("select") || lower.starts_with("with") || lower.starts_with("from") || lower.starts_with("describe") || lower.starts_with("show") || lower.starts_with("summarize") || lower.starts_with("pragma")) {
        conn.execute_batch(sql)?;
        return Ok(QueryResult { columns: vec!["result".into()], rows: vec![serde_json::json!({"result": "ok"})], truncated: false });
    }
    let wrapped = if lower.starts_with("describe") || lower.starts_with("show") || lower.starts_with("summarize") || lower.starts_with("pragma") {
        format!("SELECT to_json(t)::VARCHAR FROM ({sql}) t LIMIT {}", limit + 1)
    } else {
        format!("SELECT to_json(t)::VARCHAR FROM ({sql}) t LIMIT {}", limit + 1)
    };
    let mut stmt = conn.prepare(&wrapped)?;
    let mut rows: Vec<Value> = stmt
        .query_map([], |r| r.get::<_, String>(0))?
        .filter_map(|r| r.ok())
        .filter_map(|s| serde_json::from_str(&s).ok())
        .collect();
    let truncated = rows.len() > limit;
    rows.truncate(limit);
    let columns = rows
        .first()
        .and_then(|r| r.as_object())
        .map(|o| o.keys().cloned().collect())
        .unwrap_or_default();
    Ok(QueryResult { columns, rows, truncated })
}

/// Query a DuckDB database file (the DuckDB destination).
pub fn query_file(path: &Path, sql: &str, limit: usize) -> anyhow::Result<QueryResult> {
    let conn = acquire(path)?;
    let res = {
        let c = conn.lock().unwrap();
        run_query(&c, sql, limit)
    };
    release(path);
    res
}

/// Query a run's output files. Every output folder is exposed as a view
/// named after it (JSON, CSV and Parquet outputs).
pub fn query_run(outputs: &Path, sql: &str, limit: usize) -> anyhow::Result<QueryResult> {
    let conn = offline(duckdb::Connection::open_in_memory()?)?;
    if let Ok(rd) = std::fs::read_dir(outputs) {
        for e in rd.flatten() {
            if !e.path().is_dir() {
                continue;
            }
            let name = e.file_name().to_string_lossy().to_string();
            let mut exts: Vec<String> = std::fs::read_dir(e.path())
                .map(|r| r.flatten().filter_map(|f| f.path().extension().map(|x| x.to_string_lossy().to_string())).collect())
                .unwrap_or_default();
            exts.sort();
            exts.dedup();
            let dir = e.path().to_string_lossy().to_string();
            let reader = match exts.first().map(|s| s.as_str()) {
                Some("jsonl") => format!("read_json_auto({}, format='newline_delimited', ignore_errors=true, union_by_name=true)", sql_str(&format!("{dir}/*.jsonl"))),
                Some("csv") => format!("read_csv_auto({}, union_by_name=true, ignore_errors=true)", sql_str(&format!("{dir}/*.csv"))),
                Some("parquet") => format!("read_parquet({}, union_by_name=true)", sql_str(&format!("{dir}/*.parquet"))),
                _ => continue,
            };
            let _ = conn.execute_batch(&format!("CREATE VIEW {} AS SELECT * FROM {reader}", ident(&name)));
        }
    }
    run_query(&conn, sql, limit)
}

/// Records of a Parquet file that contain `needle` in any field (used by Trace an ID).
pub fn search_parquet(file: &Path, needle: &str, limit: usize) -> anyhow::Result<Vec<Value>> {
    let conn = offline(duckdb::Connection::open_in_memory()?)?;
    let sql = format!(
        "SELECT * FROM read_parquet({}) t WHERE contains(CAST(to_json(t) AS VARCHAR), {})",
        sql_str(&file.to_string_lossy()),
        sql_str(needle)
    );
    Ok(run_query(&conn, &sql, limit)?.rows)
}
