//! File-based persistence under the data directory:
//!   projects/<id>/project.json, projects/<id>/versions/v<N>.json
//!   runs/<run id>/{snapshot,summary,logs,schemas,samples}.json + outputs/
//!   library/<id>.json   (reusable components)
//!   infra.json          (app-level connection settings)

use std::path::{Path, PathBuf};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::model::Project;

#[derive(Clone)]
pub struct Store {
    pub data: PathBuf,
    pub templates: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectMeta {
    pub id: String,
    pub name: String,
    pub description: String,
    pub domain: String,
    pub version: u32,
    pub updated_at: String,
    pub nodes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LibraryItem {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub category: String,
    /// A full node (data: {kind, label, config}) — composites included.
    pub node: Value,
    #[serde(default)]
    pub created_at: String,
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn safe_id(id: &str) -> anyhow::Result<&str> {
    if id.is_empty() || !id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
        anyhow::bail!("invalid id");
    }
    Ok(id)
}

impl Store {
    pub fn new(data: PathBuf, templates: PathBuf) -> anyhow::Result<Self> {
        for d in ["projects", "runs", "library", "duckdb"] {
            std::fs::create_dir_all(data.join(d))?;
        }
        Ok(Self { data, templates })
    }

    fn pdir(&self, id: &str) -> anyhow::Result<PathBuf> {
        Ok(self.data.join("projects").join(safe_id(id)?))
    }

    pub fn list_projects(&self) -> Vec<ProjectMeta> {
        let mut out = vec![];
        if let Ok(rd) = std::fs::read_dir(self.data.join("projects")) {
            for e in rd.flatten() {
                if let Ok(p) = self.get_project(&e.file_name().to_string_lossy()) {
                    out.push(ProjectMeta {
                        id: p.id,
                        name: p.name,
                        description: p.description,
                        domain: p.domain,
                        version: p.version,
                        updated_at: p.updated_at,
                        nodes: p.workflow.nodes.len(),
                    });
                }
            }
        }
        out.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        out
    }

    pub fn get_project(&self, id: &str) -> anyhow::Result<Project> {
        let b = std::fs::read(self.pdir(id)?.join("project.json")).context("project not found")?;
        Ok(serde_json::from_slice(&b)?)
    }

    /// Save a project; every save is kept as a numbered version.
    pub fn save_project(&self, mut p: Project, note: Option<&str>) -> anyhow::Result<Project> {
        if p.id.is_empty() {
            p.id = uuid::Uuid::new_v4().to_string()[..8].to_string();
        }
        let dir = self.pdir(&p.id)?;
        std::fs::create_dir_all(dir.join("versions"))?;
        let prev = self.get_project(&p.id).ok();
        p.version = prev.as_ref().map(|x| x.version + 1).unwrap_or(1);
        if p.created_at.is_empty() {
            p.created_at = prev.map(|x| x.created_at).filter(|x| !x.is_empty()).unwrap_or_else(now);
        }
        p.updated_at = now();
        let bytes = serde_json::to_vec_pretty(&p)?;
        std::fs::write(dir.join("project.json"), &bytes)?;
        std::fs::write(dir.join("versions").join(format!("v{}.json", p.version)), &bytes)?;
        if let Some(n) = note {
            std::fs::write(dir.join("versions").join(format!("v{}.note", p.version)), n)?;
        }
        Ok(p)
    }

    pub fn delete_project(&self, id: &str) -> anyhow::Result<()> {
        std::fs::remove_dir_all(self.pdir(id)?)?;
        Ok(())
    }

    pub fn versions(&self, id: &str) -> anyhow::Result<Vec<Value>> {
        let dir = self.pdir(id)?.join("versions");
        let mut out = vec![];
        for e in std::fs::read_dir(&dir)?.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            if let Some(v) = name.strip_prefix('v').and_then(|x| x.strip_suffix(".json")).and_then(|x| x.parse::<u32>().ok()) {
                let p: Option<Project> = std::fs::read(e.path()).ok().and_then(|b| serde_json::from_slice(&b).ok());
                let note = std::fs::read_to_string(dir.join(format!("v{v}.note"))).unwrap_or_default();
                if let Some(p) = p {
                    out.push(serde_json::json!({"version": v, "saved_at": p.updated_at, "nodes": p.workflow.nodes.len(), "note": note}));
                }
            }
        }
        out.sort_by_key(|v| std::cmp::Reverse(v["version"].as_u64().unwrap_or(0)));
        Ok(out)
    }

    pub fn get_version(&self, id: &str, v: u32) -> anyhow::Result<Project> {
        let b = std::fs::read(self.pdir(id)?.join("versions").join(format!("v{v}.json"))).context("version not found")?;
        Ok(serde_json::from_slice(&b)?)
    }

    // ---- templates -------------------------------------------------------

    pub fn templates(&self) -> Vec<Project> {
        let mut out: Vec<Project> = vec![];
        if let Ok(rd) = std::fs::read_dir(&self.templates) {
            for e in rd.flatten() {
                if e.path().extension().map(|x| x == "json").unwrap_or(false) {
                    match std::fs::read(e.path()).map_err(anyhow::Error::from).and_then(|b| Ok(serde_json::from_slice::<Project>(&b)?)) {
                        Ok(p) => out.push(p),
                        Err(err) => tracing::warn!("template {}: {err}", e.path().display()),
                    }
                }
            }
        }
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    // ---- library ---------------------------------------------------------

    pub fn library(&self) -> Vec<LibraryItem> {
        let mut out: Vec<LibraryItem> = vec![];
        if let Ok(rd) = std::fs::read_dir(self.data.join("library")) {
            for e in rd.flatten() {
                if let Some(i) = std::fs::read(e.path()).ok().and_then(|b| serde_json::from_slice(&b).ok()) {
                    out.push(i);
                }
            }
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn save_library(&self, mut item: LibraryItem) -> anyhow::Result<LibraryItem> {
        if item.id.is_empty() {
            item.id = uuid::Uuid::new_v4().to_string()[..8].to_string();
        }
        item.created_at = now();
        std::fs::write(self.data.join("library").join(format!("{}.json", safe_id(&item.id)?)), serde_json::to_vec_pretty(&item)?)?;
        Ok(item)
    }

    pub fn delete_library(&self, id: &str) -> anyhow::Result<()> {
        std::fs::remove_file(self.data.join("library").join(format!("{}.json", safe_id(id)?)))?;
        Ok(())
    }

    // ---- runs on disk ----------------------------------------------------

    pub fn run_dir(&self, id: &str) -> anyhow::Result<PathBuf> {
        Ok(self.data.join("runs").join(safe_id(id)?))
    }

    pub fn run_ids(&self) -> Vec<String> {
        std::fs::read_dir(self.data.join("runs"))
            .map(|rd| rd.flatten().map(|e| e.file_name().to_string_lossy().to_string()).collect())
            .unwrap_or_default()
    }

    pub fn read_json(&self, path: &Path) -> Option<Value> {
        std::fs::read(path).ok().and_then(|b| serde_json::from_slice(&b).ok())
    }
}
