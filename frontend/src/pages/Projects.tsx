import { useEffect, useRef, useState } from 'react'
import { api, Project, ProjectMeta } from '../api'

const DOMAIN_ICON: Record<string, string> = {
  ecommerce: '🛒',
  banking: '🏦',
  healthcare: '🩺',
  logistics: '🚚',
  saas: '☁️',
  insurance: '🛡️',
  telecom: '📶',
  manufacturing: '🏭',
  social_media: '💬',
  custom: '🧩',
}

export default function Projects({ go }: { go: (r: string) => void }) {
  const [projects, setProjects] = useState<ProjectMeta[]>([])
  const [templates, setTemplates] = useState<Project[]>([])
  const [err, setErr] = useState('')
  const [busy, setBusy] = useState(false)
  const fileRef = useRef<HTMLInputElement>(null)

  const load = () => {
    api.projects().then(setProjects).catch((e) => setErr(e.message))
    api.templates().then(setTemplates).catch(() => {})
  }
  useEffect(load, [])

  const open = (id: string) => {
    localStorage.setItem('datasim:lastProject', id)
    go('editor/' + id)
  }

  const fromTemplate = async (tid: string) => {
    setBusy(true)
    try {
      const p = await api.fromTemplate(tid)
      open(p.id)
    } catch (e: any) {
      setErr(e.message)
    } finally {
      setBusy(false)
    }
  }

  const blank = async () => {
    const name = prompt('Name of the new simulation', 'My simulation')
    if (!name) return
    const p = await api.createProject(name)
    open(p.id)
  }

  const importFile = async (f: File) => {
    try {
      const data = JSON.parse(await f.text())
      const p = await api.importProject(data)
      open(p.id)
    } catch (e: any) {
      setErr('Import failed: ' + e.message)
    }
  }

  return (
    <div className="page">
      <section className="hero">
        <div>
          <h1>Simulate real business data, end to end</h1>
          <p className="muted">
            Start from an industry template or build a workflow from scratch. Components generate entities and events, react to each other, and stream the
            data to Kafka, files, PostgreSQL or DuckDB — realistic or random, historical or live, clean or deliberately messy.
          </p>
        </div>
        <div className="row gap">
          <button className="primary" onClick={blank}>
            + Blank workflow
          </button>
          <button onClick={() => fileRef.current?.click()}>Import project…</button>
          <input ref={fileRef} type="file" accept=".json" hidden onChange={(e) => e.target.files?.[0] && importFile(e.target.files[0])} />
        </div>
      </section>
      {err && <div className="error-box">{err}</div>}

      <h2>Your projects</h2>
      {projects.length === 0 ? (
        <p className="muted">No projects yet. Pick a template below to get going in one click.</p>
      ) : (
        <div className="grid cards">
          {projects.map((p) => (
            <div key={p.id} className="card project" onClick={() => open(p.id)}>
              <div className="card-head">
                <span className="emoji">{DOMAIN_ICON[p.domain] || '🧩'}</span>
                <div>
                  <h3>{p.name}</h3>
                  <span className="muted small">
                    v{p.version} · {p.nodes} components · {new Date(p.updated_at).toLocaleString()}
                  </span>
                </div>
              </div>
              <p className="muted small clamp">{p.description}</p>
              <div className="row gap" onClick={(e) => e.stopPropagation()}>
                <button className="small" onClick={() => open(p.id)}>
                  Open
                </button>
                <button
                  className="small"
                  onClick={async () => {
                    await api.duplicateProject(p.id)
                    load()
                  }}
                >
                  Duplicate
                </button>
                <a className="button small" href={`/api/projects/${p.id}/export`}>
                  Export
                </a>
                <button
                  className="small danger"
                  onClick={async () => {
                    if (confirm(`Delete "${p.name}"? Its runs stay in the run history.`)) {
                      await api.deleteProject(p.id)
                      load()
                    }
                  }}
                >
                  Delete
                </button>
              </div>
            </div>
          ))}
        </div>
      )}

      <h2>Templates</h2>
      <div className="grid cards">
        {templates.map((t) => (
          <div key={t.id} className={'card template' + (busy ? ' disabled' : '')} onClick={() => fromTemplate(t.id)}>
            <div className="card-head">
              <span className="emoji">{DOMAIN_ICON[t.domain] || '🧩'}</span>
              <div>
                <h3>{t.name}</h3>
                <span className="muted small">
                  {t.workflow.nodes.length} components · {t.settings?.users?.toLocaleString?.() || '—'} users
                </span>
              </div>
            </div>
            <p className="muted small">{t.description}</p>
            <span className="link small">Use this template →</span>
          </div>
        ))}
      </div>
    </div>
  )
}
