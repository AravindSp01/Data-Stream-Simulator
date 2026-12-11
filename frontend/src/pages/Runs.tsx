import { useEffect, useState } from 'react'
import { api, fmtDuration, fmtNum, LogLine, RunSummary } from '../api'
import { useLive } from '../live'

export default function Runs({ runId, go }: { runId?: string; go: (r: string) => void }) {
  const [runs, setRuns] = useState<RunSummary[]>([])
  const live = useLive()
  const load = () => api.runs().then(setRuns).catch(() => {})
  useEffect(() => {
    load()
    const t = setInterval(load, 3000)
    return () => clearInterval(t)
  }, [])
  const merged = runs.map((r) => ({ ...r, ...(live.runs.find((x) => x.id === r.id) || {}) }))

  if (runId) return <RunDetail id={runId} go={go} onChanged={load} />

  return (
    <div className="page">
      <h1>Runs & monitoring</h1>
      <p className="muted">Every run keeps a snapshot of the workflow, settings and seed, so you can re-run it exactly or compare runs side by side.</p>
      <table className="table">
        <thead>
          <tr>
            <th>run</th>
            <th>project</th>
            <th>status</th>
            <th>mode</th>
            <th>started</th>
            <th>duration</th>
            <th>generated</th>
            <th>delivered</th>
            <th>failed</th>
            <th>rate</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {merged.map((r) => (
            <tr key={r.id} onClick={() => go('runs/' + r.id)} className="clickable">
              <td>
                <code>{r.id}</code>
              </td>
              <td>{r.project_name}</td>
              <td>
                <span className={'pill ' + r.status}>
                  <span className="dot" />
                  {r.status}
                </span>
              </td>
              <td className="muted">{r.execution_mode}</td>
              <td className="muted small">{r.started_at ? new Date(r.started_at).toLocaleString() : '—'}</td>
              <td>{fmtDuration(r.elapsed_secs)}</td>
              <td>{fmtNum(r.generated)}</td>
              <td>{fmtNum(r.written)}</td>
              <td className={r.failed ? 'bad' : ''}>{fmtNum(r.failed)}</td>
              <td>{r.events_per_sec ? fmtNum(r.events_per_sec) + '/s' : r.elapsed_secs ? fmtNum(r.generated / r.elapsed_secs) + '/s avg' : '—'}</td>
              <td onClick={(e) => e.stopPropagation()} className="row gap">
                {['running', 'paused'].includes(r.status) ? (
                  <button className="small danger" onClick={() => api.stop(r.id).then(load)}>
                    Stop
                  </button>
                ) : (
                  <>
                    <button className="small" onClick={() => api.rerun(r.id).then((n) => go('runs/' + n.id))}>
                      Re-run
                    </button>
                    <button
                      className="small danger"
                      onClick={() => {
                        if (confirm('Delete this run and its output files?')) api.deleteRun(r.id).then(load)
                      }}
                    >
                      Delete
                    </button>
                  </>
                )}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {merged.length === 0 && <p className="muted">No runs yet. Open a project and press ▶ Run.</p>}
      {merged.length >= 2 && <Compare runs={merged} />}
    </div>
  )
}

function Compare({ runs }: { runs: RunSummary[] }) {
  const [a, setA] = useState(runs[1]?.id || '')
  const [b, setB] = useState(runs[0]?.id || '')
  const ra = runs.find((r) => r.id === a)
  const rb = runs.find((r) => r.id === b)
  const row = (label: string, f: (r: RunSummary) => string) => (
    <tr>
      <td className="muted">{label}</td>
      <td>{ra ? f(ra) : '—'}</td>
      <td>{rb ? f(rb) : '—'}</td>
    </tr>
  )
  return (
    <section className="card">
      <h3>Compare runs</h3>
      <div className="row gap">
        <select value={a} onChange={(e) => setA(e.target.value)}>
          {runs.map((r) => (
            <option key={r.id} value={r.id}>
              {r.id} · {r.project_name}
            </option>
          ))}
        </select>
        <span>vs</span>
        <select value={b} onChange={(e) => setB(e.target.value)}>
          {runs.map((r) => (
            <option key={r.id} value={r.id}>
              {r.id} · {r.project_name}
            </option>
          ))}
        </select>
      </div>
      <table className="table small">
        <tbody>
          {row('status', (r) => r.status)}
          {row('seed', (r) => String(r.seed))}
          {row('generated', (r) => fmtNum(r.generated))}
          {row('delivered', (r) => fmtNum(r.written))}
          {row('failed', (r) => fmtNum(r.failed))}
          {row('duration', (r) => fmtDuration(r.elapsed_secs))}
          {row('avg throughput', (r) => (r.elapsed_secs ? fmtNum(r.generated / r.elapsed_secs) + '/s' : '—'))}
        </tbody>
      </table>
    </section>
  )
}

function RunDetail({ id, go, onChanged }: { id: string; go: (r: string) => void; onChanged: () => void }) {
  const [run, setRun] = useState<RunSummary | null>(null)
  const [logs, setLogs] = useState<LogLine[]>([])
  const [err, setErr] = useState('')
  const live = useLive()
  const l = live.runs.find((r) => r.id === id)
  useEffect(() => {
    const load = () => {
      api.run(id).then(setRun).catch((e) => setErr(e.message))
      api.logs(id).then(setLogs).catch(() => {})
    }
    load()
    const t = setInterval(load, 2000)
    return () => clearInterval(t)
  }, [id])
  if (err) return <div className="page error-box">{err}</div>
  if (!run) return <div className="page">Loading…</div>
  const r = { ...run, ...(l || {}) }
  const active = ['running', 'paused', 'starting', 'stopping'].includes(r.status)
  return (
    <div className="page">
      <a className="link" onClick={() => go('runs')}>
        ← all runs
      </a>
      <div className="row gap center">
        <h1>
          {r.project_name} <span className="muted">· {r.id}</span>
        </h1>
        <span className={'pill ' + r.status}>
          <span className="dot" />
          {r.status}
        </span>
        <div className="spacer" />
        {active && r.status !== 'paused' && <button onClick={() => api.pause(id)}>❚❚ Pause</button>}
        {r.status === 'paused' && <button onClick={() => api.resume(id)}>▶ Resume</button>}
        {active && (
          <button className="danger" onClick={() => api.stop(id)}>
            ■ Stop
          </button>
        )}
        {!active && (
          <button onClick={() => api.rerun(id).then((n) => (onChanged(), go('runs/' + n.id)))} title="Same snapshot and seed">
            Re-run identically
          </button>
        )}
        <button className="primary" onClick={() => go('explorer/' + id)}>
          Explore data →
        </button>
        <button onClick={() => go('editor/' + r.project_id)}>Open workflow</button>
      </div>
      <div className="kpis">
        <div className="kpi">
          <span>Generated</span>
          <b>{fmtNum(r.generated)}</b>
        </div>
        <div className="kpi">
          <span>Delivered</span>
          <b>{fmtNum(r.written)}</b>
        </div>
        <div className="kpi">
          <span>Failed</span>
          <b className={r.failed ? 'bad' : ''}>{fmtNum(r.failed)}</b>
        </div>
        <div className="kpi">
          <span>Events / sec</span>
          <b>{active ? fmtNum(r.events_per_sec || 0) : r.elapsed_secs ? fmtNum(r.generated / r.elapsed_secs) + ' avg' : '—'}</b>
        </div>
        <div className="kpi">
          <span>Duration</span>
          <b>{fmtDuration(r.elapsed_secs)}</b>
        </div>
        <div className="kpi">
          <span>Seed</span>
          <b>{r.seed}</b>
        </div>
      </div>
      <div className="two-col">
        <section className="card">
          <h3>Components</h3>
          <table className="table small">
            <thead>
              <tr>
                <th>component</th>
                <th>in</th>
                <th>out</th>
                <th>errors</th>
                <th>status</th>
              </tr>
            </thead>
            <tbody>
              {Object.entries(r.nodes || {})
                .sort((a, b) => a[1].label.localeCompare(b[1].label))
                .map(([nid, n]) => (
                  <tr key={nid}>
                    <td>
                      {n.label} <span className="muted small">{n.kind}</span>
                    </td>
                    <td>{fmtNum(n.records_in)}</td>
                    <td>{fmtNum(n.records_out)}</td>
                    <td className={n.errors ? 'bad' : ''}>{fmtNum(n.errors)}</td>
                    <td>
                      <span className={'lamp inline ' + n.status} /> {n.status}
                    </td>
                  </tr>
                ))}
            </tbody>
          </table>
          <h3>Destinations</h3>
          <ul className="plain">
            {Object.entries(r.outputs || {}).map(([k, v]) => (
              <li key={k}>
                <b>{k}</b> <span className="muted">{v}</span>
              </li>
            ))}
          </ul>
        </section>
        <section className="card">
          <h3>Schema registry</h3>
          {Object.keys(r.schemas || {}).length === 0 && <p className="muted small">Schemas appear when data reaches a destination.</p>}
          {Object.entries(r.schemas || {}).map(([sink, versions]) => (
            <details key={sink} open={versions.length > 1}>
              <summary>
                <b>{sink}</b> · {versions.length} version{versions.length > 1 ? 's' : ''}
              </summary>
              {versions.map((v) => (
                <div key={v.version} className="schema-version">
                  <div className="muted small">
                    v{v.version} · {v.note} · from record {v.at_record}
                  </div>
                  <div className="chips">
                    {v.fields.map(([f, t]) => (
                      <code key={f} title={t}>
                        {f}:{t}
                      </code>
                    ))}
                  </div>
                </div>
              ))}
            </details>
          ))}
        </section>
      </div>
      <section className="card">
        <h3>Logs</h3>
        <div className="logs tall">
          {logs.map((l, i) => (
            <div key={i} className={'log ' + l.level}>
              <span className="muted">{l.ts.slice(11, 23)}</span> <b>{l.level}</b> {l.node ? <code>{r.nodes?.[l.node]?.label || l.node}</code> : null} {l.message}
            </div>
          ))}
        </div>
      </section>
    </div>
  )
}
