import { useEffect, useState } from 'react'
import { api, fmtBytes, RunSummary } from '../api'

function DataTable({ rows }: { rows: any[] }) {
  if (!rows.length) return <p className="muted">No rows.</p>
  const cols: string[] = []
  rows.forEach((r) => r && typeof r === 'object' && Object.keys(r).forEach((k) => !cols.includes(k) && cols.push(k)))
  return (
    <div className="table-scroll">
      <table className="table small data">
        <thead>
          <tr>
            {cols.map((c) => (
              <th key={c}>{c}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((r, i) => (
            <tr key={i}>
              {cols.map((c) => {
                const v = r?.[c]
                return (
                  <td key={c} className={v === null || v === undefined ? 'null' : ''}>
                    {v === null || v === undefined ? 'null' : typeof v === 'object' ? JSON.stringify(v) : String(v)}
                  </td>
                )
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

export default function Explorer({ runId, go }: { runId?: string; go: (r: string) => void }) {
  const [runs, setRuns] = useState<RunSummary[]>([])
  const [files, setFiles] = useState<{ path: string; size: number }[]>([])
  const [file, setFile] = useState('')
  const [rows, setRows] = useState<any[]>([])
  const [tab, setTab] = useState<'files' | 'sql' | 'trace'>('files')
  const [sql, setSql] = useState('')
  const [target, setTarget] = useState<'run' | 'duckdb'>('run')
  const [qres, setQres] = useState<any>(null)
  const [qerr, setQerr] = useState('')
  const [traceQ, setTraceQ] = useState('')
  const [trace, setTrace] = useState<any>(null)
  const [busy, setBusy] = useState(false)
  const run = runs.find((r) => r.id === runId)

  useEffect(() => {
    api.runs().then((rs) => {
      setRuns(rs)
      if (!runId && rs.length) go('explorer/' + rs[0].id)
    })
  }, [])
  useEffect(() => {
    if (!runId) return
    api.files(runId).then((f) => {
      setFiles(f)
      const first = f.find((x) => !x.path.endsWith('.avsc'))
      if (first) openFile(first.path)
      const datasets = [...new Set(f.map((x) => x.path.split('/')[0]))]
      setSql(datasets.length ? `SELECT * FROM "${datasets[0]}" LIMIT 100` : 'SELECT 42 AS answer')
    })
  }, [runId])

  const openFile = (p: string) => {
    if (!runId) return
    setFile(p)
    api.preview(runId, p, 100).then(setRows).catch((e) => setRows([{ error: e.message }]))
  }

  const runQuery = async () => {
    setBusy(true)
    setQerr('')
    try {
      setQres(await api.query({ target, run_id: runId, project_id: run?.project_id, sql, limit: 500 }))
    } catch (e: any) {
      setQerr(e.message)
      setQres(null)
    } finally {
      setBusy(false)
    }
  }

  const doTrace = async () => {
    if (!runId || !traceQ.trim()) return
    setBusy(true)
    try {
      setTrace(await api.trace(runId, traceQ.trim()))
    } catch (e: any) {
      setTrace({ error: e.message })
    } finally {
      setBusy(false)
    }
  }

  const datasets = [...new Set(files.map((f) => f.path.split('/')[0]))]

  return (
    <div className="page">
      <div className="row gap center">
        <h1>Data explorer</h1>
        <select value={runId || ''} onChange={(e) => go('explorer/' + e.target.value)}>
          {runs.map((r) => (
            <option key={r.id} value={r.id}>
              {r.id} · {r.project_name} · {r.status}
            </option>
          ))}
        </select>
      </div>
      <div className="tabs big">
        <button className={tab === 'files' ? 'active' : ''} onClick={() => setTab('files')}>
          Datasets & files
        </button>
        <button className={tab === 'sql' ? 'active' : ''} onClick={() => setTab('sql')}>
          SQL console
        </button>
        <button className={tab === 'trace' ? 'active' : ''} onClick={() => setTab('trace')}>
          Trace an ID
        </button>
      </div>

      {tab === 'files' && (
        <div className="explorer">
          <aside className="file-list">
            {files.length === 0 && <p className="muted small">This run wrote no files. Kafka, PostgreSQL and DuckDB data live in those systems (see Infrastructure for connection details).</p>}
            {datasets.map((d) => (
              <div key={d} className="dataset">
                <div className="pal-title">{d}</div>
                {files
                  .filter((f) => f.path.startsWith(d + '/'))
                  .map((f) => (
                    <div key={f.path} className={'file' + (file === f.path ? ' active' : '')} onClick={() => openFile(f.path)}>
                      <span>{f.path.split('/').slice(1).join('/')}</span>
                      <span className="muted small">{fmtBytes(f.size)}</span>
                      <a className="dl" href={`/api/runs/${runId}/download/${f.path}`} onClick={(e) => e.stopPropagation()} title="download">
                        ⤓
                      </a>
                    </div>
                  ))}
              </div>
            ))}
          </aside>
          <section className="preview">
            {file && (
              <div className="row gap center">
                <b>{file}</b>
                <span className="muted small">first {rows.length} records</span>
                <div className="spacer" />
                <a className="button small" href={`/api/runs/${runId}/download/${file}`}>
                  Download
                </a>
              </div>
            )}
            <DataTable rows={rows} />
          </section>
        </div>
      )}

      {tab === 'sql' && (
        <div className="card">
          <div className="row gap">
            <div className="seg">
              <button className={target === 'run' ? 'active' : ''} onClick={() => setTarget('run')}>
                this run's files
              </button>
              <button className={target === 'duckdb' ? 'active' : ''} onClick={() => setTarget('duckdb')}>
                DuckDB database
              </button>
            </div>
            <span className="muted small">
              {target === 'run' ? `Each dataset is a view: ${datasets.map((d) => `"${d}"`).join(', ') || 'none'}` : 'Tables written by DuckDB destinations. Try: SHOW TABLES'}
            </span>
          </div>
          <textarea
            className="code"
            rows={6}
            value={sql}
            onChange={(e) => setSql(e.target.value)}
            onKeyDown={(e) => {
              if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') runQuery()
            }}
          />
          <div className="row gap">
            <button className="primary" onClick={runQuery} disabled={busy}>
              Run query (Ctrl+Enter)
            </button>
            {qres?.truncated && <span className="muted small">showing the first 500 rows</span>}
          </div>
          {qerr && <div className="error-box">{qerr}</div>}
          {qres && <DataTable rows={qres.rows} />}
        </div>
      )}

      {tab === 'trace' && (
        <div className="card">
          <p className="muted small">
            Follow one customer, session, order or event through every dataset: paste a customer_id, session_id, order_id, event_id or correlation_id. Searches the
            run's JSON/CSV outputs and the records sampled at each component.
          </p>
          <div className="row gap">
            <input className="grow" placeholder="e.g. a customer_id or correlation_id" value={traceQ} onChange={(e) => setTraceQ(e.target.value)} onKeyDown={(e) => e.key === 'Enter' && doTrace()} />
            <button className="primary" onClick={doTrace} disabled={busy}>
              Trace
            </button>
          </div>
          {trace?.error && <div className="error-box">{trace.error}</div>}
          {trace?.matches && (
            <div className="trace">
              <p className="muted small">{trace.matches.length} matching records, ordered by event time</p>
              {trace.matches.map((m: any, i: number) => (
                <div key={i} className="trace-item">
                  <div className="trace-dot" />
                  <div>
                    <div className="small">
                      <b>{m.record.event_type || m.source}</b> <span className="muted">{m.record.event_time || m.record.created_at || ''} · {m.source}</span>
                    </div>
                    <pre>{JSON.stringify(m.record, null, 1)}</pre>
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>
      )}
    </div>
  )
}
