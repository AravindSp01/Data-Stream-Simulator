import { useEffect, useState } from 'react'
import { api } from '../api'

export default function Infra() {
  const [st, setSt] = useState<any>(null)
  const [cfg, setCfg] = useState<any>(null)
  const [logs, setLogs] = useState<{ svc: string; lines: string[] } | null>(null)
  const [msg, setMsg] = useState('')
  const [busy, setBusy] = useState('')
  const [showCfg, setShowCfg] = useState(false)
  const pid = localStorage.getItem('datasim:lastProject') || undefined

  const load = () => api.infra(pid).then(setSt).catch((e) => setMsg(e.message))
  useEffect(() => {
    load()
    api.infraConfig().then(setCfg)
    const t = setInterval(load, 4000)
    return () => clearInterval(t)
  }, [])

  const act = async (svc: string, action: string) => {
    setBusy(svc + action)
    setMsg('')
    try {
      const r = await api.infraAction(svc, action)
      setMsg(r.message)
      setTimeout(load, 1500)
    } catch (e: any) {
      setMsg(e.message)
    } finally {
      setBusy('')
    }
  }

  const copy = (t: string) => {
    navigator.clipboard?.writeText(t)
    setMsg('Copied to clipboard')
  }

  return (
    <div className="page">
      <h1>Infrastructure</h1>
      <p className="muted">
        Local services the simulator streams into. Everything runs on your machine in Docker; copy the connection details to plug in Spark, Flink, dbt, Python or a BI
        tool. {st && !st.docker.available && 'The Docker socket is not mounted into the app, so start/stop is done with docker compose; status checks still work.'}
      </p>
      {msg && <div className="flash static">{msg}</div>}
      <div className="grid cards infra">
        {(st?.services || []).map((s: any) => (
          <div key={s.id} className="card">
            <div className="row gap center">
              <span className={'lamp big ' + (s.reachable ? 'running on' : 'failed')} />
              <div>
                <h3>{s.name}</h3>
                <span className="muted small">{s.role}</span>
              </div>
            </div>
            <div className="small">
              {s.reachable ? <span className="ok">● reachable</span> : <span className="bad">● not reachable</span>} · container: <code>{s.container || 'embedded'}</code> ·{' '}
              {s.container_state}
            </div>
            {s.container && (
              <div className="row gap">
                {s.id === 'postgres' && s.container_state === 'not created' && (
                  <button className="primary small" disabled={!s.can_create || !!busy} onClick={() => act(s.id, 'create')}>
                    Create & start
                  </button>
                )}
                <button className="small" disabled={!!busy} onClick={() => act(s.id, 'start')}>
                  Start
                </button>
                <button className="small" disabled={!!busy} onClick={() => act(s.id, 'stop')}>
                  Stop
                </button>
                <button className="small" disabled={!!busy} onClick={() => act(s.id, 'restart')}>
                  Restart
                </button>
                <button
                  className="small"
                  onClick={() =>
                    api
                      .infraLogs(s.id)
                      .then((lines) => setLogs({ svc: s.name, lines }))
                      .catch((e) => setMsg(e.message))
                  }
                >
                  Logs
                </button>
              </div>
            )}
            <table className="table small conn-table">
              <tbody>
                {Object.entries(s.connection).map(([k, v]) => (
                  <tr key={k}>
                    <td className="muted">{k}</td>
                    <td>
                      <code className="wrap">{String(v)}</code>
                    </td>
                    <td>
                      <button className="icon tiny" title="copy" onClick={() => copy(String(v))}>
                        ⧉
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ))}
      </div>

      <section className="card">
        <div className="row gap center">
          <h3>Connection settings</h3>
          <button className="small" onClick={() => setShowCfg(!showCfg)}>
            {showCfg ? 'Hide' : 'Edit'}
          </button>
        </div>
        <p className="muted small">App-wide addresses and credentials. Projects choose which destinations they use under ⚙ Settings → Destinations.</p>
        {showCfg && cfg && (
          <>
            <textarea className="code" rows={18} defaultValue={JSON.stringify(cfg, null, 2)} id="infra-cfg" />
            <button
              className="primary"
              onClick={async () => {
                try {
                  const v = JSON.parse((document.getElementById('infra-cfg') as HTMLTextAreaElement).value)
                  setCfg(await api.saveInfraConfig(v))
                  setMsg('Saved. Changes to PostgreSQL credentials apply when the container is (re)created.')
                  load()
                } catch (e: any) {
                  setMsg(e.message)
                }
              }}
            >
              Save
            </button>
          </>
        )}
      </section>

      {logs && (
        <div className="modal-back" onClick={() => setLogs(null)}>
          <div className="modal wide" onClick={(e) => e.stopPropagation()}>
            <h3>{logs.svc} · last 200 lines</h3>
            <pre className="logbox">{logs.lines.join('\n')}</pre>
            <div className="row end">
              <button onClick={() => setLogs(null)}>Close</button>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
