import { useEffect, useState } from 'react'
import Projects from './pages/Projects'
import Editor from './pages/Editor'
import Runs from './pages/Runs'
import Explorer from './pages/Explorer'
import Infra from './pages/Infra'
import { useLive } from './live'
import { fmtNum } from './api'

// Tiny hash router: #/projects, #/editor/<id>, #/runs, #/runs/<id>, #/explorer/<runId>, #/infra
function useRoute(): [string[], (r: string) => void] {
  const parse = () => (location.hash.replace(/^#\/?/, '') || 'projects').split('/')
  const [route, setRoute] = useState(parse())
  useEffect(() => {
    const on = () => setRoute(parse())
    window.addEventListener('hashchange', on)
    return () => window.removeEventListener('hashchange', on)
  }, [])
  return [route, (r: string) => (location.hash = '#/' + r)]
}

export default function App() {
  const [route, go] = useRoute()
  const live = useLive()
  const active = live.runs.filter((r) => ['running', 'paused', 'starting', 'stopping'].includes(r.status))
  const page = route[0]
  const lastProject = localStorage.getItem('datasim:lastProject')

  const nav = [
    { id: 'projects', label: 'Projects', to: 'projects' },
    { id: 'editor', label: 'Workflow editor', to: lastProject ? `editor/${lastProject}` : 'projects' },
    { id: 'runs', label: 'Runs & monitoring', to: 'runs' },
    { id: 'explorer', label: 'Data explorer', to: 'explorer' },
    { id: 'infra', label: 'Infrastructure', to: 'infra' },
  ]

  return (
    <div className="app">
      <header className="topbar">
        <div className="brand" onClick={() => go('projects')}>
          <span className="logo">
            <i />
            <i />
            <i />
          </span>
          DataSim
        </div>
        <nav>
          {nav.map((n) => (
            <a key={n.id} className={page === n.id ? 'active' : ''} href={'#/' + n.to}>
              {n.label}
            </a>
          ))}
        </nav>
        <div className="topstatus">
          {active.length > 0 && (
            <a className="pill running" href="#/runs">
              <span className="dot" /> {active.length} running · {fmtNum(active.reduce((a, r) => a + (r.events_per_sec || 0), 0))}/s
            </a>
          )}
          {live.system && (
            <span className="muted small">
              CPU {live.system.cpu.toFixed(0)}% · app {fmtNum(live.system.process_memory_mb)} MB
            </span>
          )}
          <span className={'conn ' + (live.connected ? 'ok' : 'bad')} title={live.connected ? 'Live connection' : 'Reconnecting…'} />
        </div>
      </header>
      <main>
        {page === 'projects' && <Projects go={go} />}
        {page === 'editor' && route[1] && <Editor key={route[1]} projectId={route[1]} go={go} />}
        {page === 'runs' && <Runs runId={route[1]} go={go} />}
        {page === 'explorer' && <Explorer runId={route[1]} go={go} />}
        {page === 'infra' && <Infra />}
      </main>
    </div>
  )
}
