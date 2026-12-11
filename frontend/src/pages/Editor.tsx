import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  ReactFlow,
  ReactFlowProvider,
  Background,
  Controls,
  MiniMap,
  addEdge,
  applyEdgeChanges,
  applyNodeChanges,
  useReactFlow,
  Connection,
  EdgeChange,
  NodeChange,
  MarkerType,
} from '@xyflow/react'
import { Analysis, api, FieldInfo, FlowEdge, FlowNode, fmtDuration, fmtNum, Project, RunSummary, uid } from '../api'
import { CATEGORY_ORDER, KINDS, KIND_MAP, portsOf } from '../catalog'
import SimNode from '../components/SimNode'
import ConfigPanel from '../components/ConfigPanel'
import SettingsPanel from '../components/SettingsPanel'
import { useLive } from '../live'

const nodeTypes = { sim: SimNode }
type Graph = { nodes: FlowNode[]; edges: FlowEdge[] }

// --- nested composite graphs ------------------------------------------------
function getGraph(root: Graph, path: string[]): Graph {
  let g = root
  for (const id of path) {
    const n = g.nodes.find((x) => x.id === id)
    if (!n) return { nodes: [], edges: [] }
    g = { nodes: n.data.config.nodes || [], edges: n.data.config.edges || [] }
  }
  return g
}

function setGraph(root: Graph, path: string[], g: Graph): Graph {
  if (path.length === 0) return g
  const [head, ...rest] = path
  return {
    ...root,
    nodes: root.nodes.map((n) => {
      if (n.id !== head) return n
      const inner = { nodes: n.data.config.nodes || [], edges: n.data.config.edges || [] }
      const next = setGraph(inner, rest, g)
      return { ...n, data: { ...n.data, config: { ...n.data.config, nodes: next.nodes, edges: next.edges } } }
    }),
  }
}

const slug = (s: string) => s.toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_|_$/g, '') || 'out'

function clean(n: FlowNode): FlowNode {
  return { id: n.id, type: 'sim', position: n.position, data: { kind: n.data.kind, label: n.data.label, config: n.data.config } }
}

function cleanEdge(e: FlowEdge): FlowEdge {
  return { id: e.id, source: e.source, target: e.target, sourceHandle: e.sourceHandle || 'out', targetHandle: e.targetHandle || 'in' }
}

export default function Editor(props: { projectId: string; go: (r: string) => void }) {
  return (
    <ReactFlowProvider>
      <EditorInner {...props} />
    </ReactFlowProvider>
  )
}

function EditorInner({ projectId, go }: { projectId: string; go: (r: string) => void }) {
  const [project, setProject] = useState<Project | null>(null)
  const [path, setPath] = useState<string[]>([])
  const [dirty, setDirty] = useState(false)
  const [analysis, setAnalysis] = useState<Analysis | null>(null)
  const [selected, setSelected] = useState<string | null>(null)
  const [selectedEdge, setSelectedEdge] = useState<string | null>(null)
  const [showSettings, setShowSettings] = useState(false)
  const [bottom, setBottom] = useState<'problems' | 'monitor' | 'logs' | 'edge'>('problems')
  const [bottomOpen, setBottomOpen] = useState(true)
  const [runId, setRunId] = useState<string | null>(null)
  const [msg, setMsg] = useState('')
  const [library, setLibrary] = useState<any[]>([])
  const [modal, setModal] = useState<null | 'run' | 'versions' | 'warn'>(null)
  const [pendingOverrides, setPendingOverrides] = useState<any>({})
  const [paletteFilter, setPaletteFilter] = useState('')
  const rf = useReactFlow()
  const live = useLive()
  const prevCounts = useRef<Record<string, number>>({})
  const rates = useRef<Record<string, number>>({})
  const lastTick = useRef<number>(Date.now())

  useEffect(() => {
    api.project(projectId).then((p) => {
      setProject(p)
      localStorage.setItem('datasim:lastProject', p.id)
    }).catch((e) => setMsg(e.message))
    api.library().then(setLibrary).catch(() => {})
    // attach to the latest active run of this project, if any
    api.runs().then((rs) => {
      const r = rs.find((x) => x.project_id === projectId && ['running', 'paused', 'starting', 'stopping'].includes(x.status)) || rs.find((x) => x.project_id === projectId)
      if (r) setRunId(r.id)
    }).catch(() => {})
  }, [projectId])

  const root: Graph = project ? project.workflow : { nodes: [], edges: [] }
  const view = useMemo(() => getGraph(root, path), [project, path])

  const updateView = useCallback(
    (fn: (g: Graph) => Graph, markDirty = true) => {
      setProject((p) => {
        if (!p) return p
        const g = getGraph(p.workflow, path)
        const next = fn(g)
        return { ...p, workflow: setGraph(p.workflow, path, next) }
      })
      if (markDirty) setDirty(true)
    },
    [path],
  )

  // validation (debounced)
  useEffect(() => {
    if (!project) return
    const t = setTimeout(() => {
      api.validate({ ...project, workflow: { nodes: project.workflow.nodes.map(clean), edges: project.workflow.edges.map(cleanEdge) } })
        .then(setAnalysis)
        .catch(() => {})
    }, 450)
    return () => clearTimeout(t)
  }, [project])

  // --- live run state --------------------------------------------------------
  const run: RunSummary | undefined = live.runs.find((r) => r.id === runId)
  const [finalRun, setFinalRun] = useState<RunSummary | null>(null)
  useEffect(() => {
    if (!runId) return
    if (run) return
    api.run(runId).then(setFinalRun).catch(() => {})
  }, [runId, !!run, run?.status])
  const shownRun = run || finalRun
  const runActive = !!run && ['running', 'paused', 'starting', 'stopping'].includes(run.status)

  const prefix = path.length ? path.join('/') + '/' : ''
  const nodeMetrics = (id: string) => {
    const ns = shownRun?.nodes || {}
    const full = prefix + id
    if (ns[full]) return { in: ns[full].records_in, out: ns[full].records_out, errors: ns[full].errors, status: ns[full].status }
    const kids = Object.entries(ns).filter(([k]) => k.startsWith(full + '/'))
    if (!kids.length) return null
    return {
      in: Math.max(...kids.map(([, v]) => v.records_in)),
      out: kids.reduce((a, [, v]) => a + v.records_out, 0),
      errors: kids.reduce((a, [, v]) => a + v.errors, 0),
      status: kids.some(([, v]) => v.status === 'running') ? 'running' : kids.some(([, v]) => v.status === 'failed') ? 'failed' : 'done',
    }
  }
  const edgeCount = (id: string) => {
    const es = shownRun?.edges || {}
    const full = prefix + id
    if (es[full] !== undefined) return es[full]
    let s = 0
    let found = false
    for (const [k, v] of Object.entries(es)) {
      if (k.startsWith(full + '#')) {
        s += v
        found = true
      }
    }
    return found ? s : undefined
  }

  // compute rates / activity once per live tick
  const activity = useMemo(() => {
    const now = Date.now()
    const dt = Math.max((now - lastTick.current) / 1000, 0.2)
    lastTick.current = now
    const act: Record<string, boolean> = {}
    for (const n of view.nodes) {
      const m = nodeMetrics(n.id)
      const key = 'n:' + n.id
      const total = m ? m.out + m.in : 0
      const prev = prevCounts.current[key] ?? total
      const delta = total - prev
      act[key] = runActive && delta > 0
      rates.current[key] = runActive ? Math.max(0, ((m?.out || 0) - (prevCounts.current['o:' + n.id] ?? m?.out ?? 0)) / dt) : 0
      prevCounts.current[key] = total
      prevCounts.current['o:' + n.id] = m?.out || 0
    }
    for (const e of view.edges) {
      const c = edgeCount(e.id) || 0
      const key = 'e:' + e.id
      act[key] = runActive && c > (prevCounts.current[key] ?? c)
      prevCounts.current[key] = c
    }
    return act
  }, [shownRun, view])

  const issuesByNode = useMemo(() => {
    const m: Record<string, any[]> = {}
    for (const i of analysis?.issues || []) {
      if (!i.node) continue
      const local = i.node.startsWith(prefix) ? i.node.slice(prefix.length).split('/')[0] : null
      if (local) (m[local] ||= []).push(i)
    }
    return m
  }, [analysis, prefix])

  const displayNodes = view.nodes.map((n) => {
    const m = nodeMetrics(n.id)
    return {
      ...n,
      type: 'sim',
      data: {
        ...n.data,
        live: m ? { ...m, active: activity['n:' + n.id], rate: rates.current['n:' + n.id] || 0 } : undefined,
        issues: issuesByNode[n.id],
        estimate: analysis?.estimate?.per_node?.[prefix + n.id],
      },
    }
  })
  const displayEdges = view.edges.map((e) => {
    const c = edgeCount(e.id)
    const on = activity['e:' + e.id]
    return {
      ...e,
      animated: on,
      className: on ? 'flowing' : '',
      label: c !== undefined ? fmtNum(c) : undefined,
      markerEnd: { type: MarkerType.ArrowClosed, width: 14, height: 14 },
    }
  })

  // --- canvas events ---------------------------------------------------------
  // React Flow keeps measurements and selection on the node objects; they are
  // stripped (clean) before saving or validating.
  const onNodesChange = useCallback(
    (changes: NodeChange[]) => {
      const meaningful = changes.some((c) => (c.type === 'position' && (c as any).dragging === false) || c.type === 'remove' || c.type === 'add')
      for (const c of changes) {
        if (c.type === 'select' && c.selected) setSelected(c.id)
        if (c.type === 'remove') setSelected((s) => (s === c.id ? null : s))
      }
      updateView((g) => {
        const nodes = applyNodeChanges(changes as any, g.nodes as any) as FlowNode[]
        const removed = new Set(changes.filter((c) => c.type === 'remove').map((c: any) => c.id))
        return { nodes, edges: removed.size ? g.edges.filter((e) => !removed.has(e.source) && !removed.has(e.target)) : g.edges }
      }, meaningful)
    },
    [updateView],
  )
  const onEdgesChange = useCallback(
    (changes: EdgeChange[]) => {
      for (const c of changes)
        if (c.type === 'select' && c.selected) {
          setSelectedEdge(c.id)
          setBottom('edge')
          setBottomOpen(true)
        }
      updateView((g) => ({ ...g, edges: applyEdgeChanges(changes as any, g.edges as any) as FlowEdge[] }), changes.some((c) => c.type === 'remove'))
    },
    [updateView],
  )
  const onConnect = useCallback(
    (c: Connection) => {
      if (c.source === c.target) return
      updateView((g) => ({
        ...g,
        edges: addEdge({ ...c, id: uid('e'), sourceHandle: c.sourceHandle || 'out', targetHandle: c.targetHandle || 'in' }, g.edges as any) as FlowEdge[],
      }))
    },
    [updateView],
  )

  const addNodeAt = (kind: string, pos: { x: number; y: number }, preset?: any) => {
    const def = KIND_MAP[kind]
    const id = uid(kind.split('_')[0])
    const n: FlowNode = preset
      ? { id, type: 'sim', position: pos, data: structuredClone(preset.data) }
      : { id, type: 'sim', position: pos, data: { kind, label: def.title, config: def.defaults() } }
    updateView((g) => ({ ...g, nodes: [...g.nodes, n] }))
    setSelected(id)
  }

  const onDrop = (ev: React.DragEvent) => {
    ev.preventDefault()
    const kind = ev.dataTransfer.getData('application/datasim-kind')
    const lib = ev.dataTransfer.getData('application/datasim-lib')
    const pos = rf.screenToFlowPosition({ x: ev.clientX, y: ev.clientY })
    if (lib) {
      const item = library.find((l) => l.id === lib)
      if (item) addNodeAt(item.node.data.kind, pos, item.node)
    } else if (kind) addNodeAt(kind, pos)
  }

  // --- actions ------------------------------------------------------------------
  const save = async (note?: string): Promise<Project | null> => {
    if (!project) return null
    try {
      const p = await api.saveProject({ ...project, workflow: { nodes: project.workflow.nodes.map(clean), edges: project.workflow.edges.map(cleanEdge) } })
      setProject((cur) => (cur ? { ...cur, version: p.version, updated_at: p.updated_at } : p))
      setDirty(false)
      flash(`Saved version ${p.version}${note ? ' · ' + note : ''}`)
      return p
    } catch (e: any) {
      flash('Save failed: ' + e.message)
      return null
    }
  }

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key === 's') {
        e.preventDefault()
        save()
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  })

  const flash = (m: string) => {
    setMsg(m)
    setTimeout(() => setMsg((x) => (x === m ? '' : x)), 4000)
  }

  const startRun = async (overrides: any = {}, force = false) => {
    if (!project) return
    if (analysis && !analysis.ok) {
      setBottom('problems')
      setBottomOpen(true)
      flash('Fix the errors listed under Problems first')
      return
    }
    if (!force && analysis?.estimate.warnings.length) {
      setPendingOverrides(overrides)
      setModal('warn')
      return
    }
    const p = dirty ? await save('before run') : project
    if (!p) return
    try {
      const r = await api.startRun(project.id, overrides)
      setRunId(r.id)
      setFinalRun(null)
      setBottom('monitor')
      setBottomOpen(true)
      prevCounts.current = {}
      flash('Run started: ' + r.id)
    } catch (e: any) {
      flash('Could not start: ' + e.message)
    }
  }

  const groupSelected = () => {
    const selIds = new Set(view.nodes.filter((n) => (n as any).selected).map((n) => n.id))
    if (selIds.size < 2) {
      flash('Select two or more components (shift-click or drag a box) to group them')
      return
    }
    const compId = uid('comp')
    updateView((g) => {
      const inner = g.nodes.filter((n) => selIds.has(n.id))
      const minX = Math.min(...inner.map((n) => n.position.x))
      const minY = Math.min(...inner.map((n) => n.position.y))
      const innerEdges = g.edges.filter((e) => selIds.has(e.source) && selIds.has(e.target))
      const incoming = g.edges.filter((e) => !selIds.has(e.source) && selIds.has(e.target))
      const outgoing = g.edges.filter((e) => selIds.has(e.source) && !selIds.has(e.target))
      const inputs = [...new Set(incoming.map((e) => e.target))].map((t) => ({ target: t }))
      const outputs: any[] = []
      const rewiredOut = outgoing.map((e) => {
        const src = inner.find((n) => n.id === e.source)!
        let port = slug(`${src.data.label}_${e.sourceHandle || 'out'}`)
        if (!outputs.some((o) => o.source === e.source && o.handle === (e.sourceHandle || 'out'))) {
          while (outputs.some((o) => o.port === port)) port += '_'
          outputs.push({ port, source: e.source, handle: e.sourceHandle || 'out' })
        } else port = outputs.find((o) => o.source === e.source && o.handle === (e.sourceHandle || 'out')).port
        return { ...e, id: uid('e'), source: compId, sourceHandle: port }
      })
      const rewiredIn = [...new Map(incoming.map((e) => [e.source + '|' + (e.sourceHandle || 'out'), e])).values()].map((e) => ({
        ...e,
        id: uid('e'),
        target: compId,
        targetHandle: 'in',
      }))
      const comp: FlowNode = {
        id: compId,
        type: 'sim',
        position: { x: minX, y: minY },
        data: {
          kind: 'composite',
          label: 'Composite component',
          config: {
            nodes: inner.map((n) => clean({ ...n, position: { x: n.position.x - minX + 40, y: n.position.y - minY + 40 } })),
            edges: innerEdges.map(cleanEdge),
            inputs,
            outputs,
          },
        },
      }
      return {
        nodes: [...g.nodes.filter((n) => !selIds.has(n.id)), comp],
        edges: [...g.edges.filter((e) => !selIds.has(e.source) && !selIds.has(e.target)), ...rewiredIn, ...rewiredOut].map(cleanEdge),
      }
    })
    setSelected(compId)
    flash('Grouped into a composite component (double-click to open)')
  }

  const ungroup = (id: string) => {
    updateView((g) => {
      const comp = g.nodes.find((n) => n.id === id)
      if (!comp || comp.data.kind !== 'composite') return g
      const c = comp.data.config
      const taken = new Set(g.nodes.map((n) => n.id))
      const ren: Record<string, string> = {}
      for (const n of c.nodes || []) ren[n.id] = taken.has(n.id) ? uid(n.data.kind) : n.id
      const inner = (c.nodes || []).map((n: FlowNode) => ({ ...n, id: ren[n.id], position: { x: n.position.x + comp.position.x, y: n.position.y + comp.position.y } }))
      const innerEdges = (c.edges || []).map((e: FlowEdge) => ({ ...e, id: uid('e'), source: ren[e.source], target: ren[e.target] }))
      const newEdges: FlowEdge[] = []
      for (const e of g.edges) {
        if (e.target === id) for (const i of c.inputs || []) newEdges.push({ ...e, id: uid('e'), target: ren[i.target], targetHandle: 'in' })
        else if (e.source === id) {
          const o = (c.outputs || []).find((o: any) => o.port === e.sourceHandle)
          if (o) newEdges.push({ ...e, id: uid('e'), source: ren[o.source], sourceHandle: o.handle })
        } else newEdges.push(e)
      }
      return { nodes: [...g.nodes.filter((n) => n.id !== id), ...inner], edges: [...newEdges, ...innerEdges] }
    })
  }

  const saveToLibrary = async (n: FlowNode) => {
    const name = prompt('Name for this reusable component', n.data.label)
    if (!name) return
    const item = await api.saveLibrary({ id: '', name, description: KIND_MAP[n.data.kind]?.title || '', category: KIND_MAP[n.data.kind]?.category || 'Composite', node: { data: { ...n.data, label: name } } })
    setLibrary((l) => [...l, item])
    flash(`"${name}" saved to your component library`)
  }

  // --- derived data for the config panel --------------------------------------
  const selNode = view.nodes.find((n) => n.id === selected) || null
  const upstreamFields: FieldInfo[] = useMemo(() => {
    if (!selNode || !analysis) return []
    const ins = view.edges.filter((e) => e.target === selNode.id)
    const out: FieldInfo[] = []
    for (const e of ins) {
      const src = view.nodes.find((n) => n.id === e.source)
      let key = prefix + e.source
      if (src?.data.kind === 'composite') {
        const o = (src.data.config.outputs || []).find((o: any) => o.port === e.sourceHandle)
        if (o) key = prefix + e.source + '/' + o.source
      }
      for (const f of analysis.schemas[key] || []) if (!out.some((x) => x.name === f.name)) out.push(f)
    }
    return out
  }, [selNode?.id, analysis, view])
  const entityNodes = useMemo(() => {
    const all: { id: string; label: string }[] = []
    const walk = (g: Graph, pre: string) => {
      for (const n of g.nodes) {
        if (n.data.kind === 'entity') all.push({ id: n.id, label: (pre ? pre + ' › ' : '') + n.data.label })
      }
    }
    walk(view, '')
    return all
  }, [view])

  if (!project) return <div className="page">{msg || 'Loading…'}</div>

  const errors = (analysis?.issues || []).filter((i) => i.level === 'error')
  const warnings = (analysis?.issues || []).filter((i) => i.level === 'warning')
  const breadcrumb = [{ id: '', label: project.name }, ...path.map((id, i) => ({ id, label: getGraph(root, path.slice(0, i)).nodes.find((n) => n.id === id)?.data.label || id }))]

  return (
    <div className="editor">
      <div className="toolbar">
        <input className="project-name" value={project.name} onChange={(e) => (setProject({ ...project, name: e.target.value }), setDirty(true))} />
        <span className="muted small">v{project.version}{dirty ? ' · unsaved' : ''}</span>
        <button onClick={() => save()} className={dirty ? 'primary-outline' : ''}>
          Save
        </button>
        <button onClick={() => setShowSettings((s) => !s)} className={showSettings ? 'active' : ''}>
          ⚙ Settings
        </button>
        <button onClick={() => setModal('versions')}>Versions</button>
        <a className="button" href={`/api/projects/${project.id}/export`}>
          Export
        </a>
        <span className="sep" />
        <button onClick={groupSelected} title="Group the selected components into one reusable composite component">
          Group
        </button>
        {selNode?.data.kind === 'composite' && <button onClick={() => ungroup(selNode.id)}>Ungroup</button>}
        <span className="sep" />
        <button className={'validity ' + (errors.length ? 'bad' : warnings.length ? 'warn' : 'ok')} onClick={() => (setBottom('problems'), setBottomOpen(true))}>
          {errors.length ? `✕ ${errors.length} error${errors.length > 1 ? 's' : ''}` : warnings.length ? `! ${warnings.length} warning${warnings.length > 1 ? 's' : ''}` : '✓ valid'}
        </button>
        <span className="muted small">
          ≈ {fmtNum(analysis?.estimate.total_generated)} records
          {project.settings.execution_mode === 'continuous' && analysis?.estimate.per_second ? ` + ${fmtNum(analysis.estimate.per_second)}/s live` : ''}
        </span>
        <div className="spacer" />
        {runActive ? (
          <>
            {run!.status === 'paused' ? (
              <button className="primary" onClick={() => api.resume(run!.id)}>
                ▶ Resume
              </button>
            ) : (
              <button onClick={() => api.pause(run!.id)}>❚❚ Pause</button>
            )}
            <button className="danger" onClick={() => api.stop(run!.id)}>
              ■ Stop
            </button>
          </>
        ) : null}
        <button className="primary" onClick={() => startRun()}>
          ▶ Run
        </button>
        <button onClick={() => setModal('run')} title="Run with different volumes / limits">
          ▾
        </button>
      </div>
      {msg && <div className="flash">{msg}</div>}

      <div className="editor-body">
        <aside className="palette">
          <input className="search" placeholder="Search components…" value={paletteFilter} onChange={(e) => setPaletteFilter(e.target.value)} />
          {CATEGORY_ORDER.map((cat) => {
            const items = KINDS.filter((k) => k.category === cat && (k.title + k.description).toLowerCase().includes(paletteFilter.toLowerCase()))
            if (!items.length) return null
            return (
              <div key={cat} className="pal-group">
                <div className="pal-title">{cat}</div>
                {items.map((k) => (
                  <div
                    key={k.kind}
                    className="pal-item"
                    draggable
                    onDragStart={(e) => e.dataTransfer.setData('application/datasim-kind', k.kind)}
                    onDoubleClick={() => addNodeAt(k.kind, rf.screenToFlowPosition({ x: window.innerWidth / 2, y: window.innerHeight / 2 }))}
                    title={k.description}
                  >
                    <span className="sim-icon" style={{ background: k.color }}>
                      {k.icon}
                    </span>
                    {k.title}
                  </div>
                ))}
              </div>
            )
          })}
          <div className="pal-group">
            <div className="pal-title">My components</div>
            {library.length === 0 && <div className="muted small pad">Select a component and use "Save to library" to reuse it in any project.</div>}
            {library
              .filter((l) => l.name.toLowerCase().includes(paletteFilter.toLowerCase()))
              .map((l) => (
                <div key={l.id} className="pal-item" draggable onDragStart={(e) => e.dataTransfer.setData('application/datasim-lib', l.id)} title={l.description}>
                  <span className="sim-icon" style={{ background: KIND_MAP[l.node.data.kind]?.color || '#64748b' }}>
                    {KIND_MAP[l.node.data.kind]?.icon || '▣'}
                  </span>
                  <span style={{ flex: 1 }}>{l.name}</span>
                  <button
                    className="icon tiny"
                    onClick={async () => {
                      if (confirm(`Remove "${l.name}" from your library?`)) {
                        await api.deleteLibrary(l.id)
                        setLibrary((x) => x.filter((y) => y.id !== l.id))
                      }
                    }}
                  >
                    ×
                  </button>
                </div>
              ))}
          </div>
          <div className="muted small pad">Drag onto the canvas, or double-click to add. Connect outputs (right) to inputs (left).</div>
        </aside>

        <section className="canvas-wrap" onDrop={onDrop} onDragOver={(e) => e.preventDefault()}>
          {path.length > 0 && (
            <div className="breadcrumb">
              {breadcrumb.map((b, i) => (
                <span key={i}>
                  {i > 0 && ' › '}
                  <a onClick={() => setPath(path.slice(0, i))}>{b.label}</a>
                </span>
              ))}
              <em className="muted small"> — editing inside a composite component</em>
            </div>
          )}
          <ReactFlow
            nodes={displayNodes as any}
            edges={displayEdges as any}
            nodeTypes={nodeTypes}
            onNodesChange={onNodesChange}
            onEdgesChange={onEdgesChange}
            onConnect={onConnect}
            onNodeClick={(_, n) => (setSelected(n.id), setSelectedEdge(null))}
            onNodeDoubleClick={(_, n) => {
              if ((n.data as any).kind === 'composite') {
                setPath([...path, n.id])
                setSelected(null)
              }
            }}
            onPaneClick={() => (setSelected(null), setSelectedEdge(null))}
            deleteKeyCode={['Delete', 'Backspace']}
            multiSelectionKeyCode={['Shift', 'Meta', 'Control']}
            fitView
            minZoom={0.1}
            maxZoom={2}
            proOptions={{ hideAttribution: true }}
          >
            <Background gap={22} size={1} color="#273449" />
            <Controls />
            <MiniMap pannable zoomable nodeColor={(n: any) => KIND_MAP[n.data?.kind]?.color || '#64748b'} maskColor="rgba(10,15,25,0.7)" />
          </ReactFlow>
          {view.nodes.length === 0 && (
            <div className="empty-canvas">
              <h3>Start building</h3>
              <p className="muted">Drag an Entity generator onto the canvas, add Event generators below it, and finish with a destination (Kafka, file, database).</p>
            </div>
          )}
        </section>

        {showSettings ? (
          <aside className="side">
            <SettingsPanel settings={project.settings} onChange={(s) => (setProject({ ...project, settings: s }), setDirty(true))} onClose={() => setShowSettings(false)} />
          </aside>
        ) : selNode ? (
          <aside className="side">
            <ConfigPanel
              key={selNode.id}
              node={selNode}
              analysis={analysis}
              upstreamFields={upstreamFields}
              entityNodes={entityNodes}
              runId={runId}
              onChange={(patch) =>
                updateView((g) => ({
                  ...g,
                  nodes: g.nodes.map((n) =>
                    n.id === selNode.id ? { ...n, data: { ...n.data, ...(patch.label !== undefined ? { label: patch.label } : {}), ...(patch.config !== undefined ? { config: patch.config } : {}) } } : n,
                  ),
                }))
              }
              onDelete={() => {
                updateView((g) => ({ nodes: g.nodes.filter((n) => n.id !== selNode.id), edges: g.edges.filter((e) => e.source !== selNode.id && e.target !== selNode.id) }))
                setSelected(null)
              }}
              onSaveToLibrary={() => saveToLibrary(selNode)}
              onOpenComposite={() => (setPath([...path, selNode.id]), setSelected(null))}
            />
          </aside>
        ) : null}
      </div>

      <BottomPanel
        open={bottomOpen}
        setOpen={setBottomOpen}
        tab={bottom}
        setTab={setBottom}
        analysis={analysis}
        run={shownRun || null}
        runActive={runActive}
        live={live}
        selectedEdge={selectedEdge ? prefix + selectedEdge : null}
        view={view}
        onFocusNode={(id) => {
          const local = id.startsWith(prefix) ? id.slice(prefix.length).split('/')[0] : null
          if (local) {
            setSelected(local)
            const n = view.nodes.find((x) => x.id === local)
            if (n) rf.setCenter(n.position.x + 100, n.position.y + 50, { zoom: 1, duration: 400 })
          }
        }}
        go={go}
      />

      {modal === 'run' && <RunModal settings={project.settings} onClose={() => setModal(null)} onRun={(o) => (setModal(null), startRun(o))} />}
      {modal === 'warn' && (
        <div className="modal-back" onClick={() => setModal(null)}>
          <div className="modal" onClick={(e) => e.stopPropagation()}>
            <h3>This run is large</h3>
            {analysis?.estimate.warnings.map((w, i) => (
              <p key={i}>{w}</p>
            ))}
            <p className="muted small">Machine: CPU and memory use scale with the volume. You can run it anyway; nothing is reduced automatically.</p>
            <div className="row gap end">
              <button onClick={() => setModal(null)}>Cancel</button>
              <button className="primary" onClick={() => (setModal(null), startRun(pendingOverrides, true))}>
                Run anyway
              </button>
            </div>
          </div>
        </div>
      )}
      {modal === 'versions' && (
        <VersionsModal
          projectId={project.id}
          onClose={() => setModal(null)}
          onRestore={(p) => {
            setProject(p)
            setPath([])
            setDirty(false)
            setModal(null)
            flash(`Restored · now version ${p.version}`)
          }}
        />
      )}
    </div>
  )
}

// ---------------------------------------------------------------------------

function Sparkline({ values }: { values: number[] }) {
  if (values.length < 2) return <svg className="spark" />
  const max = Math.max(...values, 1)
  const w = 220
  const h = 40
  const pts = values.map((v, i) => `${(i / (values.length - 1)) * w},${h - (v / max) * (h - 4) - 2}`).join(' ')
  return (
    <svg className="spark" viewBox={`0 0 ${w} ${h}`} preserveAspectRatio="none">
      <polyline points={pts} fill="none" stroke="var(--accent-2)" strokeWidth="2" />
    </svg>
  )
}

function BottomPanel(p: {
  open: boolean
  setOpen: (b: boolean) => void
  tab: string
  setTab: (t: any) => void
  analysis: Analysis | null
  run: RunSummary | null
  runActive: boolean
  live: any
  selectedEdge: string | null
  view: Graph
  onFocusNode: (id: string) => void
  go: (r: string) => void
}) {
  const [history, setHistory] = useState<number[]>([])
  const [edgeRows, setEdgeRows] = useState<any[]>([])
  const [logs, setLogs] = useState<any[]>([])
  useEffect(() => {
    if (p.run && p.runActive) setHistory((h) => [...h.slice(-80), p.run!.events_per_sec || 0])
  }, [p.run])
  useEffect(() => {
    if (p.tab !== 'edge' || !p.selectedEdge || !p.run) return
    let stop = false
    const load = async () => {
      const es = p.run?.edges || {}
      const id = es[p.selectedEdge!] !== undefined ? p.selectedEdge! : Object.keys(es).find((k) => k.startsWith(p.selectedEdge + '#')) || p.selectedEdge!
      api.samples(p.run!.id, { edge: id }).then((r) => !stop && setEdgeRows(r)).catch(() => {})
    }
    load()
    const t = setInterval(load, 1500)
    return () => {
      stop = true
      clearInterval(t)
    }
  }, [p.tab, p.selectedEdge, p.run?.id])
  useEffect(() => {
    if (p.tab !== 'logs' || !p.run) return
    if (p.run.recent_logs) setLogs([...p.run.recent_logs].reverse())
    else api.logs(p.run.id).then(setLogs).catch(() => {})
  }, [p.tab, p.run])

  const issues = p.analysis?.issues || []
  const r = p.run
  const activeComponents = r?.nodes ? Object.values(r.nodes).filter((n) => n.status === 'running').length : 0
  return (
    <div className={'bottom ' + (p.open ? 'open' : 'closed')}>
      <div className="bottom-tabs">
        {[
          ['problems', `Problems (${issues.length})`],
          ['monitor', 'Monitor'],
          ['logs', 'Logs'],
          ['edge', 'Connection inspector'],
        ].map(([k, l]) => (
          <button key={k} className={p.tab === k ? 'active' : ''} onClick={() => (p.setTab(k), p.setOpen(true))}>
            {l}
          </button>
        ))}
        <div className="spacer" />
        {r && (
          <span className={'pill ' + r.status}>
            <span className="dot" /> {r.status} · {r.id}
          </span>
        )}
        {r && (
          <button className="small" onClick={() => p.go('explorer/' + r.id)}>
            Explore data →
          </button>
        )}
        <button className="icon" onClick={() => p.setOpen(!p.open)}>
          {p.open ? '▾' : '▴'}
        </button>
      </div>
      {p.open && (
        <div className="bottom-body">
          {p.tab === 'problems' && (
            <div className="problems">
              {issues.length === 0 && <p className="muted">No problems. The workflow is valid.</p>}
              {issues.map((i, k) => (
                <div key={k} className={'issue ' + i.level} onClick={() => i.node && p.onFocusNode(i.node)}>
                  <b>{i.level === 'error' ? '✕' : '!'}</b> {i.message}
                </div>
              ))}
              {p.analysis?.estimate.warnings.map((w, k) => (
                <div key={'w' + k} className="issue warning">
                  <b>⚑</b> {w}
                </div>
              ))}
            </div>
          )}
          {p.tab === 'monitor' &&
            (r ? (
              <div className="monitor">
                <div className="kpis">
                  <div className="kpi">
                    <span>Generated</span>
                    <b>{fmtNum(r.generated)}</b>
                  </div>
                  <div className="kpi">
                    <span>Events / sec</span>
                    <b>{fmtNum(r.events_per_sec || 0)}</b>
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
                    <span>Active components</span>
                    <b>{activeComponents}</b>
                  </div>
                  <div className="kpi">
                    <span>Elapsed</span>
                    <b>{fmtDuration(r.elapsed_secs)}</b>
                  </div>
                  <div className="kpi">
                    <span>CPU / app memory</span>
                    <b>
                      {p.live.system ? `${p.live.system.cpu.toFixed(0)}% / ${fmtNum(p.live.system.process_memory_mb)} MB` : '—'}
                    </b>
                  </div>
                  <div className="kpi wide">
                    <span>Throughput</span>
                    <Sparkline values={history} />
                  </div>
                </div>
                <table className="table small">
                  <thead>
                    <tr>
                      <th>component</th>
                      <th>kind</th>
                      <th>in</th>
                      <th>out</th>
                      <th>errors</th>
                      <th>status</th>
                    </tr>
                  </thead>
                  <tbody>
                    {Object.entries(r.nodes || {})
                      .sort((a, b) => a[1].label.localeCompare(b[1].label))
                      .map(([id, n]) => (
                        <tr key={id} onClick={() => p.onFocusNode(id)}>
                          <td>{n.label}</td>
                          <td className="muted">{n.kind}</td>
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
              </div>
            ) : (
              <p className="muted">Press ▶ Run to start a simulation. Components light up as data flows through them.</p>
            ))}
          {p.tab === 'logs' && (
            <div className="logs">
              {!r && <p className="muted">No run yet.</p>}
              {logs.map((l, i) => (
                <div key={i} className={'log ' + l.level}>
                  <span className="muted">{l.ts?.slice(11, 19)}</span> <b>{l.level}</b> {l.node ? <code>{r?.nodes?.[l.node]?.label || l.node}</code> : null} {l.message}
                </div>
              ))}
            </div>
          )}
          {p.tab === 'edge' && (
            <div className="samples grid2">
              {!p.selectedEdge && <p className="muted">Click a connection on the canvas to see the records flowing through it.</p>}
              {p.selectedEdge && !r && <p className="muted">Run the workflow to inspect records on this connection.</p>}
              {p.selectedEdge && r && edgeRows.length === 0 && <p className="muted">No records on this connection yet.</p>}
              {edgeRows.map((row, i) => (
                <pre key={i}>{JSON.stringify(row, null, 1)}</pre>
              ))}
            </div>
          )}
        </div>
      )}
    </div>
  )
}

function RunModal({ settings, onClose, onRun }: { settings: any; onClose: () => void; onRun: (o: any) => void }) {
  const [o, setO] = useState<any>({
    users: settings.users,
    execution_mode: settings.execution_mode || 'batch',
    max_records: settings.limits?.max_records ?? '',
    max_events_per_sec: settings.limits?.max_events_per_sec ?? '',
    max_duration_secs: settings.limits?.max_duration_secs ?? '',
    seed: settings.seed ?? '',
    faults_enabled: !!settings.faults?.enabled,
  })
  const num = (k: string) => (
    <input type="number" value={o[k]} onChange={(e) => setO({ ...o, [k]: e.target.value })} placeholder="—" />
  )
  return (
    <div className="modal-back" onClick={onClose}>
      <div className="modal" onClick={(e) => e.stopPropagation()}>
        <h3>Run with overrides</h3>
        <p className="muted small">Run another simulation of the same workflow with a different volume or limits. Runs can execute side by side.</p>
        <label className="form-row">
          <span>Users</span>
          {num('users')}
        </label>
        <label className="form-row">
          <span>Execution mode</span>
          <select value={o.execution_mode} onChange={(e) => setO({ ...o, execution_mode: e.target.value })}>
            <option value="batch">batch</option>
            <option value="continuous">continuous</option>
          </select>
        </label>
        <label className="form-row">
          <span>Max records</span>
          {num('max_records')}
        </label>
        <label className="form-row">
          <span>Max events / sec</span>
          {num('max_events_per_sec')}
        </label>
        <label className="form-row">
          <span>Max duration (s)</span>
          {num('max_duration_secs')}
        </label>
        <label className="form-row">
          <span>Seed</span>
          {num('seed')}
        </label>
        <label className="check">
          <input type="checkbox" checked={o.faults_enabled} onChange={(e) => setO({ ...o, faults_enabled: e.target.checked })} /> inject data-quality faults
        </label>
        <div className="row gap end">
          <button onClick={onClose}>Cancel</button>
          <button
            className="primary"
            onClick={() => {
              const n = (v: any) => (v === '' || v === null ? 0 : Number(v))
              onRun({
                users: n(o.users),
                execution_mode: o.execution_mode,
                max_records: n(o.max_records),
                max_events_per_sec: n(o.max_events_per_sec),
                max_duration_secs: n(o.max_duration_secs),
                seed: o.seed === '' ? undefined : Number(o.seed),
                faults_enabled: o.faults_enabled,
              })
            }}
          >
            ▶ Run
          </button>
        </div>
      </div>
    </div>
  )
}

function VersionsModal({ projectId, onClose, onRestore }: { projectId: string; onClose: () => void; onRestore: (p: Project) => void }) {
  const [versions, setVersions] = useState<any[]>([])
  useEffect(() => {
    api.versions(projectId).then(setVersions).catch(() => {})
  }, [projectId])
  return (
    <div className="modal-back" onClick={onClose}>
      <div className="modal wide" onClick={(e) => e.stopPropagation()}>
        <h3>Versions</h3>
        <p className="muted small">Every save is kept. Restoring creates a new version from an old one; every run also keeps its own snapshot.</p>
        <div className="versions">
          {versions.map((v) => (
            <div key={v.version} className="row gap version-row">
              <b>v{v.version}</b>
              <span className="muted small">{new Date(v.saved_at).toLocaleString()}</span>
              <span className="muted small">{v.nodes} components</span>
              <span className="small">{v.note}</span>
              <div className="spacer" />
              <button className="small" onClick={async () => onRestore(await api.restoreVersion(projectId, v.version))}>
                Restore
              </button>
            </div>
          ))}
        </div>
        <div className="row end">
          <button onClick={onClose}>Close</button>
        </div>
      </div>
    </div>
  )
}

void portsOf
