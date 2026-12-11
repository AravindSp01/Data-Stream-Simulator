import { memo } from 'react'
import { Handle, Position, NodeProps } from '@xyflow/react'
import { KIND_MAP, portsOf, SOURCE_KINDS } from '../catalog'
import { fmtNum } from '../api'

export interface NodeLive {
  in: number
  out: number
  errors: number
  status: string
  active: boolean
  rate: number
}

function SimNodeImpl({ data, selected }: NodeProps) {
  const d = data as any
  const def = KIND_MAP[d.kind] || KIND_MAP['note']
  const live: NodeLive | undefined = d.live
  const issues: { level: string; message: string }[] = d.issues || []
  const err = issues.some((i) => i.level === 'error')
  const warn = !err && issues.length > 0
  const ports = portsOf(d.kind, d.config)
  const hasInput = !SOURCE_KINDS.includes(d.kind)
  const est = d.estimate as number | undefined

  if (d.kind === 'note') {
    return (
      <div className={'sim-note' + (selected ? ' selected' : '')}>
        <div className="note-text">{d.config?.text || d.label}</div>
      </div>
    )
  }

  const subtitle = (() => {
    const c = d.config || {}
    switch (d.kind) {
      case 'entity':
        return c.count != null ? `${fmtNum(c.count)} ${c.entity || 'records'}` : `${c.users_multiplier ?? 1}× users`
      case 'event':
        return `${c.event_type || 'event'} · ${c.count?.kind || 'fixed'}`
      case 'kafka_sink':
        return `topic: ${c.topic || d.label}`
      case 'file_sink':
        return `${c.format || 'json'} · ${c.name || ''}`
      case 'postgres_sink':
      case 'duckdb_sink':
        return `table: ${c.table || ''}`
      case 'filter':
        return c.condition || (c.probability != null && c.probability < 1 ? `p = ${c.probability}` : 'pass all')
      case 'router':
        return `${c.mode || 'condition'} · ${(c.routes || []).length} routes`
      case 'composite':
        return `${(c.nodes || []).length} components inside`
      case 'ticker':
        return `every ${c.interval_secs}s`
      default:
        return def.title
    }
  })()

  return (
    <div
      className={[
        'sim-node',
        selected ? 'selected' : '',
        live?.active ? 'active' : '',
        live?.status === 'failed' ? 'failed' : '',
        live?.status === 'done' ? 'done' : '',
        err ? 'has-error' : warn ? 'has-warn' : '',
        d.kind === 'composite' ? 'composite' : '',
      ].join(' ')}
      style={{ ['--accent' as any]: def.color }}
      title={issues.map((i) => i.message).join('\n')}
    >
      {hasInput && <Handle type="target" position={Position.Left} id="in" className="h-in" />}
      <div className="sim-head">
        <span className="sim-icon">{def.icon}</span>
        <div className="sim-titles">
          <div className="sim-label">{d.label}</div>
          <div className="sim-sub">{subtitle}</div>
        </div>
        <span className={'lamp ' + (live ? live.status : 'idle') + (live?.active ? ' on' : '')} />
      </div>
      {live ? (
        <div className="sim-stats">
          <span title="records in">↓ {fmtNum(live.in)}</span>
          <span title="records out">↑ {fmtNum(live.out)}</span>
          {live.rate > 0 && <span className="rate">{fmtNum(live.rate)}/s</span>}
          {live.errors > 0 && <span className="errc">⚠ {fmtNum(live.errors)}</span>}
        </div>
      ) : (
        est !== undefined && est > 0 && <div className="sim-stats est">≈ {fmtNum(est)} records</div>
      )}
      {ports.length > 0 && (
        <div className="sim-ports">
          {ports.map((p) => (
            <div key={p} className="port">
              <span>{p}</span>
              <Handle type="source" position={Position.Right} id={p} className={'h-out port-' + p} />
            </div>
          ))}
        </div>
      )}
    </div>
  )
}

export default memo(SimNodeImpl)
