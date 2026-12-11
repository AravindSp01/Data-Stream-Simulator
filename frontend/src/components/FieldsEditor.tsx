import { useState } from 'react'
import { DISTS, FIELD_KINDS } from '../catalog'

// Editor for a component's generated fields: name, generator kind and its parameters.
export default function FieldsEditor({
  fields,
  onChange,
  entityNodes,
}: {
  fields: any[]
  onChange: (f: any[]) => void
  entityNodes: { id: string; label: string }[]
}) {
  const [open, setOpen] = useState<number | null>(null)
  const groups: Record<string, string[]> = {}
  Object.entries(FIELD_KINDS).forEach(([k, v]) => (groups[v.group] ||= []).push(k))

  const update = (i: number, patch: any) => {
    const next = fields.map((f, j) => (j === i ? { ...f, ...patch } : f))
    onChange(next)
  }

  return (
    <div className="fields-editor">
      {fields.map((f, i) => {
        const def = FIELD_KINDS[f.kind] || { params: [], group: '' }
        return (
          <div key={i} className="field-row">
            <div className="row gap">
              <input className="fname" value={f.name} placeholder="field name" onChange={(e) => update(i, { name: e.target.value })} />
              <select value={f.kind} onChange={(e) => update(i, { kind: e.target.value })}>
                {Object.entries(groups).map(([g, ks]) => (
                  <optgroup key={g} label={g}>
                    {ks.map((k) => (
                      <option key={k} value={k}>
                        {k}
                      </option>
                    ))}
                  </optgroup>
                ))}
                {!FIELD_KINDS[f.kind] && <option value={f.kind}>{f.kind}</option>}
              </select>
              <button className="icon" title="parameters" onClick={() => setOpen(open === i ? null : i)}>
                {open === i ? '▾' : '▸'}
              </button>
              <button className="icon" title="move up" disabled={i === 0} onClick={() => {
                const n = [...fields]
                ;[n[i - 1], n[i]] = [n[i], n[i - 1]]
                onChange(n)
              }}>
                ↑
              </button>
              <button className="icon danger" title="remove" onClick={() => onChange(fields.filter((_, j) => j !== i))}>
                ×
              </button>
            </div>
            {open === i && (
              <div className="field-params">
                {def.hint && <div className="muted small">{def.hint}</div>}
                {def.params.map((p) => (
                  <ParamInput key={p} name={p} value={f[p]} onChange={(v) => update(i, { [p]: v })} entityNodes={entityNodes} />
                ))}
                <label className="param">
                  <span>null rate</span>
                  <input type="number" step="0.01" min="0" max="1" value={f.null_rate ?? ''} placeholder="0" onChange={(e) => update(i, { null_rate: e.target.value === '' ? undefined : Number(e.target.value) })} />
                </label>
                <label className="param">
                  <span>mode</span>
                  <select value={f.mode || ''} onChange={(e) => update(i, { mode: e.target.value || undefined })}>
                    <option value="">inherit</option>
                    <option value="realistic">realistic</option>
                    <option value="random">random</option>
                  </select>
                </label>
              </div>
            )}
          </div>
        )
      })}
      <button className="small" onClick={() => onChange([...fields, { name: `field_${fields.length + 1}`, kind: 'int', min: 0, max: 100 }])}>
        + Add field
      </button>
    </div>
  )
}

function ParamInput({ name, value, onChange, entityNodes }: { name: string; value: any; onChange: (v: any) => void; entityNodes: { id: string; label: string }[] }) {
  if (name === 'dist') {
    return (
      <label className="param">
        <span>distribution</span>
        <select value={value || 'uniform'} onChange={(e) => onChange(e.target.value)}>
          {DISTS.map((d) => (
            <option key={d}>{d}</option>
          ))}
        </select>
      </label>
    )
  }
  if (name === 'node') {
    return (
      <label className="param">
        <span>entity</span>
        <select value={value || ''} onChange={(e) => onChange(e.target.value)}>
          <option value="">— choose —</option>
          {entityNodes.map((n) => (
            <option key={n.id} value={n.id}>
              {n.label}
            </option>
          ))}
        </select>
      </label>
    )
  }
  if (name === 'values' || name === 'weights' || name === 'fields') {
    const text = Array.isArray(value) ? value.map((v) => (typeof v === 'string' ? v : JSON.stringify(v))).join(', ') : ''
    return (
      <label className="param wide">
        <span>{name === 'fields' ? 'copy fields' : name}</span>
        <input
          defaultValue={text}
          placeholder={name === 'weights' ? 'e.g. 50, 30, 20' : 'comma separated'}
          onBlur={(e) => {
            const parts = e.target.value.split(',').map((s) => s.trim()).filter((s) => s.length)
            onChange(
              parts.map((p) => {
                if (name === 'fields') return p
                const n = Number(p)
                if (p !== '' && !isNaN(n)) return n
                if (p === 'true' || p === 'false') return p === 'true'
                return p
              }),
            )
          }}
        />
      </label>
    )
  }
  const numeric = ['min', 'max', 'mean', 'std', 'median', 'sigma', 'decimals', 'p', 'start', 'pad', 'words'].includes(name)
  return (
    <label className={'param' + (name === 'expr' || name === 'pattern' ? ' wide' : '')}>
      <span>{name}</span>
      <input
        type={numeric ? 'number' : 'text'}
        step="any"
        value={value ?? ''}
        onChange={(e) => {
          const v = e.target.value
          if (numeric) onChange(v === '' ? undefined : Number(v))
          else if (name === 'value') {
            const n = Number(v)
            onChange(v !== '' && !isNaN(n) ? n : v)
          } else onChange(v)
        }}
      />
    </label>
  )
}
