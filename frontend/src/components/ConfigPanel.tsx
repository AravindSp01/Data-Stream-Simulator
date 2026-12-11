import { useEffect, useState } from 'react'
import { Analysis, api, FieldInfo, FlowNode } from '../api'
import { COUNT_KINDS, KIND_MAP } from '../catalog'
import FieldsEditor from './FieldsEditor'

interface Props {
  node: FlowNode
  analysis: Analysis | null
  upstreamFields: FieldInfo[]
  entityNodes: { id: string; label: string }[]
  runId: string | null
  onChange: (patch: { label?: string; config?: any }) => void
  onDelete: () => void
  onSaveToLibrary: () => void
  onOpenComposite: () => void
}

export default function ConfigPanel(p: Props) {
  const { node } = p
  const d = node.data
  const def = KIND_MAP[d.kind]
  const [tab, setTab] = useState<'simple' | 'advanced' | 'schema' | 'data'>('simple')
  const c = d.config || {}
  const set = (patch: any) => p.onChange({ config: { ...c, ...patch } })
  const issues = (p.analysis?.issues || []).filter((i) => i.node === node.id || i.node?.startsWith(node.id + '/'))

  return (
    <div className="config-panel">
      <div className="panel-head" style={{ borderColor: def?.color }}>
        <span className="sim-icon" style={{ background: def?.color }}>
          {def?.icon}
        </span>
        <div style={{ flex: 1 }}>
          <input className="title-input" value={d.label} onChange={(e) => p.onChange({ label: e.target.value })} />
          <div className="muted small">{def?.title}</div>
        </div>
      </div>
      <p className="muted small desc">{def?.description}</p>
      {issues.map((i, k) => (
        <div key={k} className={i.level === 'error' ? 'error-box small' : 'warn-box small'}>
          {i.message}
        </div>
      ))}
      <div className="tabs">
        {(['simple', 'advanced', 'schema', 'data'] as const).map((t) => (
          <button key={t} className={tab === t ? 'active' : ''} onClick={() => setTab(t)}>
            {t === 'simple' ? 'Simple' : t === 'advanced' ? 'Advanced' : t === 'schema' ? 'Schema' : 'Live data'}
          </button>
        ))}
      </div>
      <div className="panel-body">
        {tab === 'simple' && <SimpleForm {...p} c={c} set={set} />}
        {tab === 'advanced' && <AdvancedJson config={c} onChange={(cfg) => p.onChange({ config: cfg })} />}
        {tab === 'schema' && <SchemaView fields={p.analysis?.schemas?.[node.id]} estimate={p.analysis?.estimate?.per_node?.[node.id]} />}
        {tab === 'data' && <LiveData runId={p.runId} nodeId={node.id} />}
      </div>
      <div className="panel-foot row gap">
        {d.kind === 'composite' && (
          <button className="small" onClick={p.onOpenComposite}>
            Open inside
          </button>
        )}
        <button className="small" onClick={p.onSaveToLibrary}>
          Save to library
        </button>
        <button className="small danger" onClick={p.onDelete}>
          Delete
        </button>
      </div>
    </div>
  )
}

function Row({ label, children, hint }: { label: string; children: any; hint?: string }) {
  return (
    <label className="form-row">
      <span>{label}</span>
      {children}
      {hint && <em className="muted small">{hint}</em>}
    </label>
  )
}

function Num({ value, onChange, step = 'any', placeholder }: { value: any; onChange: (v: number | undefined) => void; step?: string; placeholder?: string }) {
  return <input type="number" step={step} value={value ?? ''} placeholder={placeholder} onChange={(e) => onChange(e.target.value === '' ? undefined : Number(e.target.value))} />
}

function CountEditor({ value, onChange, label }: { value: any; onChange: (v: any) => void; label: string }) {
  const v = value || { kind: 'fixed', value: 1 }
  return (
    <div className="sub-box">
      <div className="sub-title">{label}</div>
      <div className="row gap wrap">
        <select value={v.kind} onChange={(e) => onChange({ ...v, kind: e.target.value })}>
          {COUNT_KINDS.map((k) => (
            <option key={k}>{k}</option>
          ))}
        </select>
        {v.kind === 'fixed' && <Num value={v.value} onChange={(x) => onChange({ ...v, value: x })} placeholder="count" />}
        {v.kind === 'poisson' && <Num value={v.mean} onChange={(x) => onChange({ ...v, mean: x })} placeholder="mean" />}
        {v.kind === 'uniform' && (
          <>
            <Num value={v.min} onChange={(x) => onChange({ ...v, min: x })} placeholder="min" />
            <Num value={v.max} onChange={(x) => onChange({ ...v, max: x })} placeholder="max" />
          </>
        )}
        {(v.kind === 'bernoulli' || v.kind === 'geometric') && <Num value={v.p} onChange={(x) => onChange({ ...v, p: x })} placeholder="probability 0..1" />}
      </div>
      <em className="muted small">
        {v.kind === 'bernoulli' ? 'probability that one child event happens (a funnel step)' : v.kind === 'geometric' ? 'keep going with probability p (retries, repeat attempts)' : 'children per incoming record'}
      </em>
    </div>
  )
}

function SimpleForm(p: Props & { c: any; set: (x: any) => void }) {
  const { c, set } = p
  const kind = p.node.data.kind
  const fieldsBlock = (
    <div className="sub-box">
      <div className="sub-title">Generated fields</div>
      <FieldsEditor fields={c.fields || []} onChange={(f) => set({ fields: f })} entityNodes={p.entityNodes} />
    </div>
  )
  const idBlock = (deflt: string) => (
    <>
      <Row label="ID field" hint={deflt ? `default: ${deflt}` : 'leave empty for no own ID'}>
        <input value={c.id_field || ''} placeholder={deflt} onChange={(e) => set({ id_field: e.target.value || undefined })} />
      </Row>
      <Row label="ID format">
        <div className="row gap">
          <select value={c.id_format || 'uuid'} onChange={(e) => set({ id_format: e.target.value })}>
            <option value="uuid">uuid</option>
            <option value="sequence">sequence</option>
            <option value="short">short hex</option>
          </select>
          <input value={c.id_prefix || ''} placeholder="prefix e.g. ORD-" onChange={(e) => set({ id_prefix: e.target.value })} />
        </div>
      </Row>
    </>
  )
  const modeRow = (
    <Row label="Generation mode" hint="override the project setting for this component">
      <select value={c.generation_mode || ''} onChange={(e) => set({ generation_mode: e.target.value || undefined })}>
        <option value="">inherit from settings</option>
        <option value="realistic">realistic</option>
        <option value="random">random</option>
        <option value="hybrid">hybrid</option>
      </select>
    </Row>
  )

  switch (kind) {
    case 'entity':
      return (
        <>
          <Row label="Entity name">
            <input value={c.entity || ''} onChange={(e) => set({ entity: e.target.value })} />
          </Row>
          <Row label="How many" hint="empty = global users × multiplier">
            <div className="row gap">
              <Num value={c.count} onChange={(x) => set({ count: x })} placeholder="fixed count" />
              <Num value={c.users_multiplier} onChange={(x) => set({ users_multiplier: x })} placeholder="× users" />
            </div>
          </Row>
          {idBlock(`${(c.entity || 'entity').toLowerCase()}_id`)}
          <Row label="Continuous: returning / s" hint="rate of 'active' re-emissions (default from settings)">
            <div className="row gap">
              <Num value={c.rate} onChange={(x) => set({ rate: x })} placeholder="per second" />
              <Num value={c.new_per_sec} onChange={(x) => set({ new_per_sec: x })} placeholder="new / s" />
            </div>
          </Row>
          {modeRow}
          {fieldsBlock}
        </>
      )
    case 'ticker':
      return (
        <>
          <Row label="Event type">
            <input value={c.event_type || ''} onChange={(e) => set({ event_type: e.target.value })} />
          </Row>
          <Row label="Interval (seconds)">
            <Num value={c.interval_secs} onChange={(x) => set({ interval_secs: x })} />
          </Row>
          <CountEditor label="Records per tick" value={c.per_tick} onChange={(v) => set({ per_tick: v })} />
          {idBlock('')}
          {modeRow}
          {fieldsBlock}
        </>
      )
    case 'event':
      return (
        <>
          <Row label="Event type">
            <input value={c.event_type || ''} onChange={(e) => set({ event_type: e.target.value })} />
          </Row>
          <CountEditor label="Events per incoming record" value={c.count} onChange={(v) => set({ count: v })} />
          <div className="sub-box">
            <div className="sub-title">Timing</div>
            <div className="row gap wrap">
              <select value={c.delay?.kind || 'exponential'} onChange={(e) => set({ delay: { ...(c.delay || {}), kind: e.target.value } })}>
                <option>exponential</option>
                <option>uniform</option>
                <option>fixed</option>
              </select>
              <Num value={c.delay?.mean_secs} onChange={(x) => set({ delay: { ...(c.delay || {}), mean_secs: x } })} placeholder="mean delay (s)" />
              <select value={c.spacing || 'sequential'} onChange={(e) => set({ spacing: e.target.value })}>
                <option value="sequential">one after another</option>
                <option value="independent">independent of each other</option>
              </select>
            </div>
            <em className="muted small">delay after the parent event (event time)</em>
          </div>
          <InheritEditor value={c.inherit} upstream={p.upstreamFields} onChange={(v) => set({ inherit: v })} />
          {idBlock('')}
          {modeRow}
          {fieldsBlock}
        </>
      )
    case 'changes':
      return (
        <>
          <Row label="Entity name" hint="for event types like customer_updated; default from the input's event type">
            <input value={c.entity || ''} onChange={(e) => set({ entity: e.target.value || undefined })} />
          </Row>
          <Row label="Row key" hint="identifies the row; default: the first *_id field">
            <FieldSelect value={c.key_field} fields={p.upstreamFields} onChange={(v) => set({ key_field: v })} />
          </Row>
          <CountEditor label="Updates per entity" value={c.count} onChange={(v) => set({ count: v })} />
          <div className="sub-box">
            <div className="sub-title">Timing</div>
            <div className="row gap wrap">
              <select value={c.delay?.kind || 'exponential'} onChange={(e) => set({ delay: { ...(c.delay || {}), kind: e.target.value } })}>
                <option>exponential</option>
                <option>uniform</option>
                <option>fixed</option>
              </select>
              <Num value={c.delay?.mean_secs} onChange={(x) => set({ delay: { ...(c.delay || {}), mean_secs: x } })} placeholder="mean gap between changes (s)" />
            </div>
            <em className="muted small">time between the entity's creation and each following change (1209600 s = 14 days)</em>
          </div>
          <Row label="Fields changed per update">
            <Num value={c.fields_per_update} onChange={(x) => set({ fields_per_update: x })} placeholder="1" />
          </Row>
          <Row label="Delete probability" hint="share of entities deleted at the end of their history">
            <Num value={c.delete_probability} onChange={(x) => set({ delete_probability: x })} placeholder="0.05" />
          </Row>
          <label className="check">
            <input type="checkbox" checked={c.emit_creates !== false} onChange={(e) => set({ emit_creates: e.target.checked })} /> also emit the create (op "c") for every
            entity
          </label>
          {modeRow}
          <div className="sub-box">
            <div className="sub-title">Fields that can change (new values are generated)</div>
            <FieldsEditor fields={c.fields || []} onChange={(f) => set({ fields: f })} entityNodes={p.entityNodes} />
          </div>
        </>
      )
    case 'filter':
      return (
        <>
          <Row label="Condition" hint='e.g. amount > 100 && country == "IN"  (empty = all)'>
            <input value={c.condition || ''} onChange={(e) => set({ condition: e.target.value })} />
          </Row>
          <Row label="Pass probability" hint="1 = everything that matches passes">
            <Num value={c.probability} onChange={(x) => set({ probability: x })} placeholder="1" />
          </Row>
          <FieldHints fields={p.upstreamFields} />
        </>
      )
    case 'router':
      return (
        <>
          <Row label="Mode">
            <select value={c.mode || 'condition'} onChange={(e) => set({ mode: e.target.value })}>
              <option value="probability">probability weights</option>
              <option value="condition">conditions (first match)</option>
            </select>
          </Row>
          <div className="sub-box">
            <div className="sub-title">Routes (each becomes an output)</div>
            {(c.routes || []).map((r: any, i: number) => (
              <div key={i} className="row gap route-row">
                <input value={r.name} onChange={(e) => set({ routes: c.routes.map((x: any, j: number) => (j === i ? { ...x, name: e.target.value.replace(/\s+/g, '_') } : x)) })} />
                {c.mode === 'probability' ? (
                  <Num value={r.weight} onChange={(v) => set({ routes: c.routes.map((x: any, j: number) => (j === i ? { ...x, weight: v } : x)) })} placeholder="weight" />
                ) : (
                  <input value={r.condition || ''} placeholder="condition" onChange={(e) => set({ routes: c.routes.map((x: any, j: number) => (j === i ? { ...x, condition: e.target.value } : x)) })} />
                )}
                <button className="icon danger" onClick={() => set({ routes: c.routes.filter((_: any, j: number) => j !== i) })}>
                  ×
                </button>
              </div>
            ))}
            <button className="small" onClick={() => set({ routes: [...(c.routes || []), { name: `route_${(c.routes || []).length + 1}`, weight: 10, condition: '' }] })}>
              + Add route
            </button>
            <em className="muted small">Records that match no condition go to "default".</em>
          </div>
          <FieldHints fields={p.upstreamFields} />
        </>
      )
    case 'counter':
      return (
        <>
          <Row label="Key field" hint="state is kept per value of this field">
            <FieldSelect value={c.key_field} fields={p.upstreamFields} onChange={(v) => set({ key_field: v })} />
          </Row>
          <Row label="Initial value (min / max)">
            <div className="row gap">
              <Num value={c.initial} onChange={(x) => set({ initial: x })} />
              <Num value={c.initial_max} onChange={(x) => set({ initial_max: x })} placeholder="random up to" />
            </div>
          </Row>
          <Row label="Delta expression" hint="e.g. -quantity   or   if(txn_type == &quot;credit&quot;, amount, -amount)">
            <input value={c.delta || ''} onChange={(e) => set({ delta: e.target.value })} />
          </Row>
          <Row label="Reject when" hint="`state` is the value after the delta">
            <input value={c.reject_when || ''} onChange={(e) => set({ reject_when: e.target.value })} />
          </Row>
          <Row label="State field name">
            <input value={c.state_field || ''} onChange={(e) => set({ state_field: e.target.value })} />
          </Row>
          <Row label="Refill to after rejection" hint="optional, e.g. restock">
            <Num value={c.refill_to} onChange={(x) => set({ refill_to: x })} />
          </Row>
        </>
      )
    case 'transform':
      return (
        <>
          <div className="sub-box">
            <div className="sub-title">Computed fields</div>
            {(c.set || []).map((r: any, i: number) => (
              <div key={i} className="row gap route-row">
                <input value={r.field} placeholder="field" onChange={(e) => set({ set: c.set.map((x: any, j: number) => (j === i ? { ...x, field: e.target.value } : x)) })} />
                <input value={r.expr} placeholder="expression" onChange={(e) => set({ set: c.set.map((x: any, j: number) => (j === i ? { ...x, expr: e.target.value } : x)) })} />
                <button className="icon danger" onClick={() => set({ set: c.set.filter((_: any, j: number) => j !== i) })}>
                  ×
                </button>
              </div>
            ))}
            <button className="small" onClick={() => set({ set: [...(c.set || []), { field: 'new_field', expr: '' }] })}>
              + Add computed field
            </button>
          </div>
          <Row label="Drop fields" hint="comma separated">
            <input defaultValue={(c.drop || []).join(', ')} onBlur={(e) => set({ drop: e.target.value.split(',').map((s) => s.trim()).filter(Boolean) })} />
          </Row>
          <Row label="Rename" hint="old:new, comma separated">
            <input
              defaultValue={(c.rename || []).map((r: any) => `${r.from}:${r.to}`).join(', ')}
              onBlur={(e) =>
                set({
                  rename: e.target.value
                    .split(',')
                    .map((s) => s.trim().split(':'))
                    .filter((x) => x.length === 2 && x[0] && x[1])
                    .map(([from, to]) => ({ from: from.trim(), to: to.trim() })),
                })
              }
            />
          </Row>
          <FieldHints fields={p.upstreamFields} />
          {fieldsBlock}
        </>
      )
    case 'aggregate':
      return (
        <>
          <Row label="Group by" hint="comma separated fields (empty = one group)">
            <input defaultValue={(c.group_by || []).join(', ')} onBlur={(e) => set({ group_by: e.target.value.split(',').map((s) => s.trim()).filter(Boolean) })} />
          </Row>
          <Row label="Window (seconds)">
            <Num value={c.window_secs} onChange={(x) => set({ window_secs: x })} />
          </Row>
          <Row label="Allowed lateness (seconds)">
            <Num value={c.allowed_lateness_secs} onChange={(x) => set({ allowed_lateness_secs: x })} placeholder="= window" />
          </Row>
          <div className="sub-box">
            <div className="sub-title">Aggregations</div>
            {(c.aggregations || []).map((a: any, i: number) => (
              <div key={i} className="row gap route-row">
                <select value={a.op} onChange={(e) => set({ aggregations: c.aggregations.map((x: any, j: number) => (j === i ? { ...x, op: e.target.value } : x)) })}>
                  {['count', 'sum', 'avg', 'min', 'max', 'count_distinct'].map((o) => (
                    <option key={o}>{o}</option>
                  ))}
                </select>
                <FieldSelect value={a.field} fields={p.upstreamFields} onChange={(v) => set({ aggregations: c.aggregations.map((x: any, j: number) => (j === i ? { ...x, field: v } : x)) })} />
                <input value={a.as || ''} placeholder="output name" onChange={(e) => set({ aggregations: c.aggregations.map((x: any, j: number) => (j === i ? { ...x, as: e.target.value } : x)) })} />
                <button className="icon danger" onClick={() => set({ aggregations: c.aggregations.filter((_: any, j: number) => j !== i) })}>
                  ×
                </button>
              </div>
            ))}
            <button className="small" onClick={() => set({ aggregations: [...(c.aggregations || []), { op: 'sum', field: '', as: '' }] })}>
              + Add aggregation
            </button>
          </div>
        </>
      )
    case 'python':
      return (
        <>
          <textarea className="code" rows={14} value={c.code || ''} onChange={(e) => set({ code: e.target.value })} spellCheck={false} />
          <div className="row gap wrap">
            <label className="check">
              <input type="checkbox" checked={!!c.allow_network} onChange={(e) => set({ allow_network: e.target.checked })} /> allow network
            </label>
            <label className="check">
              <input type="checkbox" checked={!!c.allow_filesystem} onChange={(e) => set({ allow_filesystem: e.target.checked })} /> allow filesystem
            </label>
            <label className="check">
              timeout s <Num value={c.timeout_secs} onChange={(x) => set({ timeout_secs: x })} />
            </label>
          </div>
          <FieldHints fields={p.upstreamFields} />
        </>
      )
    case 'sql':
      return (
        <>
          <textarea className="code" rows={10} value={c.query || ''} onChange={(e) => set({ query: e.target.value })} spellCheck={false} />
          <em className="muted small">The current micro-batch is the table `input`. DuckDB SQL.</em>
          <FieldHints fields={p.upstreamFields} />
        </>
      )
    case 'kafka_sink':
      return (
        <>
          <Row label="Topic" hint="the project topic prefix is added in front">
            <input value={c.topic || ''} onChange={(e) => set({ topic: e.target.value })} />
          </Row>
          <Row label="Message key" hint="records with the same key go to the same partition">
            <FieldSelect value={c.key_field} fields={p.upstreamFields} onChange={(v) => set({ key_field: v })} />
          </Row>
          <Row label="Encoding">
            <select value={c.format || 'json'} onChange={(e) => set({ format: e.target.value })}>
              <option value="json">JSON</option>
              <option value="avro">Avro (schema registry, Confluent wire format)</option>
              <option value="debezium">Debezium-style change events (JSON)</option>
            </select>
          </Row>
          <Row label="Partitions" hint="when the topic is created">
            <Num value={c.partitions} onChange={(x) => set({ partitions: x })} placeholder="project default" />
          </Row>
          <Row label="Compression">
            <select value={c.compression || 'none'} onChange={(e) => set({ compression: e.target.value })}>
              {['none', 'gzip', 'lz4', 'snappy', 'zstd'].map((x) => (
                <option key={x}>{x}</option>
              ))}
            </select>
          </Row>
          <FaultToggle c={c} set={set} />
        </>
      )
    case 'file_sink':
      return (
        <>
          <Row label="Dataset name" hint="folder name under the run's outputs">
            <input value={c.name || ''} onChange={(e) => set({ name: e.target.value })} />
          </Row>
          <Row label="Format">
            <select value={c.format || 'json'} onChange={(e) => set({ format: e.target.value })}>
              <option value="json">JSON lines</option>
              <option value="csv">CSV</option>
              <option value="parquet">Parquet</option>
              <option value="avro">Avro</option>
            </select>
          </Row>
          <Row label="Rotate every N records" hint="0 = one file">
            <Num value={c.rotate_records} onChange={(x) => set({ rotate_records: x })} placeholder="project default" />
          </Row>
          <FaultToggle c={c} set={set} />
        </>
      )
    case 'postgres_sink':
    case 'duckdb_sink':
      return (
        <>
          <Row label="Table">
            <input value={c.table || ''} onChange={(e) => set({ table: e.target.value })} />
          </Row>
          <Row label="Write mode" hint="upsert keeps one row per key: updates replace it, op = d deletes it">
            <select value={c.write_mode || 'append'} onChange={(e) => set({ write_mode: e.target.value })}>
              <option value="append">append every record</option>
              <option value="upsert">upsert by key (current state)</option>
            </select>
          </Row>
          {c.write_mode === 'upsert' && (
            <Row label="Key" hint="default: the first *_id field">
              <FieldSelect value={c.key_field} fields={p.upstreamFields} onChange={(v) => set({ key_field: v })} />
            </Row>
          )}
          <em className="muted small">The table is created from the data on first write; new fields become new columns.</em>
          <FaultToggle c={c} set={set} />
        </>
      )
    case 'composite':
      return (
        <>
          <p className="muted small">
            Contains {(c.nodes || []).length} components. Inputs go to: {(c.inputs || []).map((i: any) => i.target).join(', ') || 'none'}. Outputs:{' '}
            {(c.outputs || []).map((o: any) => o.port).join(', ') || 'none'}.
          </p>
          <button onClick={p.onOpenComposite}>Open inside ↘</button>
        </>
      )
    case 'note':
      return <textarea rows={8} value={c.text || ''} onChange={(e) => set({ text: e.target.value })} />
    default:
      return <AdvancedJson config={c} onChange={(cfg) => p.onChange({ config: cfg })} />
  }
}

function FaultToggle({ c, set }: { c: any; set: (x: any) => void }) {
  return (
    <label className="check">
      <input type="checkbox" checked={c.inject_faults !== false} onChange={(e) => set({ inject_faults: e.target.checked })} /> apply data-quality faults from settings
    </label>
  )
}

function FieldSelect({ value, fields, onChange }: { value: string; fields: FieldInfo[]; onChange: (v: string) => void }) {
  return (
    <select value={value || ''} onChange={(e) => onChange(e.target.value)}>
      <option value="">— none —</option>
      {fields.map((f) => (
        <option key={f.name} value={f.name}>
          {f.name} ({f.type})
        </option>
      ))}
      {value && !fields.some((f) => f.name === value) && <option value={value}>{value}</option>}
    </select>
  )
}

function FieldHints({ fields }: { fields: FieldInfo[] }) {
  if (!fields.length) return null
  return (
    <div className="field-hints">
      <span className="muted small">Available fields: </span>
      {fields.map((f) => (
        <code key={f.name} title={`${f.type} · ${f.origin}`}>
          {f.name}
        </code>
      ))}
    </div>
  )
}

/** Visual field mapping: which upstream fields an event inherits. */
function InheritEditor({ value, upstream, onChange }: { value: any; upstream: FieldInfo[]; onChange: (v: any) => void }) {
  const mode = Array.isArray(value) ? 'custom' : value === 'all' ? 'all' : 'auto'
  const selected: string[] = Array.isArray(value) ? value : upstream.filter((f) => (mode === 'all' ? !['event_id', 'event_type'].includes(f.name) : f.name.endsWith('_id') && f.name !== 'event_id')).map((f) => f.name)
  return (
    <div className="sub-box">
      <div className="sub-title">Field mapping from upstream</div>
      <div className="row gap">
        {(['auto', 'all', 'custom'] as const).map((m) => (
          <label key={m} className="check">
            <input type="radio" checked={mode === m} onChange={() => onChange(m === 'custom' ? selected : m)} />{' '}
            {m === 'auto' ? 'IDs only (auto)' : m === 'all' ? 'all fields' : 'choose'}
          </label>
        ))}
      </div>
      <div className="inherit-list">
        {upstream.length === 0 && <em className="muted small">Connect an input to see its fields.</em>}
        {upstream
          .filter((f) => !['event_type', 'event_id', 'correlation_id', 'processing_time'].includes(f.name))
          .map((f) => (
            <label key={f.name} className={'chip' + (selected.includes(f.name) ? ' on' : '')}>
              <input
                type="checkbox"
                disabled={mode !== 'custom'}
                checked={selected.includes(f.name)}
                onChange={(e) => onChange(e.target.checked ? [...selected, f.name] : selected.filter((x) => x !== f.name))}
              />
              {f.name}
            </label>
          ))}
      </div>
      <em className="muted small">correlation_id and the parent event_id (as parent_event_id) are always carried for lineage.</em>
    </div>
  )
}

function AdvancedJson({ config, onChange }: { config: any; onChange: (c: any) => void }) {
  const [text, setText] = useState(JSON.stringify(config, null, 2))
  const [err, setErr] = useState('')
  useEffect(() => setText(JSON.stringify(config, null, 2)), [JSON.stringify(config)])
  return (
    <>
      <p className="muted small">Full configuration of this component. Everything the simple form shows, plus every other option.</p>
      <textarea
        className="code"
        rows={22}
        value={text}
        spellCheck={false}
        onChange={(e) => {
          setText(e.target.value)
          try {
            onChange(JSON.parse(e.target.value))
            setErr('')
          } catch (x: any) {
            setErr(x.message)
          }
        }}
      />
      {err && <div className="error-box small">{err}</div>}
    </>
  )
}

function SchemaView({ fields, estimate }: { fields?: FieldInfo[]; estimate?: number }) {
  if (!fields) return <p className="muted">Validate the workflow to see the schema.</p>
  return (
    <>
      {estimate !== undefined && <p className="muted small">Estimated output: ≈ {Math.round(estimate).toLocaleString()} records</p>}
      <table className="table small">
        <thead>
          <tr>
            <th>field</th>
            <th>type</th>
            <th>origin</th>
          </tr>
        </thead>
        <tbody>
          {fields.map((f) => (
            <tr key={f.name}>
              <td>
                <code>{f.name}</code>
              </td>
              <td>{f.type}</td>
              <td className={'origin ' + f.origin.split(':')[0]}>{f.origin}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </>
  )
}

function LiveData({ runId, nodeId }: { runId: string | null; nodeId: string }) {
  const [rows, setRows] = useState<any[]>([])
  useEffect(() => {
    if (!runId) return
    let stop = false
    const load = () =>
      api
        .samples(runId, { node: nodeId })
        .then((r) => !stop && setRows(r))
        .catch(() => {})
    load()
    const t = setInterval(load, 2000)
    return () => {
      stop = true
      clearInterval(t)
    }
  }, [runId, nodeId])
  if (!runId) return <p className="muted">Run the workflow to inspect the records this component produces.</p>
  return (
    <div className="samples">
      {rows.length === 0 && <p className="muted">No records yet.</p>}
      {rows.map((r, i) => (
        <pre key={i}>{JSON.stringify(r, null, 1)}</pre>
      ))}
    </div>
  )
}
