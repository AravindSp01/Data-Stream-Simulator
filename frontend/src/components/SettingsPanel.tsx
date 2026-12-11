// Global variables of a project: everything components inherit unless they override it.

function Num({ value, onChange, step = 'any', placeholder }: { value: any; onChange: (v: number | null) => void; step?: string; placeholder?: string }) {
  return <input type="number" step={step} value={value ?? ''} placeholder={placeholder} onChange={(e) => onChange(e.target.value === '' ? null : Number(e.target.value))} />
}

function R({ label, hint, children }: { label: string; hint?: string; children: any }) {
  return (
    <label className="form-row">
      <span>{label}</span>
      {children}
      {hint && <em className="muted small">{hint}</em>}
    </label>
  )
}

const toLocal = (iso: string) => (iso ? iso.replace('Z', '').slice(0, 16) : '')
const fromLocal = (v: string) => (v ? v + ':00Z' : '')

export default function SettingsPanel({ settings, onChange, onClose }: { settings: any; onChange: (s: any) => void; onClose: () => void }) {
  const s = settings || {}
  const set = (path: string, v: any) => {
    const next = structuredClone(s)
    const parts = path.split('.')
    let o = next
    for (const p of parts.slice(0, -1)) o = o[p] ||= {}
    o[parts[parts.length - 1]] = v
    onChange(next)
  }
  const f = s.faults || {}
  const months: Record<string, number> = s.realism?.monthly_factors || {}

  return (
    <div className="settings-panel">
      <div className="panel-head">
        <h3>Project settings · global variables</h3>
        <button className="icon" onClick={onClose}>
          ×
        </button>
      </div>
      <div className="panel-body">
        <section>
          <h4>Population & time</h4>
          <R label="Users" hint="main population; entity components use this unless they set a count">
            <Num value={s.users} step="1" onChange={(v) => set('users', v ?? 0)} />
          </R>
          <R label="History from">
            <input type="datetime-local" value={toLocal(s.start_time)} onChange={(e) => set('start_time', fromLocal(e.target.value))} />
          </R>
          <R label="History to">
            <input type="datetime-local" value={toLocal(s.end_time)} onChange={(e) => set('end_time', fromLocal(e.target.value))} />
          </R>
          <R label="Timezone offset" hint="e.g. +00:00, +05:30, -08:00">
            <input value={s.timezone || ''} onChange={(e) => set('timezone', e.target.value)} />
          </R>
          <R label="Random seed" hint="same seed + same workflow = reproducible data; empty = new seed each run">
            <Num value={s.seed} step="1" onChange={(v) => set('seed', v)} />
          </R>
        </section>

        <section>
          <h4>Generation</h4>
          <R label="Data generation mode">
            <div className="seg">
              {['realistic', 'random', 'hybrid'].map((m) => (
                <button key={m} className={s.generation_mode === m ? 'active' : ''} onClick={() => set('generation_mode', m)}>
                  {m}
                </button>
              ))}
            </div>
          </R>
          <em className="muted small block">
            Realistic: distributions, weights, daily/weekly/seasonal traffic, popularity skew. Random: uniform values within the schema (volume testing). Hybrid:
            realistic timing and counts, random field values.
          </em>
          <R label="Daily traffic profile">
            <select value={s.realism?.daily_profile || 'consumer'} onChange={(e) => set('realism.daily_profile', e.target.value)}>
              <option value="consumer">consumer (evening peak)</option>
              <option value="business">business hours</option>
              <option value="flat">flat</option>
            </select>
          </R>
          <R label="Weekend factor" hint="1 = same as weekdays">
            <Num value={s.realism?.weekend_factor} onChange={(v) => set('realism.weekend_factor', v ?? 1)} />
          </R>
          <R label="Seasonal peaks" hint="month:factor, e.g. 11:1.5, 12:1.8">
            <input
              defaultValue={Object.entries(months)
                .map(([m, v]) => `${m}:${v}`)
                .join(', ')}
              onBlur={(e) => {
                const o: Record<string, number> = {}
                e.target.value.split(',').forEach((p) => {
                  const [m, v] = p.split(':').map((x) => x.trim())
                  if (m && v && !isNaN(Number(v))) o[m] = Number(v)
                })
                set('realism.monthly_factors', o)
              }}
            />
          </R>
        </section>

        <section>
          <h4>Execution & limits</h4>
          <R label="Execution mode">
            <div className="seg">
              <button className={s.execution_mode !== 'continuous' ? 'active' : ''} onClick={() => set('execution_mode', 'batch')}>
                batch (historical)
              </button>
              <button className={s.execution_mode === 'continuous' ? 'active' : ''} onClick={() => set('execution_mode', 'continuous')}>
                continuous (live)
              </button>
            </div>
          </R>
          <em className="muted small block">
            Batch generates the history window as fast as possible and finishes. Continuous backfills the entity population, then streams live events in real
            time until stopped or a limit is reached.
          </em>
          <R label="Continuous: returning entities / s" hint="default rate for Entity 'active' outputs">
            <Num value={s.continuous_rate} onChange={(v) => set('continuous_rate', v ?? 0)} />
          </R>
          <R label="Continuous: time speed-up" hint="delays between related events are divided by this; 3600 = one simulated hour per second, 1 = true real time">
            <Num value={s.continuous_time_scale ?? 3600} onChange={(v) => set('continuous_time_scale', v ?? 1)} />
          </R>
          <R label="Max records" hint="stop after this many generated records">
            <Num value={s.limits?.max_records} step="1" placeholder="no limit" onChange={(v) => set('limits.max_records', v)} />
          </R>
          <R label="Max events / second" hint="throttle (all generators together)">
            <Num value={s.limits?.max_events_per_sec} step="1" placeholder="unthrottled" onChange={(v) => set('limits.max_events_per_sec', v)} />
          </R>
          <R label="Max duration (s)">
            <Num value={s.limits?.max_duration_secs} step="1" placeholder="no limit" onChange={(v) => set('limits.max_duration_secs', v)} />
          </R>
          <em className="muted small block">Limits combine: the first one reached stops the run.</em>
        </section>

        <section>
          <h4>Data quality faults</h4>
          <label className="check">
            <input type="checkbox" checked={!!f.enabled} onChange={(e) => set('faults.enabled', e.target.checked)} /> inject faults at destinations
          </label>
          <div className={f.enabled ? '' : 'dim'}>
            {[
              ['missing_values', 'Missing values'],
              ['duplicates', 'Duplicate events'],
              ['late_events', 'Late-arriving events'],
              ['out_of_order', 'Out-of-order events'],
              ['invalid_records', 'Invalid values'],
              ['corrupted', 'Corrupted records'],
              ['spikes', 'Volume spikes'],
            ].map(([k, l]) => (
              <R key={k} label={l + ' (probability)'}>
                <Num value={f[k]} onChange={(v) => set('faults.' + k, v ?? 0)} />
              </R>
            ))}
            <R label="Late events: max delay (s)">
              <Num value={f.late_max_delay_secs} onChange={(v) => set('faults.late_max_delay_secs', v ?? 0)} />
            </R>
            <R label="Spike multiplier">
              <Num value={f.spike_multiplier} onChange={(v) => set('faults.spike_multiplier', v ?? 1)} />
            </R>
            <label className="check">
              <input type="checkbox" checked={!!f.schema_evolution?.enabled} onChange={(e) => set('faults.schema_evolution.enabled', e.target.checked)} /> simulate
              schema evolution
            </label>
            <div className="row gap">
              <select value={f.schema_evolution?.change || 'add_field'} onChange={(e) => set('faults.schema_evolution.change', e.target.value)}>
                <option value="add_field">add a field (non-breaking)</option>
                <option value="remove_field">remove a field (breaking)</option>
                <option value="rename_field">rename a field (breaking)</option>
                <option value="type_change">change a type (breaking)</option>
              </select>
              <Num value={f.schema_evolution?.after_records} placeholder="after N records" onChange={(v) => set('faults.schema_evolution.after_records', v ?? 0)} />
            </div>
          </div>
        </section>

        <section>
          <h4>Answer key & incidents</h4>
          <label className="check">
            <input type="checkbox" checked={s.answer_key !== false} onChange={(e) => set('answer_key', e.target.checked)} /> write the answer key (every injected
            fault and incident, in the run's outputs as <code>_answer_key</code>)
          </label>
          {(s.incidents || []).map((inc: any, i: number) => {
            const setInc = (k: string, v: any) => {
              const list = structuredClone(s.incidents || [])
              list[i] = { ...list[i], [k]: v }
              set('incidents', list)
            }
            return (
              <div key={i} className="sub-box">
                <div className="row gap">
                  <label className="check">
                    <input type="checkbox" checked={inc.enabled !== false} onChange={(e) => setInc('enabled', e.target.checked)} /> Kafka outage
                  </label>
                  <button className="small" onClick={() => set('incidents', (s.incidents || []).filter((_: any, j: number) => j !== i))}>
                    remove
                  </button>
                </div>
                <R label="Starts after (s)" hint="seconds after the run starts">
                  <Num value={inc.start_after_secs} onChange={(v) => setInc('start_after_secs', v ?? 0)} />
                </R>
                <R label="Lasts (s)">
                  <Num value={inc.duration_secs} onChange={(v) => setInc('duration_secs', v ?? 1)} />
                </R>
                <R label="How" hint="docker really stops the Kafka container; simulated only cuts DataSim off">
                  <select value={inc.mode || 'auto'} onChange={(e) => setInc('mode', e.target.value)}>
                    <option value="auto">auto (docker when available)</option>
                    <option value="docker">stop the Kafka container</option>
                    <option value="simulated">simulated</option>
                  </select>
                </R>
              </div>
            )
          })}
          <button
            className="small"
            onClick={() => set('incidents', [...(s.incidents || []), { enabled: true, kind: 'kafka_outage', start_after_secs: 10, duration_secs: 30, mode: 'auto' }])}
          >
            + Kafka outage
          </button>
          <em className="muted small block">
            During an outage, at-least-once Kafka destinations block and deliver afterwards (upstream slows down); at-most-once ones drop records. Use continuous mode or a
            rate limit so the run is still going when the outage starts.
          </em>
        </section>

        <section>
          <h4>Destinations</h4>
          <label className="check">
            <input type="checkbox" checked={s.kafka?.enabled !== false} onChange={(e) => set('kafka.enabled', e.target.checked)} /> Kafka
          </label>
          <R label="Topic prefix">
            <input value={s.kafka?.topic_prefix || ''} onChange={(e) => set('kafka.topic_prefix', e.target.value)} />
          </R>
          <R label="Default partitions">
            <Num value={s.kafka?.default_partitions} step="1" onChange={(v) => set('kafka.default_partitions', v ?? 1)} />
          </R>
          <R label="Delivery semantics">
            <select value={s.kafka?.delivery || 'at_least_once'} onChange={(e) => set('kafka.delivery', e.target.value)}>
              <option value="at_least_once">at-least-once (retries → duplicates)</option>
              <option value="at_most_once">at-most-once (failures → loss)</option>
            </select>
          </R>
          <R label="Simulated produce failure rate" hint="share of produce calls whose ack is 'lost'">
            <Num value={s.kafka?.failure_rate} onChange={(v) => set('kafka.failure_rate', v ?? 0)} />
          </R>
          <R label="Schema registry for Avro" hint="register Avro schemas and use the Confluent wire format">
            <input type="checkbox" checked={s.kafka?.use_schema_registry !== false} onChange={(e) => set('kafka.use_schema_registry', e.target.checked)} />
          </R>
          <R label="Auto-create topics">
            <input type="checkbox" checked={s.kafka?.auto_create_topics !== false} onChange={(e) => set('kafka.auto_create_topics', e.target.checked)} />
          </R>
          <label className="check">
            <input type="checkbox" checked={!!s.postgres?.enabled} onChange={(e) => set('postgres.enabled', e.target.checked)} /> PostgreSQL (start it on the
            Infrastructure page)
          </label>
          <R label="PostgreSQL schema">
            <input value={s.postgres?.schema || 'public'} onChange={(e) => set('postgres.schema', e.target.value)} />
          </R>
          <label className="check">
            <input type="checkbox" checked={!!s.duckdb?.enabled} onChange={(e) => set('duckdb.enabled', e.target.checked)} /> DuckDB
          </label>
          <R label="DuckDB file">
            <input value={s.duckdb?.file || 'simulator.duckdb'} onChange={(e) => set('duckdb.file', e.target.value)} />
          </R>
          <R label="Default file format">
            <select value={s.output?.default_format || 'json'} onChange={(e) => set('output.default_format', e.target.value)}>
              <option value="json">JSON lines</option>
              <option value="csv">CSV</option>
              <option value="parquet">Parquet</option>
              <option value="avro">Avro</option>
            </select>
          </R>
          <R label="Rotate files every N records" hint="0 = one file per dataset">
            <Num value={s.output?.rotate_records} step="1" onChange={(v) => set('output.rotate_records', v ?? 0)} />
          </R>
        </section>

        <section>
          <h4>Resources</h4>
          <R label="Batch size" hint="records per micro-batch">
            <Num value={s.resources?.batch_size} step="1" onChange={(v) => set('resources.batch_size', v ?? 500)} />
          </R>
          <R label="Queue capacity" hint="batches buffered between components (backpressure)">
            <Num value={s.resources?.channel_capacity} step="1" onChange={(v) => set('resources.channel_capacity', v ?? 32)} />
          </R>
          <R label="Warn above N records">
            <Num value={s.resources?.warn_records} step="1" onChange={(v) => set('resources.warn_records', v ?? 0)} />
          </R>
          <R label="Warn above N MB of entity pools">
            <Num value={s.resources?.warn_memory_mb} step="1" onChange={(v) => set('resources.warn_memory_mb', v ?? 0)} />
          </R>
          <em className="muted small block">Warnings are advisory: you can always run anyway. Nothing is silently reduced.</em>
        </section>
      </div>
    </div>
  )
}
