// The component library shown in the editor palette: every built-in kind,
// its category, ports, defaults and a short description.

export type Category = 'Sources' | 'Events' | 'Logic' | 'Processing' | 'Custom code' | 'Destinations' | 'Composite'

export interface KindDef {
  kind: string
  title: string
  category: Category
  icon: string
  color: string
  description: string
  defaults: () => any
}

export const CATEGORY_ORDER: Category[] = ['Sources', 'Events', 'Logic', 'Processing', 'Custom code', 'Destinations', 'Composite']

export const KINDS: KindDef[] = [
  {
    kind: 'entity',
    title: 'Entity generator',
    category: 'Sources',
    icon: '◉',
    color: '#38bdf8',
    description:
      'Generates a population of business entities (customers, products, accounts…). Uses the global user count unless you set a count. "out" emits new entities; "active" emits them as triggers for downstream activity (in continuous mode: returning entities at the configured rate).',
    defaults: () => ({
      entity: 'customer',
      users_multiplier: 1,
      id_format: 'uuid',
      fields: [
        { name: 'full_name', kind: 'full_name' },
        { name: 'email', kind: 'email' },
        { name: 'city', kind: 'city' },
        { name: 'country', kind: 'country' },
      ],
    }),
  },
  {
    kind: 'ticker',
    title: 'Timer / ticker',
    category: 'Sources',
    icon: '◷',
    color: '#38bdf8',
    description: 'Time-based source: every interval it emits records (e.g. inventory snapshots, sensor heartbeats, price updates). Batch mode walks the historical window; continuous mode ticks in real time.',
    defaults: () => ({ interval_secs: 3600, per_tick: { kind: 'fixed', value: 1 }, event_type: 'tick', fields: [{ name: 'value', kind: 'float', min: 0, max: 100 }] }),
  },
  {
    kind: 'event',
    title: 'Event generator',
    category: 'Events',
    icon: '✦',
    color: '#a78bfa',
    description:
      'For every incoming record, generates N child events (fixed, Poisson, uniform, probability or geometric). Children inherit the parent\'s IDs automatically (customer_id, session_id… plus correlation_id), get their own ID and an event time after the parent.',
    defaults: () => ({
      event_type: 'event_happened',
      id_field: '',
      count: { kind: 'poisson', mean: 3 },
      delay: { kind: 'exponential', mean_secs: 60 },
      inherit: 'auto',
      fields: [],
    }),
  },
  {
    kind: 'changes',
    title: 'Entity changes (CDC)',
    category: 'Events',
    icon: 'Δ',
    color: '#a78bfa',
    description:
      'Turns entities into the change history of a source table: a create (op "c"), then updates over time that change some fields (op "u"), and sometimes a delete (op "d"). Each change has changed_fields, updated_at and the row before. Send it to a PostgreSQL / DuckDB table in upsert mode, or to Kafka as Debezium-style change events.',
    defaults: () => ({
      key_field: '',
      count: { kind: 'poisson', mean: 2 },
      delay: { kind: 'exponential', mean_secs: 1209600 },
      fields_per_update: 1,
      delete_probability: 0.05,
      emit_creates: true,
      fields: [
        { name: 'email', kind: 'email' },
        { name: 'city', kind: 'city' },
      ],
    }),
  },
  {
    kind: 'filter',
    title: 'Filter / condition',
    category: 'Logic',
    icon: '⧩',
    color: '#f59e0b',
    description: 'Passes records that match a condition (and/or a probability). Records that don\'t pass go out on "rejected".',
    defaults: () => ({ condition: '', probability: 1 }),
  },
  {
    kind: 'router',
    title: 'Router / branch',
    category: 'Logic',
    icon: '⑂',
    color: '#f59e0b',
    description: 'Sends each record to one branch: by conditions (first match wins, else "default") or by probability weights.',
    defaults: () => ({ mode: 'probability', routes: [{ name: 'a', weight: 70 }, { name: 'b', weight: 30 }] }),
  },
  {
    kind: 'counter',
    title: 'Stateful counter',
    category: 'Logic',
    icon: '⊕',
    color: '#f59e0b',
    description: 'Keeps running state per key (inventory, balance, credit…). Applies a delta expression to each record; records that would break the rule (e.g. state < 0) go out on "rejected".',
    defaults: () => ({ key_field: 'product_id', initial: 100, delta: '-1', reject_when: 'state < 0', state_field: 'stock_after' }),
  },
  {
    kind: 'transform',
    title: 'Transform / enrich',
    category: 'Processing',
    icon: 'ƒ',
    color: '#34d399',
    description: 'Computes fields with expressions, adds generated fields, renames and drops fields.',
    defaults: () => ({ set: [{ field: 'total', expr: 'price * quantity' }], rename: [], drop: [], fields: [] }),
  },
  {
    kind: 'aggregate',
    title: 'Window aggregate',
    category: 'Processing',
    icon: 'Σ',
    color: '#34d399',
    description: 'Tumbling event-time windows grouped by fields: count, sum, avg, min, max, count_distinct. Late records beyond the allowed lateness are dropped.',
    defaults: () => ({ group_by: [], window_secs: 3600, aggregations: [{ op: 'count', as: 'records' }] }),
  },
  {
    kind: 'python',
    title: 'Python code',
    category: 'Custom code',
    icon: 'Py',
    color: '#f472b6',
    description: 'Your own Python: define process(record) and return a record, a list of records, or None to drop it. Network and filesystem access are off unless you allow them.',
    defaults: () => ({
      code: "def process(record):\n    # record is a dict; return it, a list of dicts, or None\n    record['score'] = round(len(str(record.get('event_id', ''))) / 10, 2)\n    return record\n",
      timeout_secs: 30,
      allow_network: false,
      allow_filesystem: false,
    }),
  },
  {
    kind: 'sql',
    title: 'SQL transform',
    category: 'Custom code',
    icon: 'SQL',
    color: '#f472b6',
    description: 'DuckDB SQL over each micro-batch, exposed as the table `input`. Joins, CASE, window functions over the batch, JSON functions…',
    defaults: () => ({ query: 'SELECT * FROM input' }),
  },
  {
    kind: 'kafka_sink',
    title: 'Kafka topic',
    category: 'Destinations',
    icon: 'K',
    color: '#fb7185',
    description: 'Publishes to a Kafka topic (created automatically). Choose the message key and the encoding: JSON, Avro registered in the schema registry, or Debezium-style change events.',
    defaults: () => ({ topic: 'events', key_field: '', format: 'json', compression: 'none' }),
  },
  {
    kind: 'file_sink',
    title: 'File output',
    category: 'Destinations',
    icon: '▤',
    color: '#fb7185',
    description: 'Writes JSON lines, CSV, Parquet or Avro files to the run\'s output folder (downloadable from the Data Explorer).',
    defaults: () => ({ name: 'output', format: 'json' }),
  },
  {
    kind: 'postgres_sink',
    title: 'PostgreSQL table',
    category: 'Destinations',
    icon: 'PG',
    color: '#fb7185',
    description: 'Creates the table from the data and bulk-loads it with COPY. New fields become new columns.',
    defaults: () => ({ table: 'events' }),
  },
  {
    kind: 'duckdb_sink',
    title: 'DuckDB table',
    category: 'Destinations',
    icon: 'DK',
    color: '#fb7185',
    description: 'Writes into a table of the project\'s DuckDB database file. New fields become new columns.',
    defaults: () => ({ table: 'events' }),
  },
  {
    kind: 'composite',
    title: 'Composite component',
    category: 'Composite',
    icon: '▣',
    color: '#94a3b8',
    description: 'A group of components packaged as one. Select nodes and use "Group" to create one; double-click to open it.',
    defaults: () => ({ nodes: [], edges: [], inputs: [], outputs: [] }),
  },
  {
    kind: 'note',
    title: 'Note',
    category: 'Composite',
    icon: '✎',
    color: '#64748b',
    description: 'A sticky note for documentation. Ignored by the engine.',
    defaults: () => ({ text: 'Write a note…' }),
  },
]

export const KIND_MAP: Record<string, KindDef> = Object.fromEntries(KINDS.map((k) => [k.kind, k]))

export const SOURCE_KINDS = ['entity', 'ticker', 'note']
export const SINK_KINDS = ['kafka_sink', 'file_sink', 'postgres_sink', 'duckdb_sink']

export function portsOf(kind: string, config: any): string[] {
  switch (kind) {
    case 'entity':
      return ['out', 'active']
    case 'filter':
    case 'counter':
      return ['out', 'rejected']
    case 'router':
      return [...(config?.routes || []).map((r: any) => r.name), 'default']
    case 'composite':
      return (config?.outputs || []).map((o: any) => o.port)
    case 'note':
      return []
    default:
      return SINK_KINDS.includes(kind) ? [] : ['out']
  }
}

// Field generator kinds and the parameters each one takes (for the fields editor).
export const FIELD_KINDS: Record<string, { group: string; params: string[]; hint?: string }> = {
  uuid: { group: 'Identifiers', params: [] },
  sequence: { group: 'Identifiers', params: ['prefix', 'start', 'pad'] },
  pattern: { group: 'Identifiers', params: ['pattern'], hint: '# digit, ? letter, * alphanumeric' },
  ref: { group: 'Identifiers', params: ['node', 'fields'], hint: 'pick an entity from another Entity component (and copy some of its fields)' },
  int: { group: 'Numbers', params: ['min', 'max', 'dist', 'mean', 'std', 'median', 'sigma'] },
  float: { group: 'Numbers', params: ['min', 'max', 'decimals', 'dist', 'mean', 'std', 'median', 'sigma'] },
  bool: { group: 'Numbers', params: ['p'] },
  choice: { group: 'Categorical', params: ['values', 'weights'] },
  const: { group: 'Categorical', params: ['value'] },
  expr: { group: 'Computed', params: ['expr'], hint: 'e.g. price * quantity, if(amount > 100, "high", "low")' },
  timestamp: { group: 'Time', params: [] },
  date: { group: 'Time', params: [] },
  first_name: { group: 'People', params: [] },
  last_name: { group: 'People', params: [] },
  full_name: { group: 'People', params: [] },
  email: { group: 'People', params: [] },
  username: { group: 'People', params: [] },
  phone: { group: 'People', params: [] },
  age: { group: 'People', params: [] },
  gender: { group: 'People', params: [] },
  job_title: { group: 'People', params: [] },
  city: { group: 'Location', params: [] },
  country: { group: 'Location', params: [] },
  country_code: { group: 'Location', params: [] },
  latitude: { group: 'Location', params: [] },
  longitude: { group: 'Location', params: [] },
  address: { group: 'Location', params: [] },
  zip: { group: 'Location', params: [] },
  ip: { group: 'Device & web', params: [] },
  ipv6: { group: 'Device & web', params: [] },
  device_type: { group: 'Device & web', params: [] },
  os: { group: 'Device & web', params: [] },
  os_version: { group: 'Device & web', params: [] },
  browser: { group: 'Device & web', params: [] },
  screen_resolution: { group: 'Device & web', params: [] },
  user_agent: { group: 'Device & web', params: [] },
  app_version: { group: 'Device & web', params: [] },
  url: { group: 'Device & web', params: [] },
  company: { group: 'Business', params: [] },
  product_name: { group: 'Business', params: [] },
  color: { group: 'Business', params: [] },
  currency: { group: 'Finance', params: [] },
  iban: { group: 'Finance', params: [] },
  account_number: { group: 'Finance', params: [] },
  card_brand: { group: 'Finance', params: [] },
  card_last4: { group: 'Finance', params: [] },
  word: { group: 'Text', params: [] },
  sentence: { group: 'Text', params: [] },
  lorem: { group: 'Text', params: ['words'] },
}

export const DISTS = ['uniform', 'normal', 'lognormal', 'exponential']
export const COUNT_KINDS = ['fixed', 'poisson', 'uniform', 'bernoulli', 'geometric']
