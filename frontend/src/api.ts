// Thin client for the DataSim backend API.

export type Json = any

export interface SimNodeData {
  kind: string
  label: string
  config: Json
  [k: string]: unknown
}

export interface FlowNode {
  id: string
  type?: string
  position: { x: number; y: number }
  data: SimNodeData
  selected?: boolean
  [k: string]: unknown
}

export interface FlowEdge {
  id: string
  source: string
  target: string
  sourceHandle?: string | null
  targetHandle?: string | null
  [k: string]: unknown
}

export interface Project {
  id: string
  name: string
  description: string
  domain: string
  version: number
  created_at?: string
  updated_at?: string
  settings: Json
  workflow: { nodes: FlowNode[]; edges: FlowEdge[] }
}

export interface ProjectMeta {
  id: string
  name: string
  description: string
  domain: string
  version: number
  updated_at: string
  nodes: number
}

export interface Issue {
  level: 'error' | 'warning'
  node?: string | null
  message: string
}

export interface FieldInfo {
  name: string
  type: string
  origin: string
}

export interface Analysis {
  ok: boolean
  issues: Issue[]
  schemas: Record<string, FieldInfo[]>
  estimate: {
    per_node: Record<string, number>
    total_generated: number
    total_written: number
    pool_memory_mb: number
    per_second?: number | null
    warnings: string[]
  }
  order: string[]
}

export interface NodeSummary {
  label: string
  kind: string
  records_in: number
  records_out: number
  errors: number
  status: string
}

export interface LogLine {
  ts: string
  level: string
  node?: string | null
  message: string
}

export interface RunSummary {
  id: string
  project_id: string
  project_name: string
  status: string
  seed: number
  started_at: string
  ended_at?: string | null
  elapsed_secs: number
  generated: number
  written: number
  failed: number
  execution_mode?: string
  nodes?: Record<string, NodeSummary>
  edges?: Record<string, number>
  outputs?: Record<string, string>
  events_per_sec?: number
  written_per_sec?: number
  recent_logs?: LogLine[]
  schemas?: Record<string, { version: number; fields: [string, string][]; at_record: number; note: string }[]>
  interrupted?: boolean
}

async function req<T>(method: string, url: string, body?: unknown): Promise<T> {
  const r = await fetch(url, {
    method,
    headers: body !== undefined ? { 'content-type': 'application/json' } : undefined,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  })
  const text = await r.text()
  let data: any = null
  try {
    data = text ? JSON.parse(text) : null
  } catch {
    data = text
  }
  if (!r.ok) throw new Error((data && data.error) || `${r.status} ${r.statusText}`)
  return data as T
}

export const api = {
  system: () => req<Json>('GET', '/api/system'),
  projects: () => req<ProjectMeta[]>('GET', '/api/projects'),
  project: (id: string) => req<Project>('GET', `/api/projects/${id}`),
  createProject: (name: string, domain = 'custom') => req<Project>('POST', '/api/projects', { name, domain }),
  saveProject: (p: Project) => req<Project>('PUT', `/api/projects/${p.id}`, p),
  deleteProject: (id: string) => req<Json>('DELETE', `/api/projects/${id}`),
  duplicateProject: (id: string) => req<Project>('POST', `/api/projects/${id}/duplicate`),
  importProject: (data: Json) => req<Project>('POST', '/api/projects/import', data),
  versions: (id: string) => req<Json[]>('GET', `/api/projects/${id}/versions`),
  restoreVersion: (id: string, v: number) => req<Project>('POST', `/api/projects/${id}/versions/${v}/restore`),
  templates: () => req<Project[]>('GET', '/api/templates'),
  fromTemplate: (tid: string) => req<Project>('POST', `/api/projects/from-template/${tid}`),
  validate: (p: Project) => req<Analysis>('POST', '/api/validate', p),
  runs: () => req<RunSummary[]>('GET', '/api/runs'),
  run: (id: string) => req<RunSummary>('GET', `/api/runs/${id}`),
  startRun: (project_id: string, overrides?: Json) => req<RunSummary>('POST', '/api/runs', { project_id, overrides: overrides || {} }),
  pause: (id: string) => req<RunSummary>('POST', `/api/runs/${id}/pause`),
  resume: (id: string) => req<RunSummary>('POST', `/api/runs/${id}/resume`),
  stop: (id: string) => req<RunSummary>('POST', `/api/runs/${id}/stop`),
  rerun: (id: string) => req<RunSummary>('POST', `/api/runs/${id}/rerun`),
  deleteRun: (id: string) => req<Json>('DELETE', `/api/runs/${id}`),
  logs: (id: string) => req<LogLine[]>('GET', `/api/runs/${id}/logs`),
  samples: (id: string, q: { node?: string; edge?: string }) =>
    req<Json[]>('GET', `/api/runs/${id}/samples?` + new URLSearchParams(q as Record<string, string>).toString()),
  files: (id: string) => req<{ path: string; size: number }[]>('GET', `/api/runs/${id}/files`),
  preview: (id: string, path: string, limit = 50) =>
    req<Json[]>('GET', `/api/runs/${id}/preview?` + new URLSearchParams({ path, limit: String(limit) })),
  trace: (id: string, q: string) => req<{ query: string; matches: { source: string; record: Json }[] }>('GET', `/api/runs/${id}/trace?q=${encodeURIComponent(q)}`),
  snapshot: (id: string) => req<Project>('GET', `/api/runs/${id}/snapshot`),
  query: (body: { target: 'run' | 'duckdb'; run_id?: string; project_id?: string; sql: string; limit?: number }) =>
    req<{ columns: string[]; rows: Json[]; truncated: boolean }>('POST', '/api/query', body),
  library: () => req<Json[]>('GET', '/api/library'),
  saveLibrary: (item: Json) => req<Json>('POST', '/api/library', item),
  deleteLibrary: (id: string) => req<Json>('DELETE', `/api/library/${id}`),
  infra: (project_id?: string) => req<Json>('GET', '/api/infra' + (project_id ? `?project_id=${project_id}` : '')),
  infraConfig: () => req<Json>('GET', '/api/infra/config'),
  saveInfraConfig: (c: Json) => req<Json>('PUT', '/api/infra/config', c),
  infraAction: (svc: string, action: string) => req<Json>('POST', `/api/infra/${svc}/${action}`),
  infraLogs: (svc: string) => req<string[]>('GET', `/api/infra/${svc}/logs`),
}

export function fmtNum(n: number | undefined | null): string {
  if (n === undefined || n === null || isNaN(n)) return '0'
  const a = Math.abs(n)
  if (a >= 1e9) return (n / 1e9).toFixed(1) + 'B'
  if (a >= 1e6) return (n / 1e6).toFixed(1) + 'M'
  if (a >= 1e4) return (n / 1e3).toFixed(1) + 'K'
  return Math.round(n).toLocaleString()
}

export function fmtBytes(n: number): string {
  if (n >= 1 << 30) return (n / (1 << 30)).toFixed(1) + ' GB'
  if (n >= 1 << 20) return (n / (1 << 20)).toFixed(1) + ' MB'
  if (n >= 1 << 10) return (n / (1 << 10)).toFixed(1) + ' KB'
  return n + ' B'
}

export function fmtDuration(s: number): string {
  if (!s) return '0s'
  if (s < 60) return s.toFixed(1) + 's'
  const m = Math.floor(s / 60)
  if (m < 60) return `${m}m ${Math.round(s % 60)}s`
  return `${Math.floor(m / 60)}h ${m % 60}m`
}

export function uid(prefix = 'n'): string {
  return prefix + '_' + Math.random().toString(36).slice(2, 8)
}
