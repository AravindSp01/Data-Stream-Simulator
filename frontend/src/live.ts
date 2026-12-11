// Live metrics pushed by the backend over a WebSocket every 500 ms.
import { useEffect, useState } from 'react'
import type { RunSummary } from './api'

export interface LiveState {
  runs: RunSummary[]
  system: { cpu: number; memory_used_mb: number; process_memory_mb: number } | null
  connected: boolean
}

type Listener = (s: LiveState) => void

let state: LiveState = { runs: [], system: null, connected: false }
const listeners = new Set<Listener>()
let ws: WebSocket | null = null

function connect() {
  const proto = location.protocol === 'https:' ? 'wss' : 'ws'
  ws = new WebSocket(`${proto}://${location.host}/api/ws`)
  ws.onopen = () => set({ ...state, connected: true })
  ws.onclose = () => {
    set({ ...state, connected: false })
    setTimeout(connect, 1500)
  }
  ws.onmessage = (ev) => {
    try {
      const m = JSON.parse(ev.data)
      if (m.type === 'metrics') set({ runs: m.runs, system: m.system, connected: true })
    } catch {
      /* ignore */
    }
  }
}

function set(s: LiveState) {
  state = s
  listeners.forEach((l) => l(s))
}

export function useLive(): LiveState {
  const [s, setS] = useState(state)
  useEffect(() => {
    if (!ws) connect()
    listeners.add(setS)
    return () => {
      listeners.delete(setS)
    }
  }, [])
  return s
}
