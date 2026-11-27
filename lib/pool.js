import { mkdtempSync, readFileSync } from 'node:fs'
import { rm } from 'node:fs/promises'
import { homedir, tmpdir } from 'node:os'
import { join } from 'node:path'
import { VibeAcpRuntime } from './acp-runtime.js'

function defaultPoolCandidates() {
  if (process.env.PI_MISTRAL_POOL_FILE) {
    return [{ path: process.env.PI_MISTRAL_POOL_FILE, explicit: true }]
  }
  const agentDir = process.env.PI_CODING_AGENT_DIR || join(homedir(), '.pi', 'agent')
  return [
    { path: join(agentDir, 'mistral-pool.json'), explicit: false },
    { path: join(homedir(), '.dsh', 'mistral-pool.json'), explicit: false },
  ]
}

function accounts() {
  const names = process.env.PI_MISTRAL_POOL_KEY_ENVS
  if (names) {
    return [...new Set(names.split(',').map(s => s.trim()))].map(id => {
      if (!process.env[id]) throw new Error('Missing Mistral pool credential: ' + id)
      return { id, key: process.env[id], status: 'active' }
    })
  }
  for (const candidate of defaultPoolCandidates()) {
    try {
      const store = JSON.parse(readFileSync(candidate.path, 'utf8'))
      const rawList = Array.isArray(store) ? store : (Array.isArray(store?.keys) ? store.keys : [])
      return rawList
        .filter(k => k && (k.key || k.localLogin) && (k.status ?? 'active') === 'active' &&
          (k.kind ? k.kind === 'vibe' : (k.faceUsd === undefined || k.faceUsd >= 100)))
        .map((k, idx) => ({
          ...k,
          id: k.id || (k.localLogin ? 'local-vibe' : `vibe-${idx + 1}`),
          status: 'active',
        }))
    } catch (error) {
      if (error.code !== 'ENOENT' || candidate.explicit) throw error
    }
  }
  return process.env.MISTRAL_API_KEY
    ? [{ id: 'default', key: process.env.MISTRAL_API_KEY, status: 'active' }]
    : [{ id: 'local-vibe', localLogin: true, status: 'active' }]
}

function limit(name, fallback) {
  const raw = process.env[name]
  if (raw === undefined) return fallback
  const n = Number(raw)
  if (!Number.isSafeInteger(n) || n < 1) throw new Error(name + ' must be a positive integer')
  return n
}

function toKeyRecord(raw) {
  return {
    ...raw, denied: new Set(), until: 0, active: 0, input: 0, cached: 0, output: 0,
  }
}

export function createPool(subagents = new Set(), diagnostics = { subagentHookMisses: 0 }, rootSessions = new Set()) {
  const keys = accounts().map(toKeyRecord)
  if (!keys.length) throw new Error('No active Vibe key. Set PI_MISTRAL_POOL_KEY_ENVS or configure a Vibe key pool.')
  const maxLiveSessions = limit('PI_MISTRAL_POOL_MAX_SESSIONS', 8)
  const maxConcurrentRequests = limit('PI_MISTRAL_POOL_MAX_REQUESTS', 8)
  const admissionTimeoutMs = Number(process.env.PI_MISTRAL_POOL_QUEUE_TIMEOUT_MS ?? 0)
  if (!Number.isInteger(admissionTimeoutMs) || admissionTimeoutMs < 0 || admissionTimeoutMs > 2147483647) {
    throw new Error('PI_MISTRAL_POOL_QUEUE_TIMEOUT_MS must be an integer from 0 to 2147483647')
  }
  const pins = new Map()
  const dir = mkdtempSync(join(tmpdir(), 'pi-mistral-pool-'))
  const pidRegistryDir = join(process.env.PI_MISTRAL_POOL_CACHE_DIR || join(homedir(), '.cache', 'pi-mistral-pool'), 'pids')
  const runtime = new VibeAcpRuntime({
    dshHome: dir, pidRegistryDir, maxLiveSessions, maxConcurrentRequests, admissionTimeoutMs, globalSoftLimit: maxLiveSessions,
    isSubagentSession: id => Boolean(id && (subagents.has(id) || (rootSessions.size > 0 && !rootSessions.has(id)))),
    getUpstream: () => process.env.PI_MISTRAL_POOL_UPSTREAM || 'https://api.mistral.ai',
    getVibeCommand: () => process.env.PI_MISTRAL_POOL_ACP || '',
    resolveImage: block => (typeof block?.data === 'string' && block.data.length > 0 && typeof block?.mimeType === 'string'
      ? { data: block.data, mimeType: block.mimeType }
      : undefined),
    selectVibeKey(affinity, model, current) {
      const known = k => k && keys.includes(k)
      const eligible = k => known(k) && k.status === 'active' && k.until <= Date.now() && !k.denied.has(model)
      if (eligible(current)) return current
      const pinned = pins.get(affinity)
      if (eligible(pinned)) return pinned
      const load = new Map()
      for (const key of pins.values()) {
        if (known(key)) load.set(key, (load.get(key) || 0) + 1)
      }
      const weight = k => Number(k.weight) > 0 ? Number(k.weight) : 1
      const history = k => (load.get(k) || 0) / weight(k)
      const [selected] = keys.filter(eligible).sort((a,b) =>
        (Number(b.priority) || 0) - (Number(a.priority) || 0) ||
        a.active / weight(a) - b.active / weight(b) || history(a) - history(b))
      if (selected) {
        pins.set(affinity, selected)
        if (pins.size > 200) pins.delete(pins.keys().next().value)
      }
      return selected
    },
    requestStarted(key) { key.active++ },
    requestEnded(key) { key.active-- },
    noteFailure(key, model, error) {
      let message = error.message
      for (const { key: secret } of keys) {
        if (secret) message = message.replaceAll(secret, '[redacted]')
      }
      key.lastError = { at: new Date().toISOString(), model, code: error.code, message: message.slice(0, 300) }
      switch (error.code) {
        case 'MODEL_DENIED': key.denied.add(model); break
        case 'AUTH': key.status = 'auth_failed'; break
        case 'QUOTA': key.status = 'exhausted'; break
        case 'RATE_LIMIT':
          key.until = Math.max(key.until, Date.now() + error.failure.providerRetryAfterMs)
          break
        default: return false
      }
      return true
    },
    recordUsage(key, model, usage) {
      key.input += usage.input
      key.cached += usage.cached
      key.output += usage.output
    },
  })
  return {
    stream: options => runtime.stream(options),
    endSession: id => runtime.endSession(id),
    settleMemorySession: id => runtime.settleMemorySession(id),
    reloadAccounts() {
      const fresh = accounts()
      if (!fresh.length) return
      const existingById = new Map(keys.map(k => [k.id, k]))
      const next = fresh.map(item => {
        const prev = existingById.get(item.id)
        if (prev && prev.key === item.key && Boolean(prev.localLogin) === Boolean(item.localLogin)) {
          prev.priority = item.priority
          prev.weight = item.weight
          return prev
        }
        return toKeyRecord(item)
      })
      keys.splice(0, keys.length, ...next)
    },
    status() {
      return { ...runtime.status(), maxLiveSessions, maxConcurrentRequests, admissionTimeoutMs,
        subagentHookMisses: diagnostics.subagentHookMisses,
        accounts: keys.map(k => ({ id: k.id, status: k.status, inFlight: k.active,
          blockedModels: [...k.denied], cooldownUntil: k.until > Date.now() ? new Date(k.until).toISOString() : null,
          input: k.input, cachedInput: k.cached, output: k.output, lastError: k.lastError })) }
    },
    async close() {
      await runtime.dispose()
      await rm(dir, { recursive: true, force: true })
    },
  }
}

// Pi subagent sessions can share one JS process and provider registration.
// Disposing a sibling must never tear down the other sessions' live turns.
const sharedKey = Symbol.for('pi-mistral-pool.runtime.v1')
export function acquirePool(registerCleanup) {
  const state = globalThis[sharedKey] ??= {
    owners: new Set(), subagents: new Set(), rootSessions: new Set(), diagnostics: { subagentHookMisses: 0 }, pool: undefined,
  }
  state.diagnostics ??= { subagentHookMisses: 0 }
  state.rootSessions ??= new Set()
  const owner = Symbol()
  state.owners.add(owner)
  return {
    get() {
      state.pool ??= createPool(state.subagents, state.diagnostics, state.rootSessions)
      if (registerCleanup && !state.unregisterCleanup) {
        state.unregisterCleanup = registerCleanup(id => {
          if (id) {
            state.subagents.delete(id)
            state.rootSessions.delete(id)
            state.pool?.endSession(id)
          }
        })
      }
      return state.pool
    },
    reloadAccounts() { state.pool?.reloadAccounts() },
    noteSubagentHookMiss() { state.diagnostics.subagentHookMisses += 1 },
    settleMemorySession(id) { state.pool?.settleMemorySession(id) },
    hasRootSession() { return state.rootSessions.size > 0 },
    markRootSession(id) {
      if (!id) return
      state.subagents.delete(id)
      state.rootSessions.add(id)
    },
    markSubagent(id) {
      if (!id || state.rootSessions.has(id)) return
      state.subagents.add(id)
    },
    endSession(id) {
      state.subagents.delete(id)
      state.rootSessions.delete(id)
      state.pool?.endSession(id)
    },
    async release() {
      if (!state.owners.delete(owner) || state.owners.size) return
      const pool = state.pool
      state.unregisterCleanup?.()
      state.unregisterCleanup = undefined
      state.pool = undefined
      state.subagents.clear()
      state.rootSessions.clear()
      state.diagnostics.subagentHookMisses = 0
      await pool?.close()
    },
  }
}
