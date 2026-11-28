import { mkdtempSync, readFileSync } from 'node:fs'
import { homedir, tmpdir, totalmem } from 'node:os'
import { join } from 'node:path'
import { removeRunnerDirAsync, VibeAcpRuntime } from './acp-runtime.js'

const AUTH_RECOVERY_MS = 15 * 60_000
const QUOTA_RECOVERY_MS = 30 * 60_000
const TRANSPORT_COOLDOWN_MS = 5_000
const EMPTY_RESPONSE_COOLDOWN_MS = 10_000
const ESTIMATED_RUNNER_RSS_BYTES = 220 * 1024 * 1024
const MAX_SAFE_DATE_MS = 8_640_000_000_000_000

export function computeDefaultCapacity(keyCount, hostMemBytes = totalmem()) {
  const memCap = Math.max(8, Math.min(16, Math.floor((hostMemBytes * 0.32) / ESTIMATED_RUNNER_RSS_BYTES)))
  return Math.min(Math.max(8, keyCount * 3), memCap)
}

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
    let rawText
    try {
      rawText = readFileSync(candidate.path, 'utf8')
    } catch (error) {
      if (error.code !== 'ENOENT' || candidate.explicit) throw error
      continue
    }
    let store
    try {
      store = JSON.parse(rawText)
    } catch {
      throw new Error(`Invalid JSON in Mistral pool config: ${candidate.path}`)
    }
    const rawList = Array.isArray(store) ? store : (Array.isArray(store?.keys) ? store.keys : [])
    return rawList
      .filter(k => k && (k.key || k.localLogin) && (k.status ?? 'active') === 'active' &&
        (k.kind ? k.kind === 'vibe' : (k.faceUsd === undefined || k.faceUsd >= 100)))
      .map((k, idx) => ({
        ...k,
        id: k.id || (k.localLogin ? 'local-vibe' : `vibe-${idx + 1}`),
        status: 'active',
      }))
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
    ...raw, denied: new Map(), until: 0, active: 0, input: 0, cached: 0, output: 0,
  }
}

function refreshKeyState(k, now = Date.now()) {
  if (!k) return false
  for (const [m, exp] of k.denied) {
    if (exp <= now) k.denied.delete(m)
  }
  if ((k.status === 'exhausted' || k.status === 'auth_failed') && k.until > 0 && k.until <= now) {
    k.status = 'active'
    k.until = 0
  }
  return k.status === 'active' && k.until <= now
}

export function createPool(subagents = new Set(), diagnostics = { subagentHookMisses: 0 }, rootSessions = new Set()) {
  const keys = accounts().map(toKeyRecord)
  if (!keys.length) throw new Error('No active Vibe key. Set PI_MISTRAL_POOL_KEY_ENVS or configure a Vibe key pool.')
  const defaultCapacity = computeDefaultCapacity(keys.length)
  const maxLiveSessions = limit('PI_MISTRAL_POOL_MAX_SESSIONS', defaultCapacity)
  const maxConcurrentRequests = limit('PI_MISTRAL_POOL_MAX_REQUESTS', defaultCapacity)
  const admissionTimeoutMs = Number(process.env.PI_MISTRAL_POOL_QUEUE_TIMEOUT_MS ?? 0)
  if (!Number.isInteger(admissionTimeoutMs) || admissionTimeoutMs < 0 || admissionTimeoutMs > 2147483647) {
    throw new Error('PI_MISTRAL_POOL_QUEUE_TIMEOUT_MS must be an integer from 0 to 2147483647')
  }
  const pins = new Map()
  const redactText = text => {
    let out = String(text ?? '')
    for (const { key: secret } of keys) {
      if (secret) out = out.replaceAll(secret, '[redacted]')
    }
    return out
  }
  const dir = mkdtempSync(join(tmpdir(), 'pi-mistral-pool-'))
  const pidRegistryDir = join(process.env.PI_MISTRAL_POOL_CACHE_DIR || join(homedir(), '.cache', 'pi-mistral-pool'), 'pids')
  const runtime = new VibeAcpRuntime({
    dshHome: dir, pidRegistryDir, maxLiveSessions, maxConcurrentRequests, admissionTimeoutMs, globalSoftLimit: maxLiveSessions,
    redactText,
    isSubagentSession: id => Boolean(id && (subagents.has(id) || (rootSessions.size > 0 && !rootSessions.has(id)))),
    getUpstream: () => process.env.PI_MISTRAL_POOL_UPSTREAM || 'https://api.mistral.ai',
    getVibeCommand: () => process.env.PI_MISTRAL_POOL_ACP || '',
    resolveImage: block => (typeof block?.data === 'string' && block.data.length > 0 && typeof block?.mimeType === 'string'
      ? { data: block.data, mimeType: block.mimeType }
      : undefined),
    hasEligibleKey(model) {
      const now = Date.now()
      return keys.some(k => refreshKeyState(k, now) && !k.denied.has(model))
    },
    selectVibeKey(affinity, model, current) {
      const now = Date.now()
      const known = k => k && keys.includes(k)
      const eligible = k => known(k) && refreshKeyState(k, now) && !k.denied.has(model)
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
      if (selected && !String(affinity || '').startsWith('p:')) {
        pins.set(affinity, selected)
        if (pins.size > 200) pins.delete(pins.keys().next().value)
      }
      return selected
    },
    requestStarted(key) { key.active++ },
    requestEnded(key) { key.active = Math.max(0, key.active - 1) },
    noteFailure(key, model, error) {
      const message = redactText(error.message)
      error.message = message
      if (error.failure) error.failure.message = message
      if (!key || error.code === 'NO_ACCOUNT' || error.code === 'CONFIG') return false
      const now = Date.now()
      key.lastError = { at: new Date(now).toISOString(), model, code: error.code, message: message.slice(0, 300) }
      switch (error.code) {
        case 'MODEL_DENIED': key.denied.set(model, now + QUOTA_RECOVERY_MS); break
        case 'AUTH':
          key.status = 'auth_failed'
          key.until = Math.max(key.until, now + AUTH_RECOVERY_MS)
          break
        case 'QUOTA':
          key.status = 'exhausted'
          key.until = Math.max(key.until, now + QUOTA_RECOVERY_MS)
          break
        case 'RATE_LIMIT':
          key.until = Math.max(key.until, now + error.failure.providerRetryAfterMs)
          break
        case 'TRANSPORT':
          key.until = Math.max(key.until, now + TRANSPORT_COOLDOWN_MS)
          return true
        case 'EMPTY_RESPONSE':
          key.until = Math.max(key.until, now + EMPTY_RESPONSE_COOLDOWN_MS)
          return true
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
    endSession: id => {
      if (id) pins.delete('h:' + id)
      runtime.endSession(id)
    },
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
          prev.status = 'active'
          prev.until = 0
          prev.denied.clear()
          return prev
        }
        return toKeyRecord(item)
      })
      keys.splice(0, keys.length, ...next)
      for (const [affinity, pinned] of pins) {
        if (!keys.includes(pinned)) pins.delete(affinity)
      }
    },
    status() {
      const now = Date.now()
      return { ...runtime.status(), maxLiveSessions, maxConcurrentRequests, admissionTimeoutMs,
        subagentHookMisses: diagnostics.subagentHookMisses,
        accounts: keys.map(k => {
          refreshKeyState(k, now)
          const cooldownUntil = Number.isFinite(k.until) && k.until > now && k.until <= MAX_SAFE_DATE_MS
            ? new Date(k.until).toISOString()
            : null
          return { id: k.id, status: k.status, inFlight: k.active,
            blockedModels: [...k.denied.keys()], cooldownUntil,
            input: k.input, cachedInput: k.cached, output: k.output, lastError: k.lastError }
        }) }
    },
    async close() {
      await runtime.dispose()
      await removeRunnerDirAsync(dir)
      runtime.cleanupHostPidRegistry?.()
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
    isRootSession(id) { return Boolean(id && state.rootSessions.has(id)) },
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
