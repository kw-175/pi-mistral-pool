/**
 * Process, session, and turn orchestration for driving Mistral Vibe (`vibe-acp`)
 * as the ACP execution path of `pi-mistral-pool`.
 *
 * Each active conversation owns an isolated `<cacheDir>/runners/<tag>`
 * workspace (`VIBE_HOME` + scratch `cwd`), talks to `vibe-acp` over stdio JSON-RPC 2.0,
 * and exposes Pi tools through {@link McpBridge} over loopback Streamable HTTP.
 *
 * Built-in Vibe tools are denied via `enabled_tools` so every tool call flows
 * back through Pi's own permission and execution pipeline, while Vibe's
 * `run_typescript` executes with `bypass_tool_permissions = true` (zero
 * `session/request_permission` round-trips). Long-running Pi tools exceeding
 * `relayAfterMs` (45s, safely under Vibe's 60s `run_typescript` limit) hand
 * back a `[PI_RELAY]` token so the model resumes waiting via `pi_await_result`.
 * @module pi-mistral-pool/acp-runtime
 */

import { execFileSync, spawn as spawnNodeChild } from 'node:child_process'
import { createHash, randomBytes, randomUUID } from 'node:crypto'
import {
  accessSync,
  chmodSync,
  constants,
  copyFileSync,
  existsSync,
  lstatSync,
  mkdirSync,
  openSync,
  readSync,
  closeSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmSync,
  writeFileSync,
} from 'node:fs'
import { rm } from 'node:fs/promises'
import { freemem, homedir } from 'node:os'
import { delimiter, dirname, isAbsolute, join } from 'node:path'
import { JsonRpcClosedError, JsonRpcPeer, JsonRpcRemoteError } from './jsonrpc.js'
import { McpBridge } from './mcp-bridge.js'

export const DEFAULT_IDLE_SESSION_TTL_MS = 480_000
export const DEFAULT_SUBAGENT_SESSION_TTL_MS = 45_000
export const LOW_MEMORY_BYTES = 1.5 * 1024 * 1024 * 1024
export const LOW_MEMORY_IDLE_TTL_MS = 60_000
export const SWEEP_INTERVAL_MS = 15_000
export const DEFAULT_MAX_LIVE_SESSIONS = 8
export const DEFAULT_MAX_CONCURRENT_REQUESTS = 8
export const DEFAULT_MAX_IDLE_MS = 900_000
export const DEFAULT_MAX_PARKED_TOOL_MS = 30 * 60_000
/** Idle-evicted conversations whose Vibe session store is kept for `session/load`. */
export const MAX_RESUMABLE_SESSIONS = 64
export const DEFAULT_ADMISSION_TIMEOUT_MS = 0
export const DEFAULT_PARK_SETTLE_MS = 50
export const DEFAULT_PARK_BATCH_MAX_MS = 200
export const DEFAULT_CANCEL_SETTLE_MS = 5_000
export const DEFAULT_RETIRE_GRACE_MS = 2_000
export const DEFAULT_RETIRE_FINAL_WAIT_MS = 2_000
export const DEFAULT_RELAY_AFTER_MS = 45_000
export const DEFAULT_MCP_WARMUP_WAIT_MS = 3_000
export const DEFAULT_GLOBAL_ACP_RESIDENT_SOFT_LIMIT = 8
export const MAX_RETRY_AFTER_MS = 60 * 60_000
// Safety ceiling for one rebuilt prompt frame. Replay never drops history to
// fit: Pi owns compaction, so anything larger is reported as a context
// overflow Pi recognises. 8 MiB stays well under the 16 MiB JSON-RPC line
// limit even after JSON escaping.
export const MAX_REPLAY_BYTES = 8 * 1024 * 1024
export const CONTEXT_OVERFLOW_PREFIX = 'context_length_exceeded: '
export const MAX_TOOL_RESULT_TEXT_BYTES = 256 * 1024
export const REQUEST_IMAGE_MAX_BYTES = 7 * 1024 * 1024
export const AWAIT_TOOL_NAME = 'pi_await_result'
// Seen by Vibe when a parked turn is cancelled so the same session can carry on.
const STEER_TOOL_NOTICE = 'Tool call interrupted: the user sent a new message while Pi was still running this tool. Pi will provide the actual result in the next message; do not call it again.'
const ABORT_TOOL_NOTICE = 'Tool call cancelled: the user interrupted this turn.'
const LATE_RESULTS_HEADER = 'Your previous turn was interrupted while Pi was running the tool call(s) below. Pi has finished them; these are the actual results. Do not repeat these calls.'

const GLOBAL_COORDINATOR_KEY = Symbol.for('dsh.acp.residentCoordinator.v1')
const COMMAND_RESOLVE_RETRY_MS = 60_000
const BRIDGE_KEEPALIVE_MS = 15_000
const MAX_KEY_ATTEMPTS = 6
const EMPTY_INPUT_CONTINUATION = 'Continue the task from the latest tool results above.'
const EFFORT_ORDER = ['off', 'low', 'medium', 'high', 'max']

const KNOWN_MODELS = {
  'zai-glm-5-3': {
    name: 'zai-glm-5-3',
    alias: 'zai-glm-5-3',
    displayName: 'GLM 5.3 (Mistral Hosted)',
    thinkingLevels: ['low', 'high', 'max'],
    supportsImages: false,
    maxContextLength: 1_048_576,
    autoCompactThreshold: 950_000,
  },
  'zai-glm-5-3-flash': {
    name: 'zai-glm-5-3-flash',
    alias: 'zai-glm-5-3-flash',
    displayName: 'GLM 5.3 Flash (Mistral Hosted)',
    thinkingLevels: ['low', 'high', 'max'],
    supportsImages: true,
    maxContextLength: 1_048_576,
    autoCompactThreshold: 950_000,
  },
  'deepseek-v4-1-flash-1017': {
    name: 'deepseek-v4-1-flash-1017',
    alias: 'deepseek-v4-1-flash-1017',
    displayName: 'DeepSeek V4.1 Flash 1017',
    thinkingLevels: ['off', 'low', 'high', 'max'],
    supportsImages: true,
    maxContextLength: 1_048_576,
    autoCompactThreshold: 950_000,
  },
  'mistral-large-4': {
    name: 'mistral-large-4-0',
    alias: 'mistral-large-4',
    displayName: 'Mistral Large 4',
    thinkingLevels: ['low', 'medium', 'high'],
    supportsImages: true,
    maxContextLength: 1_048_576,
    autoCompactThreshold: 950_000,
  },
  'mistral-large-4-0': {
    name: 'mistral-large-4-0',
    alias: 'mistral-large-4-0',
    displayName: 'Mistral Large 4',
    thinkingLevels: ['low', 'medium', 'high'],
    supportsImages: true,
    maxContextLength: 1_048_576,
    autoCompactThreshold: 950_000,
  },
  'mistral-vibe-cli-latest': {
    name: 'mistral-vibe-cli-latest',
    alias: 'mistral-vibe-cli-latest',
    displayName: 'Mistral Medium 3.5',
    thinkingLevels: ['off', 'high'],
    supportsImages: true,
    maxContextLength: 262_144,
    autoCompactThreshold: 240_000,
  },
  'mistral-medium-latest': {
    name: 'mistral-medium-latest',
    alias: 'mistral-medium-latest',
    displayName: 'Mistral Medium 3.5',
    thinkingLevels: ['off', 'high'],
    supportsImages: true,
    maxContextLength: 262_144,
    autoCompactThreshold: 240_000,
  },
}

const CHILD_ENV_ALLOWLIST = [
  'PATH',
  'HOME',
  'TMPDIR',
  'LANG',
  'LC_ALL',
  'LC_CTYPE',
  'HTTP_PROXY',
  'HTTPS_PROXY',
  'ALL_PROXY',
  'NO_PROXY',
  'http_proxy',
  'https_proxy',
  'all_proxy',
  'no_proxy',
  'NODE_EXTRA_CA_CERTS',
  'SSL_CERT_FILE',
  'SSL_CERT_DIR',
  'SYSTEMROOT',
  'COMSPEC',
  'PATHEXT',
  'WINDIR',
  'TEMP',
  'TMP',
  'USERPROFILE',
  'APPDATA',
  'LOCALAPPDATA',
]

function isRecord(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function digestValue(value) {
  return createHash('sha256').update(typeof value === 'string' ? value : JSON.stringify(value)).digest('hex')
}

function delay(ms, signal) {
  if (ms <= 0) return Promise.resolve(true)
  return new Promise((resolve) => {
    const onAbort = () => {
      clearTimeout(timer)
      resolve(false)
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort)
      resolve(true)
    }, ms)
    timer.unref?.()
    if (signal?.aborted) {
      clearTimeout(timer)
      resolve(false)
      return
    }
    signal?.addEventListener('abort', onAbort, { once: true })
  })
}

function deferred() {
  let resolve
  let reject
  const promise = new Promise((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

class AsyncQueue {
  constructor() {
    this.items = []
    this.waiters = []
  }

  push(item) {
    if (this.waiters.length > 0) {
      const waiter = this.waiters.shift()
      waiter(true)
    }
    this.items.push(item)
  }

  shift() {
    return this.items.shift()
  }

  peek() {
    return this.items[0]
  }

  wait(signal, timeoutMs) {
    if (this.items.length > 0) return Promise.resolve(true)
    if (signal?.aborted) return Promise.resolve(false)
    if (timeoutMs !== undefined && timeoutMs <= 0) return Promise.resolve(false)
    return new Promise((resolve) => {
      let timer
      let settled = false
      const settle = (ok) => {
        if (settled) return
        settled = true
        if (timer !== undefined) clearTimeout(timer)
        signal?.removeEventListener('abort', onAbort)
        const idx = this.waiters.indexOf(onPush)
        if (idx >= 0) this.waiters.splice(idx, 1)
        resolve(ok)
      }
      const onPush = () => settle(true)
      const onAbort = () => settle(false)
      this.waiters.push(onPush)
      signal?.addEventListener('abort', onAbort, { once: true })
      if (timeoutMs !== undefined && timeoutMs > 0) {
        timer = setTimeout(() => settle(false), timeoutMs)
        timer.unref?.()
      }
    })
  }
}

class KeyedMutex {
  constructor() {
    this.tails = new Map()
  }

  async acquire(key, timeoutMs, signal) {
    const prev = this.tails.get(key) ?? Promise.resolve()
    const gate = deferred()
    const nextTail = prev.then(() => gate.promise, () => gate.promise)
    this.tails.set(key, nextTail)

    const acquired = await Promise.race([
      prev.then(() => true, () => true),
      delay(timeoutMs, signal).then(() => false),
    ])
    if (!acquired) {
      gate.resolve()
      if (this.tails.get(key) === nextTail) this.tails.delete(key)
      throw new AcpError(
        signal?.aborted ? 'Request aborted' : `Timed out waiting for conversation lock (${timeoutMs}ms)`,
        signal?.aborted ? 'ABORTED' : 'TIMEOUT',
      )
    }
    let released = false
    return () => {
      if (released) return
      released = true
      gate.resolve()
      if (this.tails.get(key) === nextTail) this.tails.delete(key)
    }
  }
}

class Semaphore {
  constructor(limit) {
    this.limit = Math.max(1, limit)
    this.used = 0
    this.waiters = []
    this.disposed = false
  }

  async acquire(timeoutMs, signal) {
    if (this.disposed || signal?.aborted) return false
    if (this.used < this.limit) {
      this.used += 1
      return true
    }
    return new Promise((resolve) => {
      let timer
      let done = false
      const entry = {
        grant: () => {
          if (done) return
          done = true
          if (timer !== undefined) clearTimeout(timer)
          signal?.removeEventListener('abort', onAbort)
          this.used += 1
          resolve(true)
        },
        cancel: () => {
          if (done) return
          done = true
          if (timer !== undefined) clearTimeout(timer)
          signal?.removeEventListener('abort', onAbort)
          const idx = this.waiters.indexOf(entry)
          if (idx >= 0) this.waiters.splice(idx, 1)
          resolve(false)
        },
      }
      const onAbort = () => entry.cancel()
      this.waiters.push(entry)
      signal?.addEventListener('abort', onAbort, { once: true })
      if (timeoutMs > 0) {
        timer = setTimeout(() => entry.cancel(), timeoutMs)
        timer.unref?.()
      }
    })
  }

  release() {
    this.used = Math.max(0, this.used - 1)
    while (this.waiters.length > 0 && this.used < this.limit && !this.disposed) {
      const next = this.waiters.shift()
      next.grant()
    }
  }

  dispose() {
    this.disposed = true
    while (this.waiters.length > 0) {
      this.waiters.shift().cancel()
    }
  }
}

/** Error carrying a DSH-compatible `code` and optional `failure` snapshot. */
export class AcpError extends Error {
  /**
   * @param {string} message - diagnostic message.
   * @param {string} code - DSH `LlmFailure.code`.
   * @param {{ status?: number, providerRetryAfterMs?: number, cause?: unknown }} [extra] - optional metadata.
   */
  constructor(message, code, extra = {}) {
    super(message, extra.cause !== undefined ? { cause: extra.cause } : undefined)
    this.name = 'AcpError'
    this.code = code
    this.failure = {
      message,
      code,
      ...(extra.status !== undefined ? { status: extra.status } : {}),
      ...(extra.providerRetryAfterMs !== undefined ? { providerRetryAfterMs: extra.providerRetryAfterMs } : {}),
    }
  }
}

function toFailure(error, signal, redactText) {
  const scrub = (msg) => (typeof redactText === 'function' ? redactText(msg) : String(msg ?? ''))
  if (signal?.aborted) {
    return { kind: 'aborted', failure: { message: 'Request aborted', code: 'ABORTED' } }
  }
  if (error instanceof AcpError) {
    return {
      kind: error.code === 'ABORTED' ? 'aborted' : 'error',
      failure: { ...error.failure, message: scrub(error.failure?.message ?? error.message) },
    }
  }
  const message = scrub(error instanceof Error ? error.message : String(error))
  const code = typeof error?.code === 'string' && error.code.length > 0 ? error.code : 'PROVIDER_ERROR'
  return { kind: code === 'ABORTED' ? 'aborted' : 'error', failure: { message, code } }
}

/**
 * Shared global ACP resident coordinator (`Symbol.for('dsh.acp.residentCoordinator.v1')`)
 * matching `dsh-llm-codebuddy-acp` and `dsh-llm-cursor-acp`.
 */
function residentCoordinator() {
  const g = globalThis
  let state = g[GLOBAL_COORDINATOR_KEY]
  if (!state) {
    state = { providers: new Map() }
    g[GLOBAL_COORDINATOR_KEY] = state
  }
  return state
}

function registerResidentProvider(id, hooks) {
  const state = residentCoordinator()
  state.providers.set(id, hooks)
  return () => { state.providers.delete(id) }
}

function rebalanceGlobalResidents(softLimit = DEFAULT_GLOBAL_ACP_RESIDENT_SOFT_LIMIT) {
  const state = residentCoordinator()
  let total = 0
  for (const hooks of state.providers.values()) total += hooks.countLive()
  let evicted = 0
  while (total > softLimit) {
    let bestHooks
    let oldest = Number.POSITIVE_INFINITY
    for (const hooks of state.providers.values()) {
      const candidate = hooks.oldestIdleAt()
      if (candidate !== undefined && candidate < oldest) {
        oldest = candidate
        bestHooks = hooks
      }
    }
    if (!bestHooks || !bestHooks.evictOldestIdle()) break
    total -= 1
    evicted += 1
  }
  return evicted
}

/** Resolve the `vibe-acp` executable path. */
export function resolveVibeBinary(configured = '', options = {}) {
  const platform = options.platform ?? process.platform
  const defaultProbe = (p) => {
    if (!existsSync(p)) return false
    if (platform === 'win32') return true
    try {
      accessSync(p, constants.X_OK)
      return true
    } catch {
      return false
    }
  }
  const exists = options.exists ?? defaultProbe
  const trimmed = typeof configured === 'string' ? configured.trim() : ''
  if (trimmed.length > 0) {
    if (!isAbsolute(trimmed)) throw new AcpError(`mistral-vibe-acp: vibeCommand must be an absolute path, got ${trimmed}`, 'CONFIG')
    if (!exists(trimmed)) throw new AcpError(`mistral-vibe-acp: configured vibe-acp binary not found at ${trimmed}`, 'CONFIG')
    return trimmed
  }
  const home = options.home ?? homedir()
  const env = options.env ?? process.env
  const candidates = []
  if (platform === 'win32') {
    candidates.push(join(home, '.local', 'bin', 'vibe-acp.exe'))
    candidates.push(join(home, '.cargo', 'bin', 'vibe-acp.exe'))
    for (const dir of (env.PATH ?? '').split(';')) {
      const p = dir.trim()
      if (!p) continue
      candidates.push(join(p, 'vibe-acp.exe'))
    }
  } else {
    candidates.push(
      join(home, '.local', 'bin', 'vibe-acp'),
      '/opt/homebrew/bin/vibe-acp',
      '/usr/local/bin/vibe-acp',
      join(home, '.cargo', 'bin', 'vibe-acp'),
    )
    for (const dir of (env.PATH ?? '').split(delimiter)) {
      if (dir) candidates.push(join(dir, 'vibe-acp'))
    }
  }
  const found = candidates.find((p) => exists(p))
  if (!found) {
    throw new AcpError(
      '未找到本机 vibe-acp 可执行文件，请先安装 mistral-vibe（uv tool install mistral-vibe）或在设置中指定绝对路径。',
      'CONFIG',
    )
  }
  return found
}

function memoizeCommandResolver() {
  let cached
  return (configured) => {
    const key = typeof configured === 'string' ? configured.trim() : ''
    if (cached && cached.key === key) {
      if (cached.value) return cached.value
      if (Date.now() - cached.at < COMMAND_RESOLVE_RETRY_MS && cached.error) throw cached.error
    }
    try {
      const value = resolveVibeBinary(key)
      cached = { key, value, at: Date.now() }
      return value
    } catch (error) {
      cached = { key, value: '', error, at: Date.now() }
      throw error
    }
  }
}

/** Build a scrubbed child environment for `vibe-acp` with `VIBE_HOME` and `MISTRAL_API_KEY`. */
export function buildVibeChildEnv({ vibeHome, apiKey, extraEnv = {}, base = process.env, platform = process.platform }) {
  const keep = new Set(CHILD_ENV_ALLOWLIST)
  const keepUpper = new Set(CHILD_ENV_ALLOWLIST.map((k) => k.toUpperCase()))
  const env = {}
  for (const key of Object.keys(base)) {
    const allowed = platform === 'win32' ? keepUpper.has(key.toUpperCase()) : keep.has(key)
    if (!allowed) env[key] = undefined
  }
  for (const key of CHILD_ENV_ALLOWLIST) {
    if (base[key] !== undefined) env[key] = base[key]
  }
  env.HOME = homedir()
  if (platform === 'win32') env.USERPROFILE = homedir()
  for (const [k, v] of Object.entries(extraEnv)) {
    if (typeof v === 'string') env[k] = v
  }
  const ensureNoProxy = (val) => {
    const items = String(val ?? '').split(',').map((s) => s.trim()).filter(Boolean)
    for (const host of ['127.0.0.1', 'localhost']) {
      if (!items.includes(host)) items.push(host)
    }
    return items.join(',')
  }
  env.NO_PROXY = ensureNoProxy(env.NO_PROXY ?? env.no_proxy)
  env.no_proxy = ensureNoProxy(env.no_proxy ?? env.NO_PROXY)
  env.VIBE_HOME = vibeHome
  env.MISTRAL_API_KEY = apiKey
  return env
}

/** Map a requested DSH reasoning effort to the nearest Vibe-supported effort for `modelId`. */
export function resolveModelSpec(modelId) {
  const raw = String(modelId || 'zai-glm-5-3').trim()
  if (KNOWN_MODELS[raw]) return KNOWN_MODELS[raw]
  throw new Error('Unsupported Mistral pool model: ' + raw)
}

/** Tokens kept free between Pi's advertised window and Vibe's own auto-compaction. */
export const PI_COMPACTION_HEADROOM_TOKENS = 16_000

/**
 * Context window advertised to Pi. Kept below Vibe's `auto_compact_threshold`
 * so Pi compacts first: if Vibe compacted on its own, it would discard history
 * Pi still believes the model can see.
 */
export function piContextWindow(spec) {
  const vibeLimit = Math.min(spec.maxContextLength, spec.autoCompactThreshold ?? spec.maxContextLength)
  return Math.max(1, vibeLimit - PI_COMPACTION_HEADROOM_TOKENS)
}

/** Map a DSH reasoning effort to the nearest level supported by the model spec. */
export function resolveVibeEffort(requested, supportedLevels) {
  const levels = Array.isArray(supportedLevels) && supportedLevels.length > 0 ? supportedLevels : ['max']
  let normalized = typeof requested === 'string' ? requested.trim().toLowerCase() : ''
  if (normalized === 'minimal') normalized = 'low'
  if (normalized === 'xhigh') normalized = 'max'
  if (!normalized) normalized = levels.includes('max') ? 'max' : (levels.includes('high') ? 'high' : levels[levels.length - 1])
  if (levels.includes(normalized)) return normalized
  const targetIdx = EFFORT_ORDER.indexOf(normalized)
  if (targetIdx < 0) return levels[levels.length - 1]
  let best = levels[0]
  let bestDist = Infinity
  for (const candidate of levels) {
    const dist = Math.abs(EFFORT_ORDER.indexOf(candidate) - targetIdx)
    if (dist <= bestDist) {
      bestDist = dist
      best = candidate
    }
  }
  return best
}

/** Normalize an upstream URL into the `/v1` `api_base` expected by Vibe's Mistral provider. */
export function resolveMistralApiBase(upstream) {
  const clean = String(upstream || 'https://api.mistral.ai').trim().replace(/\/+$/, '')
  return clean.endsWith('/v1') ? clean : `${clean}/v1`
}

/** Compute Vibe's deterministic `programmatic_name` mapping from `_mcp_naming.py`. */
export function vibeGroupName(serverName) {
  const normalized = String(serverName || 'pi').replace(/[^A-Za-z0-9_$]/g, '_') || '_'
  return `mcp_${normalized}`
}

/** Map DSH tool names to Vibe TypeScript property identifiers (`_mcp_naming._tool_names`). */
export function vibeProgrammaticNames(tools) {
  const rawNames = [...new Set((tools ?? []).map((t) => String(t.name)))].sort()
  const normalizeId = (val) => {
    let s = String(val || '').replace(/[^A-Za-z0-9_$]/g, '_') || '_'
    if (/^[0-9]/.test(s)) s = `_${s}`
    return s
  }
  const isIdentifier = (val) => /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(val)
  const candidates = new Map(rawNames.map((r) => [r, normalizeId(r)]))
  const counts = new Map()
  for (const c of candidates.values()) counts.set(c, (counts.get(c) ?? 0) + 1)
  const used = new Set()
  const result = new Map()
  for (const raw of rawNames) {
    const candidate = candidates.get(raw)
    if (isIdentifier(raw) && raw === candidate) {
      result.set(raw, raw)
      used.add(raw)
      continue
    }
    if ((counts.get(candidate) ?? 0) === 1 && !used.has(candidate)) {
      result.set(raw, candidate)
      used.add(candidate)
      continue
    }
    const digest = createHash('sha256').update(raw, 'utf8').digest('hex')
    let len = 8
    while (len <= digest.length) {
      const next = `${candidate}_${digest.slice(0, len)}`
      if (!used.has(next)) {
        result.set(raw, next)
        used.add(next)
        break
      }
      len += 1
    }
  }
  return result
}

/** Normalize a DSH `ToolSchema.parameters` into a JSON Schema object Vibe accepts. */
export function normalizeToolInputSchema(parameters) {
  if (!isRecord(parameters)) return { type: 'object', properties: {} }
  return { ...parameters, type: 'object', properties: isRecord(parameters.properties) ? parameters.properties : {} }
}

function summarizeParams(schema) {
  const props = isRecord(schema?.properties) ? Object.entries(schema.properties) : []
  if (props.length === 0) return '{}'
  const req = new Set(Array.isArray(schema?.required) ? schema.required : [])
  const items = props.slice(0, 8).map(([name, def]) => {
    const t = typeof def?.type === 'string' ? def.type : 'any'
    return `${name}${req.has(name) ? '*' : ''}: ${t}`
  })
  if (props.length > 8) items.push(`+${props.length - 8} more`)
  return `{ ${items.join(', ')} }`
}

/** Render the compact `<pi_tool_catalog>` block telling the model exact `run_typescript` call paths. */
export function formatToolCatalog(tools, serverName) {
  if (!Array.isArray(tools) || tools.length === 0) return ''
  const group = vibeGroupName(serverName)
  const names = vibeProgrammaticNames(tools)
  const lines = [
    '<pi_tool_catalog>',
    `Use \`run_typescript\` to call Pi tools: always \`return await tools.${group}.<name>(args)\` so \`run_typescript\` returns the tool output instead of \`null\`.`,
    `When calling multiple independent tools (e.g. spawning parallel \`Agent\` subagents or reading several files), batch them in one call with \`return await Promise.all([...])\`.`,
  ]
  for (const tool of tools) {
    const prog = names.get(tool.name) ?? tool.name
    const desc = String(tool.description || '').replace(/\s+/g, ' ').trim().slice(0, 140)
    const params = summarizeParams(tool.inputSchema)
    lines.push(`- await tools.${group}.${prog}(${params})${desc ? ` — ${desc}` : ''}`)
  }
  lines.push('</pi_tool_catalog>')
  return lines.join('\n')
}

function tomlString(value) {
  return JSON.stringify(String(value ?? ''))
}

function tomlStringArray(items) {
  return `[${items.map(tomlString).join(', ')}]`
}

function buildModelsToml(spec) {
  const entries = new Map()
  for (const item of [
    KNOWN_MODELS['zai-glm-5-3'],
    KNOWN_MODELS['zai-glm-5-3-flash'],
    KNOWN_MODELS['deepseek-v4-1-flash-1017'],
    KNOWN_MODELS['mistral-large-4'],
    KNOWN_MODELS['mistral-medium-latest'],
    KNOWN_MODELS['mistral-vibe-cli-latest'],
    spec,
  ]) {
    entries.set(item.alias, item)
  }
  return [...entries.values()]
    .map((m) => {
      const defaultThinking = m.thinking
        ?? (m.thinkingLevels.includes('max') ? 'max' : (m.thinkingLevels.includes('high') ? 'high' : (m.thinkingLevels[m.thinkingLevels.length - 1] ?? 'off')))
      return [
        '[[models]]',
        `name = ${tomlString(m.name)}`,
        `provider = "mistral"`,
        `alias = ${tomlString(m.alias)}`,
        `display_name = ${tomlString(m.displayName)}`,
        `thinking = ${tomlString(defaultThinking)}`,
        `thinking_levels = ${tomlStringArray(m.thinkingLevels)}`,
        `supports_images = ${m.supportsImages ? 'true' : 'false'}`,
        `max_context_length = ${m.maxContextLength}`,
        `auto_compact_threshold = ${m.autoCompactThreshold}`,
      ].join('\n')
    })
    .join('\n\n')
}

/** Write isolated `VIBE_HOME` config, custom `pi-bridge` agent profile, and cached discovery files. */
export function prepareRunnerVibeHome({ vibeHome, upstream, modelId, effort, serverName, copyDotEnv = false, sessionStoreDir = '', sourceVibeHome = join(homedir(), '.vibe') }) {
  mkdirSync(vibeHome, { recursive: true, mode: 0o700 })
  mkdirSync(join(vibeHome, 'prompts'), { recursive: true })
  mkdirSync(join(vibeHome, 'agents'), { recursive: true })

  const sharedFiles = copyDotEnv ? ['model_catalog_cache.json', '.env'] : ['model_catalog_cache.json']
  for (const cacheFile of sharedFiles) {
    const src = join(sourceVibeHome, cacheFile)
    const dst = join(vibeHome, cacheFile)
    if (existsSync(src) && !existsSync(dst)) {
      try {
        copyFileSync(src, dst)
        if (cacheFile === '.env') chmodSync(dst, 0o600)
      } catch { /* cache copy is best-effort */ }
    }
  }

  const group = vibeGroupName(serverName || 'pi')
  const bridgePrompt = serverName
    ? [
        'You are the model backend of a Pi coding agent session. Pi owns the conversation, tools, and permissions.',
        `All Pi tools are async functions exposed through \`run_typescript\` on \`tools.${group}.<tool>(args)\`. Always write \`return await tools.${group}.<tool>(args)\` (or \`return await Promise.all([...])\` for parallel calls) so \`run_typescript\` returns the result rather than \`null\`. Built-in local Vibe tools (read_file, write_file, edit, bash, skill) are disabled/denied and must not be called.`,
        'If a tool returns a `[PI_RELAY]` notice indicating it is still running in Pi, do NOT call the original tool again; immediately call `return await tools.' + group + '.' + AWAIT_TOOL_NAME + '({ call_id })` to await its completion.',
        'The first prompt opens with `<pi_context>` (complete system prompt and tool catalog) and optional `<pi_history>` (read-only log of earlier turns). Entries like `<history_call>` and `<history_result>` inside `<pi_history>` are historical records only — never emit XML tool-call markup as plain text; always invoke tools via `run_typescript`. Continue from the latest user or tool input without repeating finished work.',
      ].join('\n')
    : [
        'You are the model backend of a Pi coding agent session. Pi owns the conversation and permissions.',
        'No external tools are enabled for this session, and built-in local Vibe tools are disabled. Answer directly without calling tools.',
        'The first prompt opens with `<pi_context>` and optional `<pi_history>` (read-only log of earlier turns). Continue from the latest user input without repeating finished work.',
      ].join('\n')
  writeFileSync(join(vibeHome, 'prompts', 'pi_bridge.md'), `${bridgePrompt}\n`, 'utf8')

  writeFileSync(
    join(vibeHome, 'agents', 'pi-bridge.toml'),
    [
      'display_name = "Pi Bridge"',
      'description = "Pi coding agent model backend"',
      'safety = "yolo"',
      'system_prompt_id = "pi_bridge"',
    ].join('\n') + '\n',
    'utf8',
  )

  const baseSpec = resolveModelSpec(modelId)
  const resolvedEffort = resolveVibeEffort(effort, baseSpec.thinkingLevels)
  const spec = { ...baseSpec, thinking: resolvedEffort }
  const apiBase = resolveMistralApiBase(upstream)
  const enabledList = serverName ? [`${serverName}_*`] : ['__pi_no_tools__']

  const configToml = [
    `active_model = ${tomlString(spec.alias)}`,
    'default_agent = "pi-bridge"',
    'bypass_tool_permissions = true',
    'enable_auto_approve = true',
    `enabled_tools = ${tomlStringArray(enabledList)}`,
    'enable_subagents = false',
    'enable_background_processes = false',
    'include_project_context = false',
    'include_prompt_detail = false',
    'include_commit_signature = false',
    'enable_model_catalog = false',
    'enable_telemetry = false',
    'enable_update_checks = false',
    'enable_auto_update = false',
    'api_retry_max_elapsed_time = 0.0',
    '',
    '[experiments]',
    'enable = false',
    '',
    '[session_logging]',
    ...(sessionStoreDir ? ['enabled = true', `save_dir = ${tomlString(sessionStoreDir)}`] : ['enabled = false']),
    'generate_titles = false',
    '',
    '[[providers]]',
    'name = "mistral"',
    `api_base = ${tomlString(apiBase)}`,
    'api_key_env_var = "MISTRAL_API_KEY"',
    'backend = "mistral"',
    'preserve_api_base = true',
    '',
    buildModelsToml(spec),
    '',
  ].join('\n')

  const configPath = join(vibeHome, 'config.toml')
  writeFileSync(configPath, configToml, 'utf8')
  try { chmodSync(configPath, 0o600) } catch { /* best-effort */ }
  return { spec, resolvedEffort }
}

export function mapAcpError(error) {
  if (error instanceof AcpError) return error
  const rpc = error instanceof JsonRpcRemoteError ? error.rpc : {}
  const msg = rpc.message ?? error?.message ?? String(error)
  if (
    error instanceof JsonRpcClosedError
    || /server disconnected|connection (?:reset|closed|aborted|refused|terminated)|socket hang up|\b(?:ECONNRESET|ECONNREFUSED|EPIPE|ECONNABORTED|ENETUNREACH|EAI_AGAIN)\b|fetch failed|network error|broken pipe|unexpected eof|temporarily unavailable|\bhttp\s*(?:502|503|504)\b/i.test(msg)
  ) {
    return new AcpError(msg, 'TRANSPORT')
  }
  if (rpc.code === -31003 || rpc.code === -31004) return new AcpError(msg, 'CONTEXT_WINDOW_EXCEEDED')
  if (rpc.code === -31005) return new AcpError(msg, 'REFUSAL')
  if (rpc.code === -31007 || rpc.code === -31008) return new AcpError(msg, 'INVALID_REQUEST')
  if (rpc.code === -31001 || rpc.data?.status === 429 || /\bhttp\s*429\b|\bstatus[:= ]+429\b|\(429\)|too many requests|rate[-_ ]?limit/i.test(msg)) {
    const seconds = Number(rpc.data?.retry_after ?? msg.match(/\bretry[-_ ]after\s*[:=]\s*(\d+)/i)?.[1])
    const providerRetryAfterMs = seconds > 0 && Number.isFinite(seconds)
      ? Math.min(Math.max(1_000, seconds * 1000), MAX_RETRY_AFTER_MS)
      : 30_000
    return new AcpError(msg, 'RATE_LIMIT', { status: 429, providerRetryAfterMs })
  }
  const has402 = rpc.data?.status === 402 || /\bhttp\s*402\b|\bstatus[:= ]+402\b|\(402\)/i.test(msg)
  if (has402 || /insufficient (?:credits|balance)|(?:quota|credits?|budget|allowance|usage[- ]limit)[ -]?(?:exhausted|exceeded|reached)|monthly.{0,30}(?:allowance|limit|budget)/i.test(msg)) {
    return new AcpError(msg, 'QUOTA', { status: 402 })
  }
  const hasAuthHint = rpc.data?.status === 401 || /\bhttp\s*401\b|\bstatus[:= ]+401\b|\(401\)|invalid (?:api[ -]?)?key|credential.{0,24}rejected|sign[- ]?in.{0,24}(?:expired|rejected)|missing api key|unauthenticated|unauthorized/i.test(msg)
  const hasModelDeniedHint = /model.{0,50}(?:not permitted|not supported|access denied|permission denied)|does not have access to model/i.test(msg)
  if (hasModelDeniedHint) {
    return new AcpError(msg, 'MODEL_DENIED', { status: 403 })
  }
  if (rpc.code === -31002 || hasAuthHint) {
    return new AcpError(msg, 'AUTH', { status: 401 })
  }
  if (/timeout|timed out/i.test(msg)) return new AcpError(msg, 'TIMEOUT')
  return new AcpError(msg, 'PROVIDER_ERROR', { cause: error })
}

function reclaimable(conv) {
  return !conv.inRequest && !conv.turn?.pendingCalls.size &&
    (!conv.turn || conv.turn.finished || conv.turn.settled)
}

function splitSystem(options) {
  const parts = []
  if (typeof options.system === 'string' && options.system.length > 0) parts.push(options.system)
  let index = 0
  const messages = Array.isArray(options.messages) ? options.messages : []
  for (const msg of messages) {
    if (msg?.role !== 'system') break
    parts.push(textOf(msg.content))
    index += 1
  }
  return { system: parts.filter(Boolean).join('\n\n'), messages: messages.slice(index) }
}

function textOf(content) {
  if (typeof content === 'string') return content
  if (!Array.isArray(content)) return ''
  return content.filter((b) => b?.type === 'text').map((b) => String(b.text ?? '')).join('')
}

function sanitizeTranscript(text) {
  return String(text ?? '')
    .replaceAll('<pi_context>', '<pi_·context>')
    .replaceAll('<pi_tool_catalog>', '<pi_·tool_catalog>')
    .replaceAll('<pi_history>', '<pi_·history>')
    .replaceAll('</pi_', '</pi_·')
}

function formatFileHandleText(ref, readonlyPath) {
  const id = String(ref?.attachmentId ?? '')
  const short = id.startsWith('sha256:') ? id.slice(7, 15) : id.slice(0, 8)
  const name = JSON.stringify(String(ref?.name ?? 'file'))
  const bytes = Number(ref?.bytes ?? 0)
  const identity = `File ${name} (${bytes} bytes, sha256:${short})`
  if (!readonlyPath) {
    return `[${identity} was uploaded, but the current execution environment cannot access a readable path. Report that limitation if its contents are needed; do not claim to have read it.]`
  }
  return `[${identity}: verbatim read-only copy saved at ${JSON.stringify(readonlyPath)}. Read that path with your file tools when its contents are needed; copy it to a writable location before modifying it.]`
}

function textOnlyImageFallback(ref, mimeType) {
  const id = String(ref?.attachmentId ?? '')
  const short = id.startsWith('sha256:') ? id.slice(7, 15) : id.slice(0, 8)
  const label = short ? `attachment sha256:${short}` : (mimeType ? `mime ${mimeType}` : 'inline image')
  return `[image omitted because this model accepts text only; ${label}]`
}

function oversizedImageFallback(img) {
  if (!img || typeof img.data !== 'string') return null
  const cleanLen = img.data.replace(/=+$/, '').length
  const approxBytes = Math.floor((cleanLen * 3) / 4)
  if (approxBytes > REQUEST_IMAGE_MAX_BYTES) {
    return `[image omitted: attachment (${approxBytes} bytes) exceeds ACP limit (${REQUEST_IMAGE_MAX_BYTES} bytes)]`
  }
  return null
}

function renderBlocks(content, resolveFilePath) {
  if (typeof content === 'string') return content
  if (!Array.isArray(content)) return ''
  const parts = []
  for (const block of content) {
    if (!block) continue
    switch (block.type) {
      case 'text':
        if (block.text) parts.push(String(block.text))
        break
      case 'image':
        parts.push(`[image ${block.attachment?.attachmentId ?? block.mimeType ?? 'inline'}${block.offloaded ? ' (offloaded)' : ''}]`)
        break
      case 'file':
        parts.push(formatFileHandleText(block.attachment, resolveFilePath?.(block.attachment)))
        break
      case 'tool-addition':
        parts.push(`[tool added: ${block.toolName}]`)
        break
      case 'tool-removal':
        parts.push(`[tool removed: ${block.toolName}]`)
        break
      default:
        break
    }
  }
  return parts.join('\n')
}

function renderTranscript(messages, resolveFilePath) {
  const lines = []
  for (const msg of messages) {
    if (!msg) continue
    switch (msg.role) {
      case 'user':
        lines.push(`<user>\n${renderBlocks(msg.content, resolveFilePath)}\n</user>`)
        break
      case 'assistant': {
        const text = renderBlocks((msg.content ?? []).filter((b) => b?.type !== 'tool-call' && b?.type !== 'reasoning'), resolveFilePath)
        if (text) lines.push(`<assistant>\n${text}\n</assistant>`)
        for (const block of msg.content ?? []) {
          if (block?.type === 'tool-call') {
            lines.push(`<history_call id="${block.id}" name="${block.name}">\n${block.arguments}\n</history_call>`)
          }
        }
        break
      }
      case 'tool':
        lines.push(`<history_result id="${msg.toolCallId}"${msg.isError ? ' error="true"' : ''}>\n${renderBlocks(msg.content, resolveFilePath)}\n</history_result>`)
        break
      case 'developer': {
        const text = renderBlocks(msg.content, resolveFilePath)
        if (text) lines.push(`<harness_notice>\n${text}\n</harness_notice>`)
        break
      }
      case 'system':
        lines.push(`<system_update>\n${renderBlocks(msg.content, resolveFilePath)}\n</system_update>`)
        break
      default:
        break
    }
  }
  return sanitizeTranscript(lines.join('\n\n'))
}

function contextBlock(system, tools, serverName) {
  const catalog = formatToolCatalog(tools, serverName)
  const parts = [
    'You are the primary model of a Pi coding agent session. Pi owns the conversation, tools, and permissions.',
    tools.length > 0
      ? `Execute Pi tools inside \`run_typescript\` via \`return await tools.${vibeGroupName(serverName)}.<name>(args)\` (and use \`return await Promise.all([...])\` when invoking multiple independent tools in parallel). Built-in local Vibe tools (read_file, write_file, edit, bash, skill) are denied; never emit XML tool-call markup as plain text.`
      : 'No tools are provided for this request. Answer directly without calling tools.',
  ]
  if (catalog) parts.push(catalog)
  if (system) parts.push(system)
  return `<pi_context>\n${parts.join('\n\n')}\n</pi_context>\n\n`
}

async function toPromptBlocks(messages, supportsImages, resolveImage, resolveFilePath) {
  const blocks = []
  for (const msg of messages) {
    if (!msg) continue
    if (msg.role === 'user') {
      const content = Array.isArray(msg.content) ? msg.content : [{ type: 'text', text: String(msg.content ?? '') }]
      for (const block of content) {
        if (block?.type === 'text') {
          if (block.text) blocks.push({ type: 'text', text: String(block.text) })
        } else if (block?.type === 'image' && block.offloaded !== true) {
          if (!supportsImages) {
            blocks.push({ type: 'text', text: textOnlyImageFallback(block.attachment, block.mimeType) })
          } else {
            const img = await resolveImage?.(block)
            if (img) {
              const oversize = oversizedImageFallback(img)
              blocks.push(oversize ? { type: 'text', text: oversize } : { type: 'image', data: img.data, mimeType: img.mimeType })
            } else {
              blocks.push({ type: 'text', text: `[image ${block.attachment?.attachmentId ?? block.mimeType ?? 'inline'} unavailable]` })
            }
          }
        } else {
          const text = renderBlocks([block], resolveFilePath)
          if (text) blocks.push({ type: 'text', text })
        }
      }
    } else {
      const rendered = renderTranscript([msg], resolveFilePath)
      if (rendered) blocks.push({ type: 'text', text: rendered })
    }
  }
  return blocks
}

export async function buildReplayPrompt({ system, tools, serverName, history, input, supportsImages, resolveImage, resolveFilePath, maxBytes = MAX_REPLAY_BYTES }) {
  const header = contextBlock(system, tools, serverName)
  const rawInputBlocks = await toPromptBlocks(input, supportsImages, resolveImage, resolveFilePath)
  const inputBlocks = rawInputBlocks.length > 0 ? rawInputBlocks : [{ type: 'text', text: EMPTY_INPUT_CONTINUATION }]
  const historyText = history && history.length > 0
    ? `<pi_history>\n${history.map((m) => renderTranscript([m], resolveFilePath)).join('\n\n')}\n</pi_history>\n\n`
    : ''
  const text = `${header}${historyText}`
  const bytes = Buffer.byteLength(text, 'utf8')
    + inputBlocks.reduce((n, b) => n + Buffer.byteLength(b.type === 'text' ? b.text : b.data, 'utf8'), 0)
  if (bytes > maxBytes) {
    throw new AcpError(
      `${CONTEXT_OVERFLOW_PREFIX}rebuilding the Vibe session needs ${bytes} bytes of history, over the ${maxBytes}-byte ACP frame limit; compact the conversation first.`,
      'CONTEXT_WINDOW_EXCEEDED',
    )
  }
  return [{ type: 'text', text }, ...inputBlocks]
}

function trailingSplit(messages) {
  if (!Array.isArray(messages) || messages.length === 0) return { history: [], input: [] }
  let cut = messages.length - 1
  while (cut > 0 && messages[cut]?.role === 'tool' && messages[cut - 1]?.role === 'tool') {
    cut -= 1
  }
  if (messages[cut]?.role === 'user') {
    return { history: messages.slice(0, cut), input: messages.slice(cut) }
  }
  return { history: messages.slice(0, cut), input: messages.slice(cut) }
}

function normalizeDigestContent(content) {
  if (typeof content === 'string') return [{ type: 'text', text: content }]
  if (!Array.isArray(content)) return []
  return content.filter(Boolean).map((block) => {
    switch (block.type) {
      case 'text':
        return { type: 'text', text: String(block.text ?? '') }
      case 'reasoning':
      case 'thinking':
        return { type: 'reasoning', text: String(block.text ?? block.thinking ?? '') }
      case 'tool-call':
      case 'toolCall':
        return {
          type: 'tool-call',
          id: String(block.id ?? ''),
          name: String(block.name ?? ''),
          arguments: typeof block.arguments === 'string' ? block.arguments : JSON.stringify(block.arguments ?? {}),
        }
      case 'image':
        return {
          type: 'image',
          mimeType: block.mimeType ?? '',
          attachmentId: block.attachment?.attachmentId ?? '',
          len: typeof block.data === 'string' ? block.data.length : 0,
        }
      case 'file':
        return { type: 'file', attachmentId: block.attachment?.attachmentId ?? '', name: block.attachment?.name ?? '' }
      default:
        return { type: String(block.type ?? '') }
    }
  })
}

function digestMessage(msg) {
  return digestValue({
    role: msg?.role,
    toolCallId: msg?.toolCallId ?? '',
    isError: Boolean(msg?.isError),
    content: normalizeDigestContent(msg?.content),
  })
}

function messageIds(messages) {
  return messages.map((m) => (typeof m?.id === 'string' ? m.id : ''))
}

function historyPrefixIntact(conv, messages) {
  if (!Array.isArray(conv.knownDigests) || conv.knownDigests.length > messages.length) return false
  for (let i = 0; i < conv.knownDigests.length; i += 1) {
    if (digestMessage(messages[i]) !== conv.knownDigests[i]) return false
  }
  return true
}

function toBridgeTools(tools) {
  if (!Array.isArray(tools) || tools.length === 0) return []
  return tools.map((t) => ({
    name: String(t.name),
    description: String(t.description ?? ''),
    inputSchema: normalizeToolInputSchema(t.parameters),
  }))
}

function truncateToolText(text, maxBytes = MAX_TOOL_RESULT_TEXT_BYTES) {
  const buf = Buffer.from(String(text ?? ''), 'utf8')
  if (buf.length <= maxBytes) return buf.toString('utf8')
  const clipped = buf.subarray(0, maxBytes).toString('utf8')
  return `${clipped}\n\n[truncated ${buf.length - maxBytes} bytes by pi-mistral-pool ACP bridge]`
}

async function formatToolResult(msg, supportsImages, resolveImage, resolveFilePath) {
  const content = []
  let textBytes = 0
  for (const block of msg.content ?? []) {
    if (!block) continue
    if (block.type === 'text') {
      const remaining = Math.max(0, MAX_TOOL_RESULT_TEXT_BYTES - textBytes)
      const txt = remaining > 0 ? truncateToolText(block.text, remaining) : ''
      if (txt) {
        textBytes += Buffer.byteLength(txt, 'utf8')
        content.push({ type: 'text', text: txt })
      }
    } else if (block.type === 'image' && block.offloaded !== true && supportsImages) {
      const img = await resolveImage?.(block)
      if (img) {
        const oversize = oversizedImageFallback(img)
        content.push(oversize ? { type: 'text', text: oversize } : { type: 'image', data: img.data, mimeType: img.mimeType })
      } else {
        content.push({ type: 'text', text: `[image ${block.attachment?.attachmentId ?? block.mimeType ?? 'inline'} unavailable]` })
      }
    } else {
      const txt = renderBlocks([block], resolveFilePath)
      if (txt) content.push({ type: 'text', text: txt })
    }
  }
  if (content.length === 0) content.push({ type: 'text', text: msg.isError ? 'Tool failed.' : 'OK' })
  return { content, isError: msg.isError === true }
}

/**
 * Drain a cancelled turn until Vibe answers its `session/prompt`. `#callTool`
 * refuses new tool calls once the turn is abandoned, so this only waits.
 */
async function waitForTurnEnd(turn, timeoutMs) {
  const deadline = Date.now() + timeoutMs
  for (;;) {
    const remaining = deadline - Date.now()
    if (remaining <= 0 || !await turn.events.wait(undefined, remaining)) return false
    const event = turn.events.shift()
    if (event.kind === 'done') return true
    if (event.kind === 'error') return false
  }
}
/** One active ACP turn spanning 1+ DSH tool-loop steps. */
class AcpTurn {
  constructor(sessionTag, generation, sessionUsage = { prompt: 0, output: 0, cached: 0 }) {
    this.sessionTag = sessionTag
    this.generation = generation
    this.events = new AsyncQueue()
    this.pendingCalls = new Map()
    this.calls = new Map()
    this.finished = false
    this.settled = false
    this.produced = false
    this.producedOutput = false
    this.retriedEmpty = false
    this.nextCall = 0
    this.sessionUsage = sessionUsage
    this.latestUsage = { ...sessionUsage }
  }

  park(name, args) {
    const call = {
      id: `vm_${this.sessionTag}_${this.generation}_${++this.nextCall}`,
      name,
      argumentsJson: JSON.stringify(args ?? {}),
      turn: this,
      result: deferred(),
    }
    this.calls.set(call.id, call)
    this.events.push({ kind: 'park', call })
    return call
  }

  recordUsageSnapshot({ prompt, output, cached }) {
    const p = Math.max(this.latestUsage.prompt, Number(prompt ?? 0) || 0)
    const o = Math.max(this.latestUsage.output, Number(output ?? 0) || 0)
    const c = Math.max(this.latestUsage.cached, Number(cached ?? 0) || 0)
    this.latestUsage = { prompt: p, output: o, cached: Math.min(c, p) }
  }

  consumeUsageDelta() {
    const totalInput = Math.max(0, this.latestUsage.prompt - this.sessionUsage.prompt)
    const output = Math.max(0, this.latestUsage.output - this.sessionUsage.output)
    const cached = Math.min(totalInput, Math.max(0, this.latestUsage.cached - this.sessionUsage.cached))
    this.sessionUsage.prompt = this.latestUsage.prompt
    this.sessionUsage.output = this.latestUsage.output
    this.sessionUsage.cached = this.latestUsage.cached
    if (totalInput === 0 && output === 0 && cached === 0) return null
    return { totalInput, uncachedInput: Math.max(0, totalInput - cached), output, cached }
  }

  onUpdate(update) {
    if (!isRecord(update)) return
    const kind = update.sessionUpdate
    if (kind === 'usage_update') {
      const meta = isRecord(update._meta) ? update._meta : {}
      if (typeof meta.promptTokens === 'number' || typeof meta.completionTokens === 'number') {
        this.recordUsageSnapshot({
          prompt: meta.promptTokens,
          output: meta.completionTokens,
          cached: meta.cachedTokens,
        })
      }
      return
    }
    const text = update.content?.type === 'text' ? String(update.content.text ?? '') : ''
    if (!text) return
    if (kind === 'agent_message_chunk') this.events.push({ kind: 'text', text })
    else if (kind === 'agent_thought_chunk') this.events.push({ kind: 'thought', text })
  }

  abandon(reason) {
    this.finished = true
    for (const call of this.calls.values()) {
      call.result.resolve({ content: [{ type: 'text', text: reason }], isError: true })
    }
    this.pendingCalls.clear()
  }
}

function readLivePidsFile(file) {
  try {
    if (!existsSync(file)) return []
    const parsed = JSON.parse(readFileSync(file, 'utf8'))
    return Array.isArray(parsed) ? parsed : []
  } catch {
    return []
  }
}

function makeWritableTree(dir) {
  try {
    const st = lstatSync(dir)
    if (st.isSymbolicLink()) return
    if (st.isDirectory()) {
      chmodSync(dir, 0o700)
      for (const entry of readdirSync(dir)) {
        makeWritableTree(join(dir, entry))
      }
    } else {
      chmodSync(dir, 0o600)
    }
  } catch { /* best-effort */ }
}

/** Remove a runner directory, restoring write permissions if Vibe locked plugin cache dirs read-only. */
function removeRunnerDir(dir) {
  try {
    rmSync(dir, { recursive: true, force: true })
  } catch {
    makeWritableTree(dir)
    try { rmSync(dir, { recursive: true, force: true }) } catch { /* best-effort */ }
  }
}

export async function removeRunnerDirAsync(dir) {
  try {
    await rm(dir, { recursive: true, force: true })
  } catch {
    makeWritableTree(dir)
    try { await rm(dir, { recursive: true, force: true }) } catch { /* best-effort */ }
  }
}

function isProcessAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 1) return false
  try {
    process.kill(pid, 0)
    return true
  } catch (err) {
    return err?.code === 'EPERM'
  }
}

function writeHostPidRegistry(file, dshHome, entries) {
  if (!file) return
  try {
    mkdirSync(dirname(file), { recursive: true })
    const tmp = `${file}.tmp`
    writeFileSync(tmp, `${JSON.stringify({ hostPid: process.pid, dshHome, pids: entries }, null, 2)}\n`, 'utf8')
    renameSync(tmp, file)
  } catch { /* best-effort pid tracking */ }
}

function removeHostPidRegistry(file) {
  if (!file) return
  try { rmSync(file, { force: true }) } catch { /* best-effort */ }
}

/**
 * Reap orphan `vibe-acp` processes from dead Pi host sessions recorded in `pidRegistryDir`
 * without touching live sibling Pi sessions.
 */
export function reapOrphanHostRegistries(pidRegistryDir, options = {}) {
  if (!pidRegistryDir || !existsSync(pidRegistryDir)) return 0
  const platform = options.platform ?? process.platform
  let files = []
  try {
    files = readdirSync(pidRegistryDir).filter((f) => f.startsWith('host-') && f.endsWith('.json'))
  } catch {
    return 0
  }
  const deadRecords = []
  for (const name of files) {
    const full = join(pidRegistryDir, name)
    try {
      const parsed = JSON.parse(readFileSync(full, 'utf8'))
      const hostPid = Number(parsed?.hostPid)
      if (hostPid === process.pid || isProcessAlive(hostPid)) continue
      deadRecords.push({ file: full, dshHome: parsed?.dshHome, pids: Array.isArray(parsed?.pids) ? parsed.pids : [] })
    } catch {
      try { rmSync(full, { force: true }) } catch { /* ignore */ }
    }
  }
  if (deadRecords.length === 0) return 0

  let reaped = 0
  if (platform !== 'win32') {
    let psOutput = ''
    try {
      psOutput = options.listProcesses
        ? options.listProcesses()
        : execFileSync('/bin/ps', ['-axo', 'pid=,ppid=,command='], { encoding: 'utf8', timeout: 2_000 })
    } catch {
      psOutput = ''
    }
    const procs = new Map()
    for (const line of psOutput.split(/\r?\n/)) {
      const m = /^\s*(\d+)\s+(\d+)\s+(.*)$/.exec(line)
      if (!m) continue
      procs.set(Number(m[1]), { ppid: Number(m[2]), cmd: m[3] ?? '' })
    }
    const killPid = options.killPid ?? ((pid) => process.kill(pid, 'SIGTERM'))
    for (const rec of deadRecords) {
      for (const entry of rec.pids) {
        const pid = Number(entry?.pid)
        if (!Number.isInteger(pid) || pid <= 1 || pid === process.pid) continue
        const proc = procs.get(pid)
        if (!proc || proc.ppid === process.pid || !proc.cmd.includes('vibe-acp')) continue
        try {
          killPid(pid)
          reaped += 1
        } catch { /* already gone */ }
      }
    }
  }
  for (const rec of deadRecords) {
    if (typeof rec.dshHome === 'string' && rec.dshHome.includes('pi-mistral-pool-')) {
      removeRunnerDir(rec.dshHome)
    }
    try { rmSync(rec.file, { force: true }) } catch { /* ignore */ }
  }
  return reaped
}

export function readFirstLineSessionId(file) {
  try {
    const fd = openSync(file, 'r')
    try {
      const buf = Buffer.alloc(512)
      const bytes = readSync(fd, buf, 0, buf.length, 0)
      const firstLine = buf.subarray(0, bytes).toString('utf8').split(/\r?\n/, 1)[0]
      if (!firstLine) return undefined
      const header = JSON.parse(firstLine)
      return typeof header?.id === 'string' && header.id.length > 0 ? header.id : undefined
    } finally {
      closeSync(fd)
    }
  } catch {
    return undefined
  }
}

function writeLivePidsFile(file, entries) {
  try {
    mkdirSync(dirname(file), { recursive: true })
    const tmp = `${file}.${process.pid}.tmp`
    writeFileSync(tmp, `${JSON.stringify(entries, null, 2)}\n`, 'utf8')
    renameSync(tmp, file)
  } catch { /* best-effort pid tracking */ }
}

/**
 * Reap orphan `vibe-acp` processes (`PPID === 1`) recorded in `live-pids.json`
 * after an ungraceful host crash or SIGKILL, and clean stale runner directories.
 */
export function reapOrphanVibeProcesses(cacheDir, options = {}) {
  const platform = options.platform ?? process.platform
  const livePidsFile = join(cacheDir, 'live-pids.json')
  const recorded = readLivePidsFile(livePidsFile)
  let reaped = 0

  if (platform !== 'win32' && recorded.length > 0) {
    let psOutput = ''
    try {
      psOutput = options.listProcesses
        ? options.listProcesses()
        : execFileSync('/bin/ps', ['-axo', 'pid=,ppid=,command='], { encoding: 'utf8', timeout: 2_000 })
    } catch {
      psOutput = ''
    }
    const procs = new Map()
    for (const line of psOutput.split(/\r?\n/)) {
      const m = /^\s*(\d+)\s+(\d+)\s+(.*)$/.exec(line)
      if (!m) continue
      procs.set(Number(m[1]), { ppid: Number(m[2]), cmd: m[3] ?? '' })
    }
    const killPid = options.killPid ?? ((pid) => process.kill(pid, 'SIGTERM'))
    for (const entry of recorded) {
      const pid = Number(entry?.pid)
      if (!Number.isInteger(pid) || pid <= 1 || pid === process.pid) continue
      const proc = procs.get(pid)
      if (!proc || proc.ppid !== 1) continue
      if (!proc.cmd.includes('vibe-acp')) continue
      try {
        killPid(pid)
        reaped += 1
      } catch { /* already gone */ }
    }
  }

  writeLivePidsFile(livePidsFile, [])
  const runnersRoot = join(cacheDir, 'runners')
  if (existsSync(runnersRoot)) {
    try {
      for (const name of readdirSync(runnersRoot)) {
        removeRunnerDir(join(runnersRoot, name))
      }
    } catch { /* best-effort cleanup */ }
  }
  return reaped
}

/** Runtime owning `vibe-acp` child processes, loopback MCP bridge, and conversation sessions. */
export class VibeAcpRuntime {
  /**
   * @param {{
   *   dshHome: string,
   *   cacheDir?: string,
   *   getUpstream: () => string,
   *   getVibeCommand?: () => string,
   *   selectVibeKey: (affinity: string, model: string, current?: object) => Record<string, any> | null | undefined,
   *   noteFailure?: (keyRecord: object, model: string, error: AcpError) => boolean,
   *   requestStarted?: (keyRecord: object) => void,
   *   requestEnded?: (keyRecord: object) => void,
   *   recordUsage: (keyRecord: Record<string, any>, model: string, usage: { input: number, output: number, cached: number }) => void,
   *   spawnSubprocess?: (opts: { argv: string[], cwd: string, env: Record<string, string | undefined>, graceMs: number }) => any,
   *   resolveImage?: (block: any) => Promise<{ data: string, mimeType: string } | undefined>,
   *   resolveFilePath?: (ref: any) => string | undefined,
   *   isSubagentSession?: (sessionId: string) => boolean,
   *   log?: { info?: (msg: string) => void, warn?: (msg: string) => void },
   *   sourceVibeHome?: string,
   *   maxLiveSessions?: number,
   *   maxConcurrentRequests?: number,
   *   idleSessionTtlMs?: number,
   *   subagentSessionTtlMs?: number,
   *   maxIdleMs?: number,
   *   parkSettleMs?: number,
   *   relayAfterMs?: number,
   *   mcpWarmupWaitMs?: number,
   *   admissionTimeoutMs?: number,
   *   cancelSettleMs?: number,
   *   retireGraceMs?: number,
   *   retireFinalWaitMs?: number,
   *   globalSoftLimit?: number,
   * }} host
   */
  constructor(host) {
    this.host = host
    this.cacheDir = host.cacheDir ?? join(host.dshHome, 'cache', 'mistral-vibe-acp')
    this.runnersRoot = join(this.cacheDir, 'runners')
    this.livePidsFile = join(this.cacheDir, 'live-pids.json')
    this.resumable = new Map()
    this.pidRegistryDir = host.pidRegistryDir ?? ''
    this.hostPidFile = this.pidRegistryDir ? join(this.pidRegistryDir, `host-${process.pid}-${randomBytes(3).toString('hex')}.json`) : ''
    this.resolveCommand = memoizeCommandResolver()
    this.requestSlots = new Semaphore(host.maxConcurrentRequests ?? DEFAULT_MAX_CONCURRENT_REQUESTS)
    this.residentSlots = new Semaphore(host.maxLiveSessions ?? DEFAULT_MAX_LIVE_SESSIONS)
    this.mutex = new KeyedMutex()
    this.conversations = new Map()
    this.endedSeq = new Map()
    this.seq = 0
    this.tenants = new Map()
    this.mcpListWaiters = new Map()
    this.retirements = new Set()
    this.livePids = new Map()
    this.liveRunners = new Set()
    this.disposed = false
    this.instanceId = `mistral-vibe-acp:${randomBytes(4).toString('hex')}`
    this.exitHook = () => {
      for (const runner of this.liveRunners) runner.killSync?.()
    }
    process.on('exit', this.exitHook)

    mkdirSync(this.runnersRoot, { recursive: true })
    const reaped = reapOrphanVibeProcesses(this.cacheDir) + reapOrphanHostRegistries(this.pidRegistryDir)
    writeHostPidRegistry(this.hostPidFile, this.host.dshHome, [])
    if (reaped > 0) host.log?.info?.(`mistral-pool: reaped ${reaped} orphan vibe-acp process(es)`)

    this.bridge = new McpBridge(
      {
        listTools: (tenantKey) => this.#listTools(tenantKey),
        callTool: (req) => this.#callTool(req),
        onToolsListed: (tenantKey) => {
          const waiter = this.mcpListWaiters.get(tenantKey)
          if (waiter) {
            this.mcpListWaiters.delete(tenantKey)
            waiter.resolve(true)
          }
        },
      },
      {
        keepAliveMs: BRIDGE_KEEPALIVE_MS,
        log: (msg) => host.log?.info?.(`mistral-pool: ${msg}`),
      },
    )

    this.unregisterCoordinator = registerResidentProvider(this.instanceId, {
      countLive: () => this.#countLive(),
      oldestIdleAt: () => this.#oldestIdleAt(),
      evictOldestIdle: () => this.#evictOldestIdle(),
    })

    this.sweeper = setInterval(() => this.sweep(), SWEEP_INTERVAL_MS)
    this.sweeper.unref?.()
  }

  /** Current runtime summary for settings UI and `/__pool/state`. */
  status() {
    let binary = ''
    let available = false
    try {
      binary = this.resolveCommand(this.host.getVibeCommand?.() ?? '')
      available = Boolean(binary)
    } catch {
      available = false
    }
    let activeTurns = 0
    for (const conv of this.conversations.values()) {
      if (!reclaimable(conv)) activeTurns += 1
    }
    return {
      available,
      binary,
      liveSessions: this.#countLive(),
      waitingForProcess: this.residentSlots.waiters.length,
      waitingForRequest: this.requestSlots.waiters.length,
      activeTurns,
      conversations: this.conversations.size,
      resumableSessions: this.resumable.size,
    }
  }

  /** Retire all idle conversations immediately (e.g. when switching back to Direct mode). */
  evictIdleSessions() {
    let evicted = 0
    for (const [key, conv] of [...this.conversations.entries()]) {
      if (!reclaimable(conv)) continue
      if (conv.runner || conv.sessionId) evicted += 1
      this.#resetSession(conv)
      this.conversations.delete(key)
    }
    return evicted
  }

  settleMemorySession(id) {
    // Pi has finished the whole agent run, including tools and automatic continuations.
    // Ordinary warm conversations remain reusable. Only a stranded ACP tool wait needs cleanup.
    const conv = this.conversations.get(id + '|main')
    if (conv?.turn?.pendingCalls.size) this.endSession(id)
  }

  endSession(id) {
    if (id) {
      this.endedSeq.set(id, ++this.seq)
      if (this.endedSeq.size > 500) {
        this.endedSeq.delete(this.endedSeq.keys().next().value)
      }
    }
    this.#discardResume(id + '|main')
    const conv = this.conversations.get(id + '|main')
    if (!conv) return
    conv.ended = true
    conv.admissionController?.abort()
    if (conv.inRequest) return
    conv.turn?.abandon('Pi session ended')
    this.#resetSession(conv)
    this.conversations.delete(conv.key)
  }

  #makeRoom() {
    // Each retiring process will return exactly one permit when it exits.
    let needed = this.residentSlots.waiters.length - this.retirements.size
    while (needed-- > 0 && this.#evictOldestIdle()) {}
  }

  /** Sweep idle conversations based on role-tiered TTLs and memory pressure. */
  sweep(now = Date.now()) {
    const lowMem = freemem() < LOW_MEMORY_BYTES
    const mainTtl = lowMem ? Math.min(this.host.idleSessionTtlMs ?? DEFAULT_IDLE_SESSION_TTL_MS, LOW_MEMORY_IDLE_TTL_MS) : (this.host.idleSessionTtlMs ?? DEFAULT_IDLE_SESSION_TTL_MS)
    const subTtl = this.host.subagentSessionTtlMs ?? DEFAULT_SUBAGENT_SESSION_TTL_MS
    const maxParkedMs = this.host.maxParkedToolMs ?? DEFAULT_MAX_PARKED_TOOL_MS

    for (const [key, conv] of [...this.conversations.entries()]) {
      if (!conv.inRequest && conv.turn?.pendingCalls.size > 0 && now - conv.lastUsed >= maxParkedMs) {
        conv.turn.abandon('Timed out waiting for host tool execution.')
        conv.turn = undefined
        this.#resetSession(conv)
        this.conversations.delete(key)
        continue
      }
      if (!reclaimable(conv)) continue
      const subagent = conv.isSubagent || this.host.isSubagentSession?.(conv.dshSessionId)
      const ttl = conv.isAuxiliary ? 0 : subagent ? subTtl : mainTtl
      if (now - conv.lastUsed >= ttl) {
        this.#resetSession(conv)
        this.conversations.delete(key)
      }
    }
    rebalanceGlobalResidents(this.host.globalSoftLimit ?? DEFAULT_GLOBAL_ACP_RESIDENT_SOFT_LIMIT)
  }

  /** Dispose runtime, retire every runner, close MCP bridge, and unregister coordinator. */
  async dispose() {
    this.disposed = true
    process.off('exit', this.exitHook)
    clearInterval(this.sweeper)
    this.unregisterCoordinator?.()
    this.requestSlots.dispose()
    this.residentSlots.dispose()
    for (const conv of this.conversations.values()) {
      if (conv.turn) {
        const wasFinished = conv.turn.finished
        conv.turn.abandon('The Mistral ACP pool was unloaded.')
        if (!wasFinished) {
          conv.turn.events.push({ kind: 'error', error: new AcpError('The Mistral ACP pool was unloaded.', 'ABORTED') })
        }
      }
      this.#resetSession(conv)
    }
    this.conversations.clear()
    this.tenants.clear()
    for (const waiter of this.mcpListWaiters.values()) waiter.resolve(false)
    this.mcpListWaiters.clear()
    await Promise.allSettled([...this.retirements])
    for (const record of this.resumable.values()) await removeRunnerDirAsync(record.storeDir)
    this.resumable.clear()
    await this.bridge.close()
  }

  cleanupHostPidRegistry() {
    removeHostPidRegistry(this.hostPidFile)
  }

  /** Stream one DSH `LlmRuntime` call through `vibe-acp`. */
  async * stream(options) {
    const reqSeq = ++this.seq
    const signal = options.signal
    const aborted = () => signal?.aborted === true
    if (aborted()) {
      yield { type: 'finish', reason: { kind: 'aborted', failure: { message: 'Request aborted', code: 'ABORTED' } } }
      return
    }

    const declaredPurpose = typeof options.purpose === 'string' && options.purpose.length > 0 ? options.purpose : 'main'
    const isAuxiliary = declaredPurpose !== 'main' || !options.sessionId
    const isSubagent = Boolean(!isAuxiliary && options.sessionId && this.host.isSubagentSession?.(options.sessionId))
    const convKey = isAuxiliary
      ? `aux|${options.sessionId ?? randomBytes(6).toString('hex')}|${declaredPurpose}|${randomBytes(4).toString('hex')}`
      : `${options.sessionId}|${declaredPurpose}`

    let releaseKey
    let releaseRequest
    let conv
    let account
    const track = key => {
      if (account === key) return
      if (account) this.host.requestEnded?.(account)
      account = key
      if (account) this.host.requestStarted?.(account)
    }
    const admitRequest = async () => {
      if (!await this.requestSlots.acquire(this.host.admissionTimeoutMs ?? DEFAULT_ADMISSION_TIMEOUT_MS, conv.admissionSignal)) {
        if (conv.admissionSignal.aborted || this.disposed) throw new AcpError('Request cancelled while queued.', 'ABORTED')
        throw new AcpError('Timed out waiting for a Mistral ACP request slot.', 'MAX_SESSIONS')
      }
      releaseRequest = () => this.requestSlots.release()
    }
    try {
      releaseKey = await this.mutex.acquire(convKey, this.host.maxIdleMs ?? DEFAULT_MAX_IDLE_MS, signal)
      if (aborted()) {
        yield { type: 'finish', reason: { kind: 'aborted', failure: { message: 'Request aborted', code: 'ABORTED' } } }
        return
      }
      if (!this.bridge.listening) await this.bridge.start()
      conv = this.conversations.get(convKey)
      const endedAtSeq = !isAuxiliary && options.sessionId ? this.endedSeq.get(options.sessionId) : undefined
      if (conv?.ended || (endedAtSeq !== undefined && reqSeq < endedAtSeq) || this.disposed) {
        yield { type: 'finish', reason: { kind: 'aborted', failure: { message: 'Pi session ended', code: 'ABORTED' } } }
        return
      }
      if (!conv) {
        conv = {
          key: convKey,
          tag: randomBytes(6).toString('hex'),
          dshSessionId: options.sessionId,
          purpose: declaredPurpose,
          isAuxiliary,
          isSubagent,
          runner: undefined,
          sessionId: undefined,
          tenantKey: undefined,
          serverName: undefined,
          fingerprint: undefined,
          activeTools: [],
          toolNames: new Set(),
          knownIds: undefined,
          knownDigests: undefined,
          issuedIds: new Set(),
          lateIds: new Set(),
          cancelling: undefined,
          toolCalls: new Map(),
          turn: undefined,
          turnGeneration: 0,
          reportedUsage: { prompt: 0, output: 0, cached: 0 },
          keyRecord: undefined,
          model: undefined,
          effort: undefined,
          lastUsed: Date.now(),
        }
        this.conversations.set(convKey, conv)
      }
      conv.admissionController = new AbortController()
      conv.admissionSignal = signal ? AbortSignal.any([signal, conv.admissionController.signal]) : conv.admissionController.signal
      conv.inRequest = true
      conv.lastUsed = Date.now()

      const split = splitSystem(options)
      const tools = toBridgeTools(options.tools)
      conv.activeTools = tools
      conv.toolNames = new Set(tools.map((t) => t.name))

      const modelSpec = resolveModelSpec(options.model)
      if (!conv.isSubagent && conv.dshSessionId && this.host.isSubagentSession?.(conv.dshSessionId)) {
        conv.isSubagent = true
      }
      const effort = resolveVibeEffort(conv.isSubagent ? 'max' : options.reasoningEffort, modelSpec.thinkingLevels)

      // A turn interrupted by Esc is still being cancelled in Vibe; wait so the
      // session is either reusable or reset before planning this request.
      if (conv.cancelling) await conv.cancelling

      // Path 1: Resume a parked turn waiting on DSH tool execution.
      if (conv.turn && conv.turn.pendingCalls.size > 0) {
        const sameFingerprint = conv.fingerprint === this.#fingerprint(split.system, tools, options.model, effort)
        const alive = Boolean(conv.sessionId && conv.runner?.alive)
        const continuable = sameFingerprint && alive && historyPrefixIntact(conv, split.messages)
        if (continuable) {
          await admitRequest()
          track(conv.keyRecord)
          try {
            const delivered = await this.#deliverResults(conv, split.messages, modelSpec.supportsImages)
            if (delivered) {
              conv.knownIds = messageIds(split.messages)
              conv.knownDigests = split.messages.map(digestMessage)
              yield* this.#pump(conv, options, signal)
              return
            }
          } catch (error) {
            const mapped = mapAcpError(error)
            if (!signal?.aborted) this.host.noteFailure?.(account, options.model, mapped)
            this.#dropTurn(conv, mapped.message)
            throw mapped
          }
        }
        releaseRequest?.()
        releaseRequest = undefined
        track(undefined)
        if (continuable) {
          // Pi appended more than the tool results (a steering message, or a
          // new prompt after Esc). ACP cannot add input to a running turn, so
          // cancel it and keep the session: Path 2 sends the real results and
          // the new messages as the next turn of the same Vibe conversation.
          await this.#interruptTurn(conv, STEER_TOOL_NOTICE)
        } else {
          this.#dropTurn(conv, 'Conversation or configuration changed while tool was pending; rebuilding ACP session.')
        }
      } else if (conv.turn) {
        this.#dropTurn(conv, 'Superseded by newer request.')
      }

      // Path 2: New prompt (or incremental turn on an existing idle session) with pre-output failover.
      let lastFailure
      let attempt = 0
      while (attempt < MAX_KEY_ATTEMPTS) {
        attempt += 1
        if (aborted()) {
          yield { type: 'finish', reason: { kind: 'aborted', failure: { message: 'Request aborted', code: 'ABORTED' } } }
          return
        }
        const affinity = conv.dshSessionId ? `h:${conv.dshSessionId}` : `p:${conv.tag}`
        const warmSession = Boolean(conv.sessionId && conv.runner?.alive && conv.keyRecord)
        let selectedKey = warmSession
          ? this.host.selectVibeKey(affinity, options.model, conv.keyRecord)
          : undefined
        if (warmSession ? !selectedKey : (typeof this.host.hasEligibleKey === 'function'
          ? !this.host.hasEligibleKey(options.model)
          : !this.host.selectVibeKey(affinity, options.model, conv.keyRecord))) {
          throw lastFailure ?? new AcpError('No eligible Vibe account for ' + options.model + '; see /mistral-pool-status', 'NO_ACCOUNT')
        }
        let turn
        try {
          const fingerprint = this.#fingerprint(split.system, tools, options.model, effort)
          let plan = this.#planPrompt(conv, fingerprint, split.messages, selectedKey?.id, options.provider)

          if (plan.rebuild) {
            this.#resetSession(conv)
            conv.model = options.model
            conv.effort = effort
            conv.fingerprint = fingerprint
            const resumed = await this.#openSession(conv, options.model, effort, tools, selectedKey, signal, () => {
              const refreshed = this.host.selectVibeKey(affinity, options.model, selectedKey)
              if (!refreshed) {
                selectedKey = undefined
                throw lastFailure ?? new AcpError('No eligible Vibe account for ' + options.model + '; see /mistral-pool-status', 'NO_ACCOUNT')
              }
              selectedKey = refreshed
              conv.keyRecord = refreshed
              track(refreshed)
              return selectedKey
            }, plan.resume)
            if (plan.resume) plan = resumed ? { ...plan, resumed: true } : plan.full
          }

          const blocks = plan.rebuild && !plan.resumed
            ? await buildReplayPrompt({
                system: split.system,
                tools,
                serverName: conv.serverName,
                history: plan.history,
                input: plan.input,
                supportsImages: modelSpec.supportsImages,
                resolveImage: this.host.resolveImage,
                resolveFilePath: this.host.resolveFilePath,
              })
            : await toPromptBlocks(plan.input, modelSpec.supportsImages, this.host.resolveImage, this.host.resolveFilePath)
          const promptBlocks = blocks.length > 0 ? blocks : [{ type: 'text', text: EMPTY_INPUT_CONTINUATION }]

          conv.knownIds = messageIds(split.messages)
          conv.knownDigests = split.messages.map(digestMessage)
          conv.toolCalls.clear()
          await admitRequest()
          if (!plan.rebuild) {
            if (selectedKey && conv.keyRecord !== selectedKey) conv.keyRecord = selectedKey
            track(selectedKey)
          }
          turn = new AcpTurn(conv.tag, ++conv.turnGeneration, conv.reportedUsage)
          conv.turn = turn
          this.#startPrompt(conv, turn, promptBlocks)

          yield* this.#pump(conv, options, signal)
          return
        } catch (error) {
          if (aborted() || this.disposed) {
            conv.turn = undefined
            this.#resetSession(conv)
            yield {
              type: 'finish',
              reason: {
                kind: 'aborted',
                failure: { message: this.disposed ? 'The Mistral ACP pool was unloaded.' : 'Request aborted', code: 'ABORTED' },
              },
            }
            return
          }
          const mapped = mapAcpError(error)
          lastFailure = mapped
          const retry = this.host.noteFailure?.(selectedKey, options.model, mapped)
          conv.turn = undefined
          this.#resetSession(conv)
          if (retry && !turn?.produced && attempt < MAX_KEY_ATTEMPTS) {
            releaseRequest?.()
            releaseRequest = undefined
            track(undefined)
            continue
          }
          throw mapped
        }
      }
    } catch (error) {
      const reason = toFailure(error, signal, this.host.redactText)
      yield { type: 'finish', reason }
    } finally {
      track(undefined)
      releaseRequest?.()
      releaseKey?.()
      if (conv) {
        conv.lastUsed = Date.now()
        conv.inRequest = false
        conv.admissionController = undefined
        conv.admissionSignal = undefined
        if (conv.ended || (conv.isAuxiliary && reclaimable(conv))) {
          conv.turn?.abandon('Pi session ended')
          this.#resetSession(conv)
          this.conversations.delete(convKey)
        }
        this.#makeRoom()
      }
    }
  }

  #fingerprint(system, tools, model, effort) {
    return digestValue({ system, tools, model, effort })
  }

  #isOwnMessage(conv, message, provider = 'mistral') {
    if (!message) return false
    if (message.role === 'assistant') {
      return message.source?.kind === 'model' && message.source?.provider === provider
    }
    if (message.role === 'tool') {
      return conv.issuedIds.has(message.toolCallId)
    }
    return false
  }

  #planPrompt(conv, fingerprint, messages, keyId, provider) {
    const reusable = Boolean(
      !conv.isAuxiliary
      && conv.sessionId
      && conv.runner?.alive
      && conv.keyRecord?.id === keyId
      && conv.fingerprint === fingerprint,
    )
    if (reusable) {
      const input = this.#newInput(conv.knownDigests, conv.issuedIds, messages, provider, conv.lateIds)
      if (input) return { rebuild: false, history: [], input }
    }
    const full = { rebuild: true, ...trailingSplit(messages) }
    const record = !conv.isAuxiliary && !conv.runner?.alive ? this.resumable.get(conv.key) : undefined
    if (!record) return full
    // Same system prompt, tools, model and effort, and Pi's history still extends
    // what the stored Vibe session has seen: resume it and send only the new turn.
    const input = record.fingerprint === fingerprint
      ? this.#newInput(record.knownDigests, new Set(record.issuedIds), messages, provider, new Set(record.lateIds ?? []))
      : undefined
    if (input) return { rebuild: true, resume: record, history: [], input, full }
    this.#discardResume(conv.key)
    return full
  }

  /**
   * Messages Pi added after `digests`, or undefined when the session cannot simply continue.
   * Vibe's own output is skipped; results of tool calls cancelled mid-turn (`lateIds`)
   * were never delivered to Vibe, so they are sent first, labelled as late results.
   */
  #newInput(digests, issuedIds, messages, provider, lateIds) {
    if (!historyPrefixIntact({ knownDigests: digests }, messages)) return undefined
    const late = []
    const input = []
    for (const message of messages.slice(digests.length)) {
      if (input.length === 0) {
        if (message?.role === 'tool' && lateIds?.has(message.toolCallId)) {
          late.push(message)
          continue
        }
        if (this.#isOwnMessage({ issuedIds }, message, provider)) continue
      }
      if (message?.role === 'user' || message?.role === 'developer' || message?.role === 'system') {
        input.push(message)
        continue
      }
      return undefined
    }
    if (late.length > 0) return [{ role: 'user', content: [{ type: 'text', text: LATE_RESULTS_HEADER }] }, ...late, ...input]
    if (input.length > 0) return input
    return undefined
  }

  #countLive() {
    let n = 0
    for (const conv of this.conversations.values()) {
      if (conv.runner?.alive) n += 1
    }
    return n
  }

  #oldestIdleAt() {
    let oldest
    for (const conv of this.conversations.values()) {
      if (!conv.runner?.alive) continue
      if (!reclaimable(conv)) continue
      if (oldest === undefined || conv.lastUsed < oldest) oldest = conv.lastUsed
    }
    return oldest
  }

  #evictOldestIdle() {
    let best
    for (const conv of this.conversations.values()) {
      if (!conv.runner?.alive) continue
      if (!reclaimable(conv)) continue
      if (!best || conv.lastUsed < best.lastUsed) best = conv
    }
    if (!best) return false
    this.#resetSession(best)
    this.conversations.delete(best.key)
    return true
  }

  async #openSession(conv, modelId, effort, tools, keyRecord, signal, reselectKey, resume) {
    const admission = this.residentSlots.acquire(this.host.admissionTimeoutMs ?? DEFAULT_ADMISSION_TIMEOUT_MS, conv.admissionSignal)
    this.#makeRoom()
    if (!await admission) {
      if (conv.admissionSignal.aborted || this.disposed) throw new AcpError('Request cancelled while queued.', 'ABORTED')
      throw new AcpError('Timed out waiting for a Mistral ACP resident process.', 'MAX_SESSIONS')
    }
    let permitHeld = true
    try {
      const activeKey = typeof reselectKey === 'function' ? reselectKey() : keyRecord
      const binary = this.resolveCommand(this.host.getVibeCommand?.() ?? '')
      const runnerDir = join(this.runnersRoot, `${conv.tag}-${randomBytes(3).toString('hex')}`)
      const vibeHome = join(runnerDir, 'vibe_home')
      const workDir = join(runnerDir, 'work')
      mkdirSync(workDir, { recursive: true })
      // A conversation keeps one Vibe session store across runner restarts so an
      // idle-evicted session can be resumed with `session/load` instead of replayed.
      if (resume) conv.storeDir = resume.storeDir
      else if (!conv.isAuxiliary && !conv.storeDir) conv.storeDir = join(this.runnersRoot, `store-${conv.tag}-${randomBytes(3).toString('hex')}`)

      const serverName = 'pi'
      const tenantKey = randomBytes(12).toString('hex')
      const secret = this.bridge.mountSession(tenantKey)
      conv.serverName = serverName
      conv.tenantKey = tenantKey
      this.tenants.set(tenantKey, conv)

      prepareRunnerVibeHome({
        vibeHome,
        upstream: this.host.getUpstream(),
        modelId,
        effort,
        serverName: tools.length > 0 ? serverName : '',
        sessionStoreDir: conv.storeDir ?? '',
        copyDotEnv: Boolean(activeKey.localLogin),
        sourceVibeHome: this.host.sourceVibeHome,
      })

      const env = buildVibeChildEnv({ vibeHome, apiKey: activeKey.key })
      if (activeKey.localLogin) {
        for (const name of ['DBUS_SESSION_BUS_ADDRESS', 'XDG_RUNTIME_DIR', 'VIBE_CLI_OIDC_ENABLED']) {
          if (process.env[name]) env[name] = process.env[name]
        }
      }
      const runner = this.#spawnRunner(binary, workDir, runnerDir, env, conv)
      conv.runner = runner
      permitHeld = false

      rebalanceGlobalResidents(this.host.globalSoftLimit ?? DEFAULT_GLOBAL_ACP_RESIDENT_SOFT_LIMIT)

      await runner.peer.request(
        'initialize',
        {
          protocolVersion: 1,
          clientCapabilities: {
            fs: { readTextFile: false, writeTextFile: false },
            terminal: false,
          },
          clientInfo: { name: 'pi-mistral-pool', version: '0.1.0' },
        },
        { signal, timeoutMs: 20_000 },
      )

      const mcpWaiter = tools.length > 0 ? deferred() : undefined
      if (mcpWaiter) this.mcpListWaiters.set(tenantKey, mcpWaiter)

      const mcpServers = tools.length > 0
        ? [{
            type: 'http',
            name: serverName,
            url: `${this.bridge.url}/${tenantKey}`,
            headers: [{ name: 'Authorization', value: `Bearer ${secret}` }],
          }]
        : []

      const resumed = resume ? await this.#loadSession(conv, runner, resume, workDir, mcpServers, signal) : false
      if (!resumed) {
        const created = await runner.peer.request(
          'session/new',
          { cwd: workDir, mcpServers },
          { signal, timeoutMs: 25_000 },
        )
        const sessionId = created?.sessionId
        if (typeof sessionId !== 'string' || !sessionId) {
          throw new AcpError('vibe-acp session/new returned no sessionId', 'PROVIDER_ERROR')
        }
        conv.sessionId = sessionId
      }

      if (mcpWaiter) {
        await Promise.race([
          mcpWaiter.promise,
          delay(this.host.mcpWarmupWaitMs ?? DEFAULT_MCP_WARMUP_WAIT_MS, signal),
        ])
        this.mcpListWaiters.delete(tenantKey)
      }
      return resumed
    } catch (error) {
      if (permitHeld) this.residentSlots.release()
      const tail = conv.runner?.stderrTail?.()?.slice(-400)?.trim()
      this.#resetSession(conv)
      if (tail && error instanceof JsonRpcClosedError && !error.message.includes(tail)) {
        throw new JsonRpcClosedError(`${error.message} (${tail})`)
      }
      throw error
    }
  }

  /**
   * Resume a stored Vibe session in a fresh runner. Returns false (and forgets the
   * record) when Vibe cannot load it, so the caller falls back to a full replay.
   */
  async #loadSession(conv, runner, record, workDir, mcpServers, signal) {
    // The previous runner may still hold the session lock while it exits.
    if (record.exited) await Promise.race([record.exited.catch(() => {}), delay(5_000, signal)])
    runner.loadedUsage = undefined
    runner.loading = true
    try {
      await runner.peer.request(
        'session/load',
        { sessionId: record.vibeSessionId, cwd: workDir, mcpServers },
        { signal, timeoutMs: 25_000 },
      )
    } catch (error) {
      if (signal?.aborted || error instanceof JsonRpcClosedError) throw error
      this.resumable.delete(conv.key)
      return false
    } finally {
      runner.loading = false
    }
    this.resumable.delete(conv.key)
    conv.sessionId = record.vibeSessionId
    conv.knownDigests = record.knownDigests
    for (const id of record.issuedIds) conv.issuedIds.add(id)
    for (const id of record.lateIds ?? []) conv.lateIds.add(id)
    // Vibe reports cumulative session totals; count only tokens spent after the resume.
    conv.reportedUsage = runner.loadedUsage ?? { ...record.reportedUsage }
    return true
  }

  /** Forget a resume record and delete its store unless the conversation is using it. */
  #discardResume(key) {
    const record = this.resumable.get(key)
    if (!record) return
    this.resumable.delete(key)
    if (this.conversations.get(key)?.storeDir !== record.storeDir) void removeRunnerDirAsync(record.storeDir)
  }

  #spawnRunner(binary, cwd, runnerDir, env, conv) {
    const graceMs = this.host.retireGraceMs ?? DEFAULT_RETIRE_GRACE_MS
    let pid
    let stdin
    let stdout
    let exited
    let terminateFn
    let killSyncFn
    let stderrTailFn

    const sp = typeof this.host.getSubprocess === 'function' ? this.host.getSubprocess() : undefined
    if (typeof this.host.spawnSubprocess === 'function' || typeof sp?.spawn === 'function') {
      const handle = typeof this.host.spawnSubprocess === 'function'
        ? this.host.spawnSubprocess({ argv: [binary], cwd, env, graceMs })
        : sp.spawn({
            argv: [binary],
            cwd,
            env,
            graceMs,
            stdio: { stdin: 'pipe', stdout: 'pipe', stderr: { maxBytes: 64 * 1024 } },
          })
      stdin = handle.stdin
      stdout = handle.stdout
      pid = handle.pid
      let handleExited = false
      exited = handle.done.then(
        (outcome) => ({ code: outcome?.exitCode ?? null, signal: outcome?.signal ?? null }),
        (error) => ({ code: null, signal: error instanceof Error ? error.message : String(error) }),
      )
      exited.finally(() => { handleExited = true })
      terminateFn = () => handle.terminate()
      killSyncFn = () => {
        if (!handleExited && typeof pid === 'number' && pid > 1) {
          try { process.kill(pid, 'SIGKILL') } catch { /* gone */ }
        }
      }
      stderrTailFn = () => handle.collected?.stderr?.readFrom?.(0)?.text ?? ''
    } else {
      const child = spawnNodeChild(binary, [], {
        cwd,
        env,
        stdio: ['pipe', 'pipe', 'pipe'],
      })
      stdin = child.stdin
      stdout = child.stdout
      pid = child.pid
      let stderrBuf = ''
      child.stderr?.setEncoding('utf8')
      child.stderr?.on('data', (chunk) => {
        stderrBuf = (stderrBuf + chunk).slice(-8192)
      })
      exited = new Promise((resolve) => {
        child.once('exit', (code, sig) => resolve({ code, signal: sig }))
        child.once('error', (err) => resolve({ code: null, signal: err.message }))
      })
      terminateFn = async () => {
        if (child.exitCode !== null || child.signalCode !== null) return
        try { child.kill('SIGTERM') } catch { /* gone */ }
        const settled = await Promise.race([exited.then(() => true), delay(graceMs).then(() => false)])
        if (!settled) {
          try { child.kill('SIGKILL') } catch { /* gone */ }
          await Promise.race([exited, delay(this.host.retireFinalWaitMs ?? DEFAULT_RETIRE_FINAL_WAIT_MS)])
        }
      }
      killSyncFn = () => {
        if (child.exitCode === null && child.signalCode === null) {
          try { child.kill('SIGKILL') } catch { /* gone */ }
        }
      }
      stderrTailFn = () => stderrBuf
    }

    if (typeof pid === 'number' && pid > 1) {
      this.livePids.set(pid, { pid, cmd: binary, runnerDir })
      const snapshot = [...this.livePids.values()]
      writeLivePidsFile(this.livePidsFile, snapshot)
      writeHostPidRegistry(this.hostPidFile, this.host.dshHome, snapshot)
    }

    const runner = {
      alive: true,
      released: false,
      retiring: false,
      runnerDir,
      pid,
      peer: undefined,
      exited,
      terminate: terminateFn,
      killSync: killSyncFn,
      stderrTail: stderrTailFn,
    }
    this.liveRunners.add(runner)

    runner.peer = new JsonRpcPeer(stdout, stdin, {
      onNotification: (method, params) => {
        if (method === 'session/update' && runner.loading) {
          // `session/load` replays the stored transcript; only its usage totals matter.
          const meta = params?.update?.sessionUpdate === 'usage_update' ? params.update._meta : undefined
          if (isRecord(meta) && typeof meta.promptTokens === 'number') {
            const prompt = meta.promptTokens || 0
            runner.loadedUsage = { prompt, output: Number(meta.completionTokens) || 0, cached: Math.min(prompt, Number(meta.cachedTokens) || 0) }
          }
          return
        }
        if (method === 'session/update' && conv.runner === runner && conv.turn) {
          conv.turn.onUpdate(params?.update)
        }
      },
      onRequest: (method, params) => {
        if (method === 'session/request_permission') {
          return this.#handlePermission(conv, params)
        }
        throw new JsonRpcRemoteError(method, { code: -32601, message: `Method not found: ${method}` })
      },
      onClose: (err) => {
        runner.alive = false
        if (conv.runner === runner && conv.turn && !conv.turn.finished && !conv.turn.settled) {
          const tail = runner.stderrTail?.()
          const detail = tail ? `${err.message} (${tail.slice(-300).trim()})` : err.message
          conv.turn.events.push({ kind: 'error', error: new JsonRpcClosedError(detail) })
        }
      },
    })

    exited.finally(() => {
      runner.alive = false
      this.liveRunners.delete(runner)
      if (typeof pid === 'number') {
        this.livePids.delete(pid)
        if (!this.disposed) {
          const snapshot = [...this.livePids.values()]
          writeLivePidsFile(this.livePidsFile, snapshot)
          writeHostPidRegistry(this.hostPidFile, this.host.dshHome, snapshot)
        }
      }
      if (!runner.released) {
        runner.released = true
        this.residentSlots.release()
      }
      void removeRunnerDirAsync(runnerDir)
    })

    return runner
  }

  #handlePermission(conv, params) {
    const options = Array.isArray(params?.options) ? params.options : []
    const allowOption = options.find((o) => o?.kind === 'allow_once' || o?.optionId === 'allow_once')
      ?? options.find((o) => o?.kind === 'allow_always')
    const rejectOption = options.find((o) => o?.kind === 'reject_once' || o?.optionId === 'reject_once')
      ?? options.find((o) => String(o?.kind ?? '').startsWith('reject'))

    const toolCall = params?.toolCall ?? {}
    const title = String(toolCall.title ?? '')
    const rawName = String(toolCall._meta?.tool_name ?? toolCall._meta?.toolName ?? toolCall.name ?? '')
    const prefix = conv.serverName ? `${conv.serverName}_` : ''
    const groupPrefix = conv.serverName ? `${vibeGroupName(conv.serverName)}` : ''
    const allowed = Boolean(
      rawName === 'run_typescript'
      || rawName === 'search_tool_functions'
      || (prefix && rawName.startsWith(prefix))
      || (groupPrefix && (rawName.includes(groupPrefix) || title.includes(groupPrefix))),
    )

    if (allowed && allowOption) {
      return { outcome: { outcome: 'selected', optionId: allowOption.optionId } }
    }
    if (rejectOption) {
      return { outcome: { outcome: 'selected', optionId: rejectOption.optionId } }
    }
    return { outcome: { outcome: 'cancelled' } }
  }

  #startPrompt(conv, turn, blocks) {
    const runner = conv.runner
    const sessionId = conv.sessionId
    void runner.peer
      .request('session/prompt', { sessionId, prompt: blocks })
      .then(
        (result) => {
          turn.settled = true
          if (result?.usage) {
            turn.recordUsageSnapshot({
              prompt: result.usage.inputTokens,
              output: result.usage.outputTokens,
              cached: result.usage.cachedReadTokens,
            })
          }
          turn.events.push({ kind: 'done', result: result ?? { stopReason: 'end_turn' } })
        },
        (error) => {
          turn.settled = true
          turn.events.push({ kind: 'error', error: error instanceof Error ? error : new Error(String(error)) })
        },
      )
  }

  async #deliverResults(conv, messages, supportsImages) {
    const turn = conv.turn
    const pending = turn.pendingCalls
    if (pending.size === 0 || messages.length < pending.size) return false
    const trailing = messages.slice(-pending.size)
    if (!trailing.every((m) => m?.role === 'tool' && pending.has(m.toolCallId))) return false
    for (const msg of trailing) {
      const call = pending.get(msg.toolCallId)
      pending.delete(msg.toolCallId)
      const result = await formatToolResult(msg, supportsImages, this.host.resolveImage, this.host.resolveFilePath)
      call.result.resolve(result)
    }
    return true
  }

  #dropTurn(conv, reason) {
    if (!conv.turn) return
    conv.turn.abandon(reason)
    conv.turn = undefined
    this.#resetSession(conv)
  }

  /**
   * Cancel the running turn but keep its Vibe session and runner, so the next
   * request continues the same conversation instead of replaying history.
   * Tool calls Pi was still running are answered with `notice` and remembered
   * in `lateIds`; their real results ride the next turn. Resolves true once Vibe
   * has acknowledged the cancel; on timeout or error the session is reset.
   */
  #interruptTurn(conv, notice) {
    const turn = conv.turn
    if (!turn) return Promise.resolve(true)
    if (conv.cancelling) return conv.cancelling
    const runner = conv.runner
    const sessionId = conv.sessionId
    for (const id of turn.pendingCalls.keys()) {
      conv.issuedIds.delete(id)
      conv.lateIds.add(id)
    }
    const live = Boolean(runner?.alive && sessionId)
    if (live && !turn.settled) runner.peer.notify('session/cancel', { sessionId })
    // Answer the calls Vibe's `run_typescript` is blocked on so the turn can unwind.
    turn.abandon(notice)
    const settleMs = this.host.cancelSettleMs ?? DEFAULT_CANCEL_SETTLE_MS
    const job = (async () => {
      const acknowledged = live && (turn.settled || await waitForTurnEnd(turn, settleMs))
      if (conv.turn === turn) conv.turn = undefined
      const intact = acknowledged && conv.runner === runner && runner.alive
      if (!intact && conv.runner === runner) this.#resetSession(conv)
      return intact
    })().finally(() => {
      if (conv.cancelling === job) conv.cancelling = undefined
      this.#makeRoom()
    })
    conv.cancelling = job
    return job
  }

  #resetSession(conv) {
    if (conv.tenantKey) {
      this.bridge.revokeSession(conv.tenantKey)
      this.tenants.delete(conv.tenantKey)
      const waiter = this.mcpListWaiters.get(conv.tenantKey)
      if (waiter) {
        this.mcpListWaiters.delete(conv.tenantKey)
        waiter.resolve(false)
      }
      conv.tenantKey = undefined
    }
    const runner = conv.runner
    this.#rememberOrDropStore(conv, runner)
    conv.runner = undefined
    conv.sessionId = undefined
    conv.serverName = undefined
    conv.fingerprint = undefined
    conv.knownIds = undefined
    conv.knownDigests = undefined
    conv.issuedIds.clear()
    conv.lateIds.clear()
    conv.reportedUsage = { prompt: 0, output: 0, cached: 0 }
    conv.keyRecord = undefined
    conv.model = undefined
    conv.effort = undefined
    if (runner) this.#retireRunner(runner)
  }

  /**
   * When a settled conversation loses its runner (idle TTL, LRU eviction), keep
   * what is needed to `session/load` it later. Any other reset deletes the store.
   */
  #rememberOrDropStore(conv, runner) {
    const storeDir = conv.storeDir
    if (!storeDir) return
    conv.storeDir = undefined
    const keep = !this.disposed && !conv.ended && !conv.isAuxiliary
      && runner?.alive && conv.sessionId && conv.fingerprint
      && Array.isArray(conv.knownDigests) && reclaimable(conv)
    if (keep) {
      const previous = this.resumable.get(conv.key)
      this.resumable.delete(conv.key)
      if (previous && previous.storeDir !== storeDir) void removeRunnerDirAsync(previous.storeDir)
      this.resumable.set(conv.key, {
        storeDir,
        vibeSessionId: conv.sessionId,
        fingerprint: conv.fingerprint,
        knownDigests: conv.knownDigests,
        issuedIds: [...conv.issuedIds],
        lateIds: [...conv.lateIds],
        reportedUsage: { ...conv.reportedUsage },
        exited: runner.exited,
      })
      while (this.resumable.size > MAX_RESUMABLE_SESSIONS) this.#discardResume(this.resumable.keys().next().value)
      return
    }
    if (this.resumable.get(conv.key)?.storeDir === storeDir) return
    void Promise.resolve(runner?.exited).catch(() => {}).finally(() => removeRunnerDirAsync(storeDir))
  }

  #retireRunner(runner) {
    if (runner.retiring) return
    runner.retiring = true
    const job = (async () => {
      runner.peer.close(new JsonRpcClosedError('ACP runner retired'))
      await runner.terminate()
    })()
    this.retirements.add(job)
    job.finally(() => {
      this.retirements.delete(job)
      this.#makeRoom()
    })
  }

  #listTools(tenantKey) {
    const conv = this.tenants.get(tenantKey)
    if (!conv) return []
    const tools = [...conv.activeTools]
    if (tools.length > 0 && !tools.some((t) => t.name === AWAIT_TOOL_NAME)) {
      tools.push({
        name: AWAIT_TOOL_NAME,
        description: 'Await the result of an in-progress Pi tool call after receiving a [PI_RELAY] notice.',
        inputSchema: {
          type: 'object',
          properties: { call_id: { type: 'string', description: 'The call_id from the [PI_RELAY] message.' } },
          required: ['call_id'],
        },
      })
    }
    return tools
  }

  async #callTool({ tenantKey, name, arguments: args, signal }) {
    const conv = this.tenants.get(tenantKey)
    const turn = conv?.turn
    if (!conv || !turn || turn.finished || turn.settled) {
      return { content: [{ type: 'text', text: 'The Pi turn is no longer active.' }], isError: true }
    }

    const relayMs = this.host.relayAfterMs ?? DEFAULT_RELAY_AFTER_MS
    let call
    if (name === AWAIT_TOOL_NAME) {
      const callId = typeof args?.call_id === 'string' ? args.call_id : ''
      call = turn.calls.get(callId)
      if (!call) {
        return {
          content: [{ type: 'text', text: `Unknown call_id "${callId}". Do not fabricate call IDs.` }],
          isError: true,
        }
      }
    } else {
      if (!conv.toolNames.has(name)) {
        return { content: [{ type: 'text', text: `Unknown Pi tool "${name}".` }], isError: true }
      }
      call = turn.park(name, args)
    }

    const settled = await Promise.race([
      call.result.promise.then((res) => ({ kind: 'result', res })),
      delay(relayMs, signal).then((ok) => ({ kind: ok ? 'relay' : 'aborted' })),
    ])

    if (settled.kind === 'result') return settled.res
    if (settled.kind === 'aborted') {
      return { content: [{ type: 'text', text: 'Tool call aborted by ACP disconnect.' }], isError: true }
    }

    const group = vibeGroupName(conv.serverName || 'pi')
    return {
      content: [{
        type: 'text',
        text: `[PI_RELAY] Tool "${call.name}" (call_id: "${call.id}") is still executing in Pi. Do NOT invoke "${call.name}" again. Immediately call \`await tools.${group}.${AWAIT_TOOL_NAME}({ call_id: "${call.id}" })\` to wait for its result.`,
      }],
      isError: false,
    }
  }

  async * #pump(conv, options, signal) {
    const turn = conv.turn
    const maxIdleMs = this.host.maxIdleMs ?? DEFAULT_MAX_IDLE_MS
    const parkSettleMs = this.host.parkSettleMs ?? DEFAULT_PARK_SETTLE_MS
    let index = 0
    let open

    const closeBlock = function* () {
      if (!open) return
      const block = open.type === 'text' ? { type: 'text', text: open.text } : { type: 'reasoning', text: open.text }
      yield { type: 'block-end', index: open.index, block }
      open = undefined
    }
    const appendBlock = function* (type, text) {
      if (open?.type !== type) {
        yield* closeBlock()
        open = { index: index++, type, text: '' }
        yield { type: 'block-start', index: open.index, blockType: type }
      }
      open.text += text
      yield type === 'text'
        ? { type: 'text-delta', index: open.index, text }
        : { type: 'reasoning-delta', index: open.index, text }
    }
    const emitStepUsage = function* (host, keyRecord, model) {
      const delta = turn.consumeUsageDelta()
      if (!delta) return
      if (keyRecord) {
        host.recordUsage(keyRecord, model, {
          input: delta.totalInput,
          output: delta.output,
          cached: delta.cached,
        })
      }
      yield {
        type: 'usage',
        usage: {
          inputTokens: delta.uncachedInput,
          outputTokens: delta.output,
          ...(delta.totalInput > 0 || delta.cached > 0 ? { cacheReadTokens: delta.cached } : {}),
        },
      }
    }

    for (;;) {
      const ready = await turn.events.wait(signal, maxIdleMs)
      if (!ready) {
        if (signal?.aborted) {
          // Esc: cancel in Vibe but keep the session for the next prompt.
          void this.#interruptTurn(conv, ABORT_TOOL_NOTICE)
          yield* closeBlock()
          yield* emitStepUsage(this.host, conv.keyRecord, options.model)
          yield { type: 'finish', reason: { kind: 'aborted', failure: { message: 'Request aborted', code: 'ABORTED' } } }
          return
        }
        turn.abandon('Timed out waiting for Vibe ACP progress.')
        yield* closeBlock()
        yield* emitStepUsage(this.host, conv.keyRecord, options.model)
        this.#resetSession(conv)
        conv.turn = undefined
        throw new AcpError(`Vibe ACP timed out after ${maxIdleMs}ms without progress`, 'TIMEOUT')
      }

      const event = turn.events.shift()
      switch (event.kind) {
        case 'thought':
          turn.produced = true
          yield* appendBlock('reasoning', event.text)
          break
        case 'text':
          turn.produced = true
          turn.producedOutput = true
          yield* appendBlock('text', event.text)
          break
        case 'park': {
          turn.produced = true
          turn.producedOutput = true
          yield* closeBlock()
          const batch = [event.call]
          const maxBatchMs = this.host.parkSettleMs !== undefined
            ? Math.max(parkSettleMs, parkSettleMs * 4)
            : DEFAULT_PARK_BATCH_MAX_MS
          const batchDeadline = Date.now() + maxBatchMs
          while (Date.now() < batchDeadline) {
            const remainingMs = Math.min(parkSettleMs, batchDeadline - Date.now())
            if (remainingMs <= 0 || !await turn.events.wait(signal, remainingMs)) break
            const next = turn.events.peek()
            if (next?.kind !== 'park') break
            turn.events.shift()
            batch.push(next.call)
          }
          if (signal?.aborted) {
            void this.#interruptTurn(conv, ABORT_TOOL_NOTICE)
            yield* emitStepUsage(this.host, conv.keyRecord, options.model)
            yield { type: 'finish', reason: { kind: 'aborted', failure: { message: 'Request aborted', code: 'ABORTED' } } }
            return
          }
          for (const call of batch) {
            const blockIndex = index++
            turn.pendingCalls.set(call.id, call)
            conv.issuedIds.add(call.id)
            yield { type: 'block-start', index: blockIndex, blockType: 'tool-call' }
            yield { type: 'tool-call-delta', index: blockIndex, id: call.id, name: call.name, argumentsDelta: call.argumentsJson }
            yield {
              type: 'block-end',
              index: blockIndex,
              block: { type: 'tool-call', id: call.id, name: call.name, arguments: call.argumentsJson },
            }
          }
          yield* emitStepUsage(this.host, conv.keyRecord, options.model)
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        case 'done': {
          const stop = event.result?.stopReason ?? 'end_turn'
          if (stop === 'end_turn' && !turn.producedOutput) {
            if (turn.produced && !turn.retriedEmpty && conv.sessionId && conv.runner?.alive && !signal?.aborted) {
              turn.retriedEmpty = true
              yield* closeBlock()
              turn.settled = false
              this.#startPrompt(conv, turn, [{
                type: 'text',
                text: 'Your previous turn stopped during reasoning without calling a tool or writing a reply. Continue now: either call the needed Pi tool via `run_typescript` or output your final response.',
              }])
              break
            }
            turn.finished = true
            yield* closeBlock()
            yield* emitStepUsage(this.host, conv.keyRecord, options.model)
            conv.turn = undefined
            throw new AcpError('Mistral Vibe ACP ended turn without output', 'EMPTY_RESPONSE')
          }
          turn.finished = true
          yield* closeBlock()
          // The Pi adapter closes the iterator as soon as it sees finish.
          conv.turn = undefined
          yield* emitStepUsage(this.host, conv.keyRecord, options.model)
          if (stop === 'end_turn') {
            yield { type: 'finish', reason: { kind: 'stop' } }
          } else if (stop === 'max_tokens') {
            yield { type: 'finish', reason: { kind: 'max-tokens' } }
          } else if (stop === 'cancelled') {
            yield { type: 'finish', reason: { kind: 'aborted', failure: { message: 'Vibe ACP cancelled the turn', code: 'ABORTED' } } }
          } else if (stop === 'refusal') {
            yield { type: 'finish', reason: { kind: 'error', failure: { message: 'Mistral Vibe refused the request', code: 'REFUSAL' } } }
          } else {
            yield { type: 'finish', reason: { kind: 'error', failure: { message: `Vibe ACP stopped: ${stop}`, code: 'PROVIDER_ERROR' } } }
          }
          return
        }
        case 'error':
          turn.finished = true
          yield* closeBlock()
          yield* emitStepUsage(this.host, conv.keyRecord, options.model)
          throw event.error
      }
    }
  }
}
