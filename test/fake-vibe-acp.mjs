#!/usr/bin/env node
/**
 * Scriptable mock `vibe-acp` binary for `tests/acp.test.mjs`.
 *
 * Implements the ACP v1 JSON-RPC 2.0 subset and exercises Streamable-HTTP MCP
 * tool discovery, tool calls, `[PI_RELAY]` -> `pi_await_result`, permissions,
 * cancellation, cumulative `usage_update`, and `402` key failover.
 */

import { existsSync, readFileSync, appendFileSync, writeFileSync, mkdirSync } from 'node:fs'
import { join, dirname, sep } from 'node:path'
const stdin = process.stdin
const stdout = process.stdout
stdin.setEncoding('utf8')

let buffer = ''
let mcpConfig = null
let activePrompt = null
let turnCount = 0
let cumPrompt = 0
let cumOutput = 0
let cumCached = 0
let lastPromptWasAlwaysEmpty = false
let sessionId = 'fake-vibe-session-1'
// With `[session_logging] save_dir`, sessions persist there and `session/load` resumes them.
let resumed = false
function sessionStore() {
  const vibeHome = process.env.VIBE_HOME || ''
  const cfg = vibeHome && existsSync(join(vibeHome, 'config.toml')) ? readFileSync(join(vibeHome, 'config.toml'), 'utf8') : ''
  return /^enabled = true\nsave_dir = "([^"]+)"/m.exec(cfg)?.[1] ?? ''
}


// Test-observability additions (used only by opt-in triggers; default behavior unchanged):
// - startupTools: tool names captured from the MCP `tools/list` response at session start.
// - inference events: every prompt start/end is appended to `<pooltmp>/inference-events.jsonl`
//   when VIBE_HOME has the pool runner layout `<pooltmp>/cache/mistral-vibe-acp/runners/<n>/vibe_home`,
//   so a harness can count truly concurrent inferences per process, independent of pool-side counters.
let startupTools = []

function inferenceLogPath() {
  const vibeHome = process.env.VIBE_HOME || ''
  if (!vibeHome) return null
  const parts = vibeHome.split(sep)
  if (parts[parts.length - 1] !== 'vibe_home') return null
  if (parts[parts.length - 3] !== 'runners') return null
  if (parts[parts.length - 4] !== 'mistral-vibe-acp') return null
  if (parts[parts.length - 5] !== 'cache') return null
  let dir = dirname(vibeHome) // runners/<n>
  for (let i = 0; i < 4; i += 1) dir = dirname(dir) // -> <pooltmp>
  return join(dir, 'inference-events.jsonl')
}

function logInference(event) {
  try {
    const path = inferenceLogPath()
    if (path) appendFileSync(path, `${JSON.stringify({ t: Date.now(), pid: process.pid, ev: event, turn: turnCount })}\n`)
  } catch { /* observability must never break the fake peer */ }
}
function send(msg) {
  stdout.write(`${JSON.stringify({ jsonrpc: '2.0', ...msg })}\n`)
}

function sendNotify(method, params) {
  send({ method, params })
}

let reqId = 1
const pendingClientReqs = new Map()
function requestClient(method, params) {
  const id = `agent_${reqId++}`
  return new Promise((resolve, reject) => {
    pendingClientReqs.set(id, { resolve, reject })
    send({ id, method, params })
  })
}

async function mcpPost(method, params) {
  if (!mcpConfig) throw new Error('No MCP server registered')
  const headers = { 'content-type': 'application/json' }
  for (const h of mcpConfig.headers ?? []) {
    headers[h.name] = h.value
  }
  const body = method === 'notifications/initialized'
    ? { jsonrpc: '2.0', method, params }
    : { jsonrpc: '2.0', id: reqId++, method, params }
  const res = await fetch(mcpConfig.url, {
    method: 'POST',
    headers,
    body: JSON.stringify(body),
  })
  if (res.status === 202) return null
  const ctype = res.headers.get('content-type') || ''
  if (ctype.includes('text/event-stream')) {
    const text = await res.text()
    const lines = text.split('\n')
    let last = null
    for (const line of lines) {
      if (line.startsWith('data:')) {
        last = JSON.parse(line.slice(5).trim())
      }
    }
    return last?.result
  }
  const json = await res.json()
  return json.result
}

function promptText(blocks) {
  return (blocks ?? []).map((b) => (b.type === 'text' ? b.text : `[${b.type}]`)).join('\n')
}

async function handlePrompt(rpcId, params) {
  const apiKey = process.env.MISTRAL_API_KEY || ''
  const vibeHome = process.env.VIBE_HOME || ''
  const configToml = vibeHome && existsSync(join(vibeHome, 'config.toml'))
    ? readFileSync(join(vibeHome, 'config.toml'), 'utf8')
    : ''

  const model = /active_model\s*=\s*"([^"]+)"/.exec(configToml)?.[1]
  if (apiKey.includes('crashleak')) {
    process.stderr.write(`fatal panic authenticating MISTRAL_API_KEY=${apiKey}\n`)
    process.exit(1)
  }
  if (apiKey.includes('leaksecret')) {
    send({ id: rpcId, error: { code: -31002, message: `HTTP 401: invalid API key ${apiKey}` } })
    return
  }
  if (apiKey.includes('huge429')) {
    send({ id: rpcId, error: { code: -31001, message: 'HTTP 429: retry-after: 999999999999999' } })
    return
  }
  if (apiKey.includes('zeroempty')) {
    send({ id: rpcId, result: { stopReason: 'end_turn' } })
    return
  }
  if (apiKey.includes('disconnect')) {
    send({ id: rpcId, error: { code: -32603, message: 'Server disconnected without sending a response.' } })
    return
  }
  if (apiKey.includes('tempunavail')) {
    send({ id: rpcId, error: { code: -32603, message: 'Model zai-glm-5-3 is temporarily unavailable' } })
    return
  }
  if ((apiKey.includes('denied') && model === 'zai-glm-5-3') || apiKey.includes('limited') || apiKey.includes('invalid')) {
    const message = apiKey.includes('limited') ? 'HTTP 429: retry-after: 1' :
      apiKey.includes('invalid') ? 'HTTP 401: invalid API key' : 'HTTP 403: model access denied'
    send({ id: rpcId, error: { code: -32603, message } })
    return
  }

  if (apiKey.includes('dead')) {
    send({
      id: rpcId,
      error: { code: -32603, message: 'Provider billing denied (HTTP 402): insufficient credits' },
    })
    return
  }

  turnCount += 1
  const text = promptText(params.prompt)
  let cancelled = false
  activePrompt = {
    cancel: () => { cancelled = true },
  }
  logInference('start')
  try {
    if (text.includes('TRIGGER_PERMISSION')) {
      const denyRes = await requestClient('session/request_permission', {
        sessionId,
        toolCall: { toolCallId: 'tc_bash', name: 'bash', _meta: { toolName: 'bash' } },
        options: [
          { optionId: 'allow_once', kind: 'allow_once', name: 'Allow once' },
          { optionId: 'reject_once', kind: 'reject_once', name: 'Reject once' },
        ],
      })
      const allowRes = await requestClient('session/request_permission', {
        sessionId,
        toolCall: { toolCallId: 'tc_ts', name: 'run_typescript', _meta: { toolName: 'run_typescript' } },
        options: [
          { optionId: 'allow_once', kind: 'allow_once', name: 'Allow once' },
          { optionId: 'reject_once', kind: 'reject_once', name: 'Reject once' },
        ],
      })
      sendNotify('session/update', {
        sessionId,
        update: {
          sessionUpdate: 'agent_message_chunk',
          content: { type: 'text', text: `perm:${denyRes?.outcome?.optionId}/${allowRes?.outcome?.optionId}` },
        },
      })
      cumPrompt += 10
      cumOutput += 5
      send({ id: rpcId, result: { stopReason: 'end_turn', usage: { inputTokens: cumPrompt, outputTokens: cumOutput } } })
      return
    }

    if (text.includes('TRIGGER_THOUGHT_CUTOFF_ONCE') || text.includes('TRIGGER_THOUGHT_ONLY_ALWAYS') || (turnCount > 1 && lastPromptWasAlwaysEmpty)) {
      if (text.includes('TRIGGER_THOUGHT_ONLY_ALWAYS')) lastPromptWasAlwaysEmpty = true
      sendNotify('session/update', {
        sessionId,
        update: { sessionUpdate: 'agent_thought_chunk', content: { type: 'text', text: 'cutoff mid-thought...' } },
      })
      cumPrompt += 50
      cumOutput += 12
      send({ id: rpcId, result: { stopReason: 'end_turn', usage: { inputTokens: cumPrompt, outputTokens: cumOutput } } })
      return
    }

    if (text.includes('TRIGGER_MIDSTREAM_402')) {
      sendNotify('session/update', {
        sessionId,
        update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'partial-before-402' } },
      })
      await new Promise((r) => setTimeout(r, 20))
      send({ id: rpcId, error: { code: -32603, message: 'HTTP 402: monthly allowance reached' } })
      return
    }

    if (text.includes('TRIGGER_STRAY_STDOUT')) {
      stdout.write('WARNING: stray non-json banner on child stdout\n')
    }

    if (text.includes('TRIGGER_NEVER_FINISH')) {
      sendNotify('session/update', {
        sessionId,
        update: { sessionUpdate: 'agent_thought_chunk', content: { type: 'text', text: 'wedged...' } },
      })
      await new Promise((resolve) => {
        const check = setInterval(() => {
          if (cancelled) { clearInterval(check); resolve() }
        }, 25)
        check.unref?.()
      })
      send({ id: rpcId, result: { stopReason: 'cancelled' } })
      return
    }

    if (text.includes('TRIGGER_SLOW_HANG')) {
      sendNotify('session/update', {
        sessionId,
        update: { sessionUpdate: 'agent_thought_chunk', content: { type: 'text', text: 'thinking...' } },
      })
      for (let i = 0; i < 40 && !cancelled; i += 1) {
        await new Promise((r) => setTimeout(r, 50))
      }
      send({ id: rpcId, result: { stopReason: cancelled ? 'cancelled' : 'end_turn' } })
      return
    }

    const holdMatch = /TRIGGER_HOLD_(\d+)/.exec(text)
    if (holdMatch) {
      const holdMs = Math.min(Number(holdMatch[1]), 120000)
      sendNotify('session/update', {
        sessionId,
        update: { sessionUpdate: 'agent_thought_chunk', content: { type: 'text', text: `holding ${holdMs}ms` } },
      })
      const deadline = Date.now() + holdMs
      while (!cancelled && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 50))
      }
      sendNotify('session/update', {
        sessionId,
        update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: `hold:${cancelled ? 'cancelled' : 'done'}:${holdMs}` } },
      })
      send({ id: rpcId, result: { stopReason: cancelled ? 'cancelled' : 'end_turn', usage: { inputTokens: 10, outputTokens: 5 } } })
      return
    }

    if (text.includes('TRIGGER_PARALLEL')) {
      cumPrompt += 100
      cumOutput += 20
      cumCached += 40
      sendNotify('session/update', {
        sessionId,
        update: {
          sessionUpdate: 'usage_update',
          used: 100,
          size: 1048576,
          _meta: { promptTokens: cumPrompt, completionTokens: cumOutput, cachedTokens: cumCached },
        },
      })
      const [r1, r2] = await Promise.all([
        mcpPost('tools/call', { name: 'read', arguments: { path: 'a.txt' } }),
        mcpPost('tools/call', { name: 'grep', arguments: { query: 'foo' } }),
      ])
      const t1 = r1?.content?.[0]?.text ?? ''
      const t2 = r2?.content?.[0]?.text ?? ''
      cumPrompt += 180
      cumOutput += 15
      cumCached += 120
      sendNotify('session/update', {
        sessionId,
        update: {
          sessionUpdate: 'agent_message_chunk',
          content: { type: 'text', text: `parallel:${t1}+${t2}` },
        },
      })
      send({
        id: rpcId,
        result: {
          stopReason: 'end_turn',
          usage: { inputTokens: cumPrompt, outputTokens: cumOutput, cachedReadTokens: cumCached },
        },
      })
      return
    }

    if (text.includes('TRIGGER_TOOL')) {
      sendNotify('session/update', {
        sessionId,
        update: { sessionUpdate: 'agent_thought_chunk', content: { type: 'text', text: 'calling tool' } },
      })
      cumPrompt += 120
      cumOutput += 15
      cumCached += 20
      sendNotify('session/update', {
        sessionId,
        update: {
          sessionUpdate: 'usage_update',
          used: 120,
          size: 1048576,
          _meta: { promptTokens: cumPrompt, completionTokens: cumOutput, cachedTokens: cumCached },
        },
      })
      const toolName = /TRIGGER_TOOLCALL_([A-Za-z0-9_]+)/.exec(text)?.[1] ?? 'read'
      let res = await mcpPost('tools/call', { name: toolName, arguments: { path: 'hello.txt' } })
      let txt = res?.content?.[0]?.text ?? ''
      let relayed = false
      for (let hop = 0; hop < 5 && txt.includes('[PI_RELAY]'); hop += 1) {
        const relayMatch = /call_id:\s*"([^"]+)"/.exec(txt)
        if (!relayMatch) break
        relayed = true
        res = await mcpPost('tools/call', { name: 'pi_await_result', arguments: { call_id: relayMatch[1] } })
        txt = res?.content?.[0]?.text ?? ''
      }
      if (cancelled) {
        send({ id: rpcId, result: { stopReason: 'cancelled', usage: { inputTokens: cumPrompt, outputTokens: cumOutput, cachedReadTokens: cumCached } } })
        return
      }
      if (txt.includes('TRIGGER_POST_TOOL_402')) {
        send({ id: rpcId, error: { code: -32603, message: 'HTTP 402: monthly allowance reached' } })
        return
      }
      if (relayed) txt = `relayed:${txt}`
      cumPrompt += 200
      cumOutput += 12
      cumCached += 120
      sendNotify('session/update', {
        sessionId,
        update: {
          sessionUpdate: 'agent_message_chunk',
          content: { type: 'text', text: `tool:${txt}` },
        },
      })
      send({
        id: rpcId,
        result: {
          stopReason: 'end_turn',
          usage: { inputTokens: cumPrompt, outputTokens: cumOutput, cachedReadTokens: cumCached },
        },
      })
      return
    }

    cumPrompt += 100
    cumOutput += 10
    cumCached += turnCount > 1 ? 80 : 0
    sendNotify('session/update', {
      sessionId,
      update: {
        sessionUpdate: 'agent_thought_chunk',
        content: { type: 'text', text: 'reasoning' },
      },
    })
    const activeMatch = /active_model\s*=\s*"([^"]+)"/.exec(configToml)
    const activeModel = activeMatch ? activeMatch[1] : 'unknown'
    const activeEffort = new RegExp(`alias\\s*=\\s*"${activeModel.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}"[\\s\\S]*?thinking\\s*=\\s*"([^"]+)"`).exec(configToml)?.[1] ?? ''
    sendNotify('session/update', {
      sessionId,
      update: {
        sessionUpdate: 'agent_message_chunk',
        content: {
          type: 'text',
          text: `ok:turn=${turnCount}:key=${apiKey.slice(-4)}:model=${activeModel}:has_ctx=${text.includes('<pi_context>')}:body=${text.split('\n').pop()}${resumed ? ':resumed=1' : ''}${text.includes('these are the actual results') ? `:late=[${[...text.matchAll(/<history_result id="([^"]+)"[^>]*>\n([^\n]*)/g)].map((m) => m[2]).join(',')}]` : ''}${text.includes('ECHO_TOOLS') ? `:tools=[${startupTools.join(',')}]` : ''}${text.includes('ECHO_PROMPT') ? `:srv=${mcpConfig?.name ?? 'none'}:agent=${/default_agent\s*=\s*"([^"]+)"/.exec(configToml)?.[1] ?? ''}:effort=${activeEffort}:has_pic=${text.includes('</picture>')}:has_dsh=${/DeepSeek Harness|<dsh_|\[DSH_RELAY\]|dsh_await_result/i.test(text + configToml)}` : ''}`,
        },
      },
    })
    send({
      id: rpcId,
      result: {
        stopReason: 'end_turn',
        usage: { inputTokens: cumPrompt, outputTokens: cumOutput, cachedReadTokens: cumCached },
      },
    })
  } finally {
    logInference('end')
    activePrompt = null
    const store = sessionStore()
    if (store) writeFileSync(join(store, sessionId + '.fake'), JSON.stringify({ cumPrompt, cumOutput, cumCached }))
  }
}

async function onMessage(msg) {
  if (msg.method === undefined && msg.id !== undefined) {
    const waiter = pendingClientReqs.get(msg.id)
    if (waiter) {
      pendingClientReqs.delete(msg.id)
      waiter.resolve(msg.result)
    }
    return
  }

  if (msg.method === 'session/cancel') {
    activePrompt?.cancel()
    return
  }

  const id = msg.id
  if (id === undefined || id === null) return

  switch (msg.method) {
    case 'initialize':
      send({
        id,
        result: {
          protocolVersion: 1,
          agentCapabilities: { loadSession: true, promptCapabilities: { image: true, audio: false, embeddedContext: true } },
          agentInfo: { name: '@mistralai/mistral-vibe', title: 'Mistral Vibe', version: '3.1.3-fake' },
        },
      })
      break
    case 'session/load': {
      const store = sessionStore()
      const sid = String(msg.params?.sessionId ?? '')
      if (!store || !existsSync(join(store, sid + '.fake')) || (process.env.MISTRAL_API_KEY || '').includes('loadfail')) {
        send({ id, error: { code: -32602, message: 'Session not found: ' + sid } })
        break
      }
      sessionId = sid
      resumed = true
      const saved = JSON.parse(readFileSync(join(store, sid + '.fake'), 'utf8'))
      cumPrompt = saved.cumPrompt; cumOutput = saved.cumOutput; cumCached = saved.cumCached
      mcpConfig = msg.params?.mcpServers?.[0] ?? null
      // Real Vibe replays the transcript and its cumulative usage before answering.
      sendNotify('session/update', { sessionId, update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'REPLAYED-HISTORY' } } })
      sendNotify('session/update', { sessionId, update: { sessionUpdate: 'usage_update', used: 1, size: 1048576, _meta: { promptTokens: cumPrompt, completionTokens: cumOutput, cachedTokens: cumCached } } })
      send({ id, result: { modes: { currentModeId: 'pi-bridge', availableModes: [] }, configOptions: [] } })
      break
    }
    case 'session/new': {
      mcpConfig = msg.params?.mcpServers?.[0] ?? null
      if (sessionStore()) {
        mkdirSync(sessionStore(), { recursive: true })
        sessionId = 'fake-vibe-' + process.pid + '-' + Date.now()
        writeFileSync(join(sessionStore(), sessionId + '.fake'), JSON.stringify({ cumPrompt: 0, cumOutput: 0, cumCached: 0 }))
      }
      send({
        id,
        result: {
          sessionId,
          modes: { currentModeId: 'pi-bridge', availableModes: [{ id: 'pi-bridge', name: 'Pi Bridge' }] },
          configOptions: [],
        },
      })
      if (mcpConfig) {
        setTimeout(() => {
          void (async () => {
            await mcpPost('initialize', { protocolVersion: '2025-06-18', capabilities: {} })
            await mcpPost('notifications/initialized', {})
            const list = await mcpPost('tools/list', {})
            if (Array.isArray(list?.tools)) startupTools = list.tools.map((t) => t?.name).filter(Boolean)
          })().catch(() => {})
        }, 15)
      }
      break
    }
    case 'session/prompt':
      void handlePrompt(id, msg.params)
      break
    case 'session/close':
      send({ id, result: {} })
      break
    default:
      send({ id, error: { code: -32601, message: `Method not found: ${msg.method}` } })
      break
  }
}

stdin.on('data', (chunk) => {
  buffer += chunk
  let nl = buffer.indexOf('\n')
  while (nl >= 0) {
    const line = buffer.slice(0, nl).trim()
    buffer = buffer.slice(nl + 1)
    if (line) {
      try { void onMessage(JSON.parse(line)) } catch { /* ignore */ }
    }
    nl = buffer.indexOf('\n')
  }
})
