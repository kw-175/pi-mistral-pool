import test from 'node:test'
import assert from 'node:assert/strict'
import { realpathSync, existsSync } from 'node:fs'
import { delimiter, join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { buildReplayPrompt, MAX_REPLAY_BYTES, piContextWindow, PI_COMPACTION_HEADROOM_TOKENS, resolveModelSpec } from '../lib/acp-runtime.js'
import { streamModel } from '../lib/stream.js'

const pi = process.env.PATH.split(delimiter).map(p => join(p, 'pi')).find(existsSync)
const piRoot = new URL('../../', pathToFileURL(realpathSync(pi)))
const sdk = await import(new URL('node_modules/@earendil-works/pi-ai/dist/index.js', piRoot).href)

const turn = (i, text) => ({ role: i % 2 ? 'assistant' : 'user', content: [{ type: 'text', text }] })

test('rebuild replays the whole history instead of silently dropping early turns', async () => {
  // ~2 MiB of history: four times the old 512 KiB budget.
  const history = Array.from({ length: 64 }, (_, i) => turn(i, `turn-${i} ` + 'x'.repeat(32 * 1024)))
  const blocks = await buildReplayPrompt({
    system: 'sys', tools: [], serverName: 'pi', history,
    input: [{ role: 'user', content: [{ type: 'text', text: 'next' }] }], supportsImages: false,
  })
  const text = blocks.map(b => b.text ?? '').join('')
  assert.doesNotMatch(text, /omitted/)
  assert.match(text, /turn-0 /)
  assert.match(text, /turn-63 /)
})

test('history beyond the frame ceiling is reported as a context overflow Pi compacts on', async () => {
  const history = [turn(0, 'y'.repeat(2048))]
  await assert.rejects(
    buildReplayPrompt({ system: 'sys', tools: [], serverName: 'pi', history, input: [], supportsImages: false, maxBytes: 1024 }),
    (err) => {
      assert.equal(err.code, 'CONTEXT_WINDOW_EXCEEDED')
      assert.ok(sdk.isContextOverflow({ stopReason: 'error', errorMessage: err.message }), err.message)
      return true
    },
  )
  assert.ok(MAX_REPLAY_BYTES >= 4 * 1024 * 1024)
})

test('Vibe context-window errors reach Pi in a form its overflow detection matches', async () => {
  const pool = {
    async *stream() {
      yield { type: 'finish', reason: { kind: 'error', failure: { code: 'CONTEXT_WINDOW_EXCEEDED', message: 'Context limit exceeded' } } }
    },
  }
  const model = { provider: 'mistral-pool', api: 'pi-mistral-pool-acp', id: 'zai-glm-5-3' }
  const context = sdk.normalizeContext({ systemPrompt: 'sys', tools: [], messages: [{ role: 'user', content: 'hi', timestamp: Date.now() }] })
  const msg = await streamModel(sdk, () => pool, model, context, { sessionId: 's' }).result()
  assert.equal(msg.stopReason, 'error')
  assert.ok(sdk.isContextOverflow(msg), msg.errorMessage)
})

test('Pi is told a context window below Vibe auto-compaction so Pi always compacts first', () => {
  for (const id of ['zai-glm-5-3', 'zai-glm-5-3-flash', 'deepseek-v4-1-flash-1017', 'mistral-medium-latest']) {
    const spec = resolveModelSpec(id)
    assert.equal(piContextWindow(spec), spec.autoCompactThreshold - PI_COMPACTION_HEADROOM_TOKENS)
    assert.ok(piContextWindow(spec) < spec.autoCompactThreshold)
  }
  assert.equal(piContextWindow(resolveModelSpec('zai-glm-5-3')), 934_000)
})

const { createPool } = await import('../lib/pool.js')
const { fileURLToPath } = await import('node:url')
const { readdirSync } = await import('node:fs')

function configurePool(t, limit, key = 'fixture-r001') {
  const previous = { ...process.env }
  process.env.TEST_RESUME_KEY = key
  process.env.PI_MISTRAL_POOL_KEY_ENVS = 'TEST_RESUME_KEY'
  process.env.PI_MISTRAL_POOL_ACP = fileURLToPath(new URL('./fake-vibe-acp.mjs', import.meta.url))
  process.env.PI_MISTRAL_POOL_MAX_SESSIONS = String(limit)
  process.env.PI_MISTRAL_POOL_MAX_REQUESTS = String(limit)
  t.after(() => {
    for (const name of new Set([...Object.keys(process.env), ...Object.keys(previous)])) {
      if (previous[name] === undefined) delete process.env[name]
      else process.env[name] = previous[name]
    }
  })
}

async function ask(pool, sessionId, messages) {
  let text = ''
  let reason
  for await (const e of pool.stream({ provider: 'mistral-pool', model: 'zai-glm-5-3', sessionId, messages })) {
    if (e.type === 'text-delta') text += e.text
    if (e.type === 'finish') reason = e.reason
  }
  assert.equal(reason?.kind, 'stop', reason?.failure?.message)
  return text
}

const said = text => ({ role: 'assistant', content: [{ type: 'text', text }], source: { kind: 'model', provider: 'mistral-pool' } })

test('an idle-evicted conversation resumes its Vibe session instead of replaying history', { timeout: 20000 }, async t => {
  configurePool(t, 1)
  const pool = createPool()
  try {
    const a = [{ role: 'user', content: 'first question' }]
    const a1 = await ask(pool, 'resume-A', a)
    assert.match(a1, /:has_ctx=true:/)
    // One resident slot: B evicts the idle A runner.
    await ask(pool, 'resume-B', [{ role: 'user', content: 'other session' }])
    assert.equal(pool.status().resumableSessions, 1)

    a.push(said(a1), { role: 'user', content: 'second question' })
    const a2 = await ask(pool, 'resume-A', a)
    assert.match(a2, /:has_ctx=false:/, 'resumed turn must not replay the transcript: ' + a2)
    assert.match(a2, /body=second question:resumed=1/)
    assert.doesNotMatch(a2, /REPLAYED-HISTORY/)
    // Fake Vibe reports cumulative totals restored from the store: A 100 + B 100 + A 100.
    assert.equal(pool.status().accounts[0].input, 300)

    // A's resume evicted B in turn; B resumes too.
    const b2 = await ask(pool, 'resume-B', [{ role: 'user', content: 'other session' }, said('b1'), { role: 'user', content: 'again' }])
    assert.match(b2, /:has_ctx=false:body=again:resumed=1/)
  } finally { await pool.close() }
})

test('a resumed record is dropped when Pi rewrites history (compaction) and the store is deleted on session end', { timeout: 20000 }, async t => {
  configurePool(t, 1)
  const pool = createPool()
  try {
    const a = [{ role: 'user', content: 'long history' }]
    const a1 = await ask(pool, 'compact-A', a)
    await ask(pool, 'compact-B', [{ role: 'user', content: 'evictor' }])
    assert.equal(pool.status().resumableSessions, 1)
    const compacted = [{ role: 'user', content: 'summary of earlier work' }, { role: 'user', content: 'continue' }]
    const a2 = await ask(pool, 'compact-A', compacted)
    assert.match(a2, /:has_ctx=true:/)
    assert.doesNotMatch(a2, /resumed=1/)
    assert.equal(pool.status().resumableSessions, 1, 'only B remains resumable')
    pool.endSession('compact-B')
    assert.equal(pool.status().resumableSessions, 0)
    void a1
  } finally { await pool.close() }
})

test('a session Vibe cannot load falls back to a full replay on the same turn', { timeout: 20000 }, async t => {
  configurePool(t, 1, 'fixture-loadfail')
  const pool = createPool()
  try {
    const a = [{ role: 'user', content: 'first' }]
    const a1 = await ask(pool, 'fail-A', a)
    await ask(pool, 'fail-B', [{ role: 'user', content: 'evictor' }])
    a.push(said(a1), { role: 'user', content: 'second' })
    const a2 = await ask(pool, 'fail-A', a)
    assert.match(a2, /:has_ctx=true:/, a2)
    assert.doesNotMatch(a2, /resumed=1/)
  } finally { await pool.close() }
})

async function run(pool, sessionId, messages, extra = {}) {
  let text = ''
  let reason
  const calls = []
  for await (const e of pool.stream({ provider: 'mistral-pool', model: 'zai-glm-5-3', sessionId, messages, ...extra })) {
    if (e.type === 'text-delta') text += e.text
    if (e.type === 'block-end' && e.block?.type === 'tool-call') calls.push(e.block)
    if (e.type === 'finish') reason = e.reason
  }
  return { text, reason, calls }
}

const tools = [{ name: 'read', parameters: { type: 'object' } }]

test('a steering message after a parked tool keeps the Vibe session and sends the real result', { timeout: 20000 }, async t => {
  configurePool(t, 2)
  const pool = createPool()
  try {
    const history = [{ role: 'user', content: 'TRIGGER_TOOL' }]
    const first = await run(pool, 'steer', history, { tools })
    assert.equal(first.reason.kind, 'tool-calls')
    const [call] = first.calls
    history.push(
      { role: 'assistant', content: [call], source: { kind: 'model', provider: 'mistral-pool' } },
      { role: 'tool', toolCallId: call.id, content: [{ type: 'text', text: 'file-body' }] },
      { role: 'user', content: 'steer: also check README' },
    )
    const next = await run(pool, 'steer', history, { tools })
    assert.equal(next.reason.kind, 'stop', next.reason.failure?.message)
    // turn=2 on the same runner, no transcript replay, real result delivered as a late result.
    assert.match(next.text, /:turn=2:/, next.text)
    assert.match(next.text, /:has_ctx=false:/)
    assert.match(next.text, /body=steer: also check README/)
    assert.match(next.text, /:late=\[file-body\]/)
    assert.equal(pool.status().liveSessions, 1)
    assert.equal(pool.status().activeTurns, 0)

    // The late result is not resent on the following turn.
    history.push(said(next.text), { role: 'user', content: 'third' })
    const third = await run(pool, 'steer', history, { tools })
    assert.match(third.text, /:turn=3:.*body=third/)
    assert.doesNotMatch(third.text, /late=/)
  } finally { await pool.close() }
})

test('Esc cancels the Vibe turn but keeps the session for the next prompt', { timeout: 20000 }, async t => {
  configurePool(t, 1)
  const pool = createPool()
  try {
    const history = [{ role: 'user', content: 'TRIGGER_NEVER_FINISH' }]
    const controller = new AbortController()
    const pending = run(pool, 'esc', history, { signal: controller.signal })
    while (pool.status().liveSessions < 1) await new Promise(r => setTimeout(r, 10))
    await new Promise(r => setTimeout(r, 50))
    controller.abort()
    assert.equal((await pending).reason.kind, 'aborted')

    history.push({ role: 'user', content: 'after esc' })
    const next = await run(pool, 'esc', history)
    assert.equal(next.reason.kind, 'stop', next.reason.failure?.message)
    assert.match(next.text, /:turn=2:/, next.text)
    assert.match(next.text, /:has_ctx=false:body=after esc/)
  } finally { await pool.close() }
})

test('Esc while Pi runs a tool, then a new prompt: the aborted result rides the same session', { timeout: 20000 }, async t => {
  configurePool(t, 1)
  const pool = createPool()
  try {
    const history = [{ role: 'user', content: 'TRIGGER_TOOL' }]
    const first = await run(pool, 'esc-tool', history, { tools })
    const [call] = first.calls
    history.push(
      { role: 'assistant', content: [call], source: { kind: 'model', provider: 'mistral-pool' } },
      { role: 'tool', toolCallId: call.id, isError: true, content: [{ type: 'text', text: 'Operation aborted' }] },
      { role: 'user', content: 'do something else' },
    )
    const next = await run(pool, 'esc-tool', history, { tools })
    assert.match(next.text, /:turn=2:.*:has_ctx=false:body=do something else/, next.text)
    assert.match(next.text, /:late=\[Operation aborted\]/)
  } finally { await pool.close() }
})
