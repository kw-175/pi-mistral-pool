import { tmpdir } from 'node:os'
import { randomUUID } from 'node:crypto'
import test from 'node:test'
import assert from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import { PassThrough } from 'node:stream'
import { connect as connectSocket } from 'node:net'
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { acquirePool, computeDefaultCapacity } from '../lib/pool.js'
import { wireExtensionLifecycle } from '../lib/lifecycle.js'
import { streamModel } from '../lib/stream.js'
import {
  buildVibeChildEnv,
  MAX_RETRY_AFTER_MS,
  mapAcpError,
  prepareRunnerVibeHome,
  readFirstLineSessionId,
  reapOrphanHostRegistries,
  resolveVibeBinary,
} from '../lib/acp-runtime.js'
import { JsonRpcPeer, JsonRpcRemoteError } from '../lib/jsonrpc.js'
import { McpBridge } from '../lib/mcp-bridge.js'

import { realpathSync } from 'node:fs'
import { delimiter, join } from 'node:path'
import { existsSync } from 'node:fs'
import { pathToFileURL } from 'node:url'

const pi = process.env.PATH.split(delimiter).map(p => join(p,'pi')).find(existsSync)
const piRoot = new URL('../../', pathToFileURL(realpathSync(pi)))
const sdk = await import(new URL('node_modules/@earendil-works/pi-ai/dist/index.js', piRoot).href)

test('six overlapping Pi tool turns survive sibling shutdown and return the correct result to each session', async () => {
  process.env.PI_MISTRAL_POOL_KEY_ENVS = 'TEST_POOL_A,TEST_POOL_B'
  process.env.TEST_POOL_A = 'fixture-a001'
  process.env.TEST_POOL_B = 'fixture-b002'
  process.env.PI_MISTRAL_POOL_ACP = fileURLToPath(new URL('./fake-vibe-acp.mjs', import.meta.url))
  const model = {provider:'mistral-pool', api:'pi-mistral-pool-acp', id:'zai-glm-5-3'}
  const tool = {name:'read', description:'Read fixture', parameters:{type:'object', properties:{path:{type:'string'}}}}
  const owners = Array.from({length:6}, acquirePool)
  const contexts = owners.map((_,i) => [{ role:'user', content:'TRIGGER_TOOL '+i, timestamp:Date.now() }])
  async function turn(i) {
    const context = sdk.normalizeContext({systemPrompt:'test',tools:[tool],messages:contexts[i]})
    return streamModel(sdk, () => owners[i].get(), model, context, { sessionId:'burst-'+i, reasoning:'max' }).result()
  }
  try {
    const first = await Promise.all(owners.map((_,i) => turn(i)))
    for (const [i,msg] of first.entries()) {
      assert.equal(msg.stopReason,'toolUse',msg.errorMessage)
      const call = msg.content.find(b => b.type==='toolCall')
      assert.equal(call.name,'read')
      contexts[i].push(msg,{role:'toolResult',toolName:call.name,toolCallId:call.id,content:[{type:'text',text:'result-'+i}],isError:false,timestamp:Date.now()})
    }
    await Promise.all(owners.map(async (_,i) => {
      const msg = await turn(i)
      assert.equal(msg.stopReason,'stop',msg.errorMessage)
      assert.equal(msg.content.find(b => b.type==='text')?.text,'tool:result-'+i)
      await owners[i].release()
    }))
  } finally { await Promise.all(owners.map(o => o.release())) }
})

test('DSH account selection separates new sessions and keeps follow-up turns pinned', async () => {
  process.env.PI_MISTRAL_POOL_KEY_ENVS = 'TEST_POOL_A,TEST_POOL_B'
  process.env.TEST_POOL_A = 'fixture-a001'
  process.env.TEST_POOL_B = 'fixture-b002'
  process.env.PI_MISTRAL_POOL_ACP = fileURLToPath(new URL('./fake-vibe-acp.mjs', import.meta.url))
  const owner = acquirePool()
  async function query(sessionId, n) {
    const messages = Array.from({length:n}, (_,i) => ({role:'user',content:'test '+i}))
    let text = ''
    for await (const e of owner.get().stream({provider:'mistral-pool',model:'zai-glm-5-3',sessionId,messages})) {
      if (e.type === 'text-delta') text += e.text
      if (e.type === 'finish') assert.equal(e.reason.kind,'stop',e.reason.failure?.message)
    }
    return text.match(/key=(\w+)/)?.[1]
  }
  try {
    const first = await Promise.all([query('A',1),query('B',1)])
    assert.deepEqual(new Set(first),new Set(['a001','b002']))
    assert.deepEqual(await Promise.all([query('A',2),query('B',2)]),first)
  } finally { await owner.release() }
})

const { createPool } = await import('../lib/pool.js')
const fake = fileURLToPath(new URL('./fake-vibe-acp.mjs', import.meta.url))

function configure(t, credentials, limit = 8) {
  const previous = { ...process.env }
  const names = credentials.map((value,i) => {
    const name = 'TEST_MISTRAL_' + i
    process.env[name] = value
    return name
  })
  process.env.PI_MISTRAL_POOL_KEY_ENVS = names.join(',')
  process.env.PI_MISTRAL_POOL_ACP = fake
  process.env.PI_MISTRAL_POOL_MAX_SESSIONS = String(limit)
  process.env.PI_MISTRAL_POOL_MAX_REQUESTS = String(limit)
  t.after(() => {
    for (const name of new Set([...Object.keys(process.env), ...Object.keys(previous)])) {
      if (previous[name] === undefined) delete process.env[name]
      else if (previous[name] !== process.env[name]) process.env[name] = previous[name]
    }
  })
}

async function query(pool, sessionId, opts = {}) {
  const chunks = []
  for await (const event of pool.stream({
    provider: 'mistral-pool', model: 'zai-glm-5-3', sessionId,
    messages: [{role:'user',content:'hello'}], ...opts,
  })) chunks.push(event)
  return {reason:chunks.at(-1).reason, text:chunks.filter(c=>c.type==='text-delta').map(c=>c.text).join(''), chunks}
}

test('eight completed conversations immediately admit a ninth', { timeout: 10000 }, async t => {
  configure(t,['fixture-test'])
  const pool = createPool()
  try {
    const first = await Promise.all(Array.from({length:8},(_,i)=>query(pool,String(i))))
    assert.ok(first.every(r => r.reason.kind === 'stop'))
    assert.equal(pool.status().liveSessions,8)
    const start = performance.now()
    assert.equal((await query(pool,'ninth')).reason.kind,'stop')
    t.diagnostic('ninth request and reply: '+Math.round(performance.now()-start)+' ms')
    assert.equal(pool.status().liveSessions,8)
  } finally { await pool.close() }
})

test('a queued resident cannot evict or starve a parked tool continuation', { timeout: 10000 }, async t => {
  configure(t,['fixture-test'],1)
  const pool = createPool()
  const messages = [{role:'user',content:'TRIGGER_TOOL'}]
  const tools = [{name:'read',parameters:{type:'object'}}]
  try {
    const first = await query(pool,'parked',{messages, tools})
    const call = first.chunks.find(e=>e.block?.type==='tool-call').block
    let completed = false
    const next = query(pool,'next').then(r=>{completed=true;return r})
    while (pool.status().waitingForProcess < 1) await new Promise(r=>setTimeout(r,10))
    assert.equal(completed,false)
    const resumed = await query(pool,'parked',{tools,messages:[...messages,
      {role:'assistant',content:[call],source:{kind:'model',provider:'mistral-pool'}},
      {role:'tool',toolCallId:call.id,content:[{type:'text',text:'still mine'}]}]})
    assert.equal(resumed.text,'tool:still mine')
    assert.equal((await next).reason.kind,'stop')
  } finally { await pool.close() }
})

test('a missing explicit pool file fails even with a fallback credential', t => {
  configure(t,[])
  process.env.MISTRAL_API_KEY='fixture-fallback'
  process.env.PI_MISTRAL_POOL_FILE=join(tmpdir(),'missing-'+randomUUID()+'.json')
  assert.throws(()=>createPool(),e=>e.code==='ENOENT' && e.path===process.env.PI_MISTRAL_POOL_FILE)
})

for (const [failure,code,status] of [
  ['denied','MODEL_DENIED','active'], ['limited','RATE_LIMIT','active'],
  ['invalid','AUTH','auth_failed'], ['dead','QUOTA','exhausted'],
]) {
  test('classifies '+failure+' and uses a healthy account', async t => {
    configure(t,['fixture-'+failure,'fixture-good'])
    const pool=createPool()
    try {
      const result=await query(pool,'retry')
      assert.equal(result.reason.kind,'stop')
      const [first,second]=pool.status().accounts
      assert.equal(first.lastError.code,code)
      assert.equal(first.status,status)
      assert.equal(second.inFlight,0)
      assert.ok(second.input>0 && second.output>0)
      assert.deepEqual(first.blockedModels, failure==='denied'?['zai-glm-5-3']:[])
      if(failure==='limited') assert.ok(Date.parse(first.cooldownUntil)>Date.now())
      if(failure==='denied') {
        const other=await query(pool,'other',{model:'zai-glm-5-3-flash'})
        assert.match(other.text,/key=nied/)
      }
    } finally {await pool.close()}
  })
}

test('new work prefers an idle key over one running a long request',async t=>{
  configure(t,['fixture-busy','fixture-idle'])
  const pool=createPool()
  try {
    const slow=query(pool,'long',{messages:[{role:'user',content:'TRIGGER_SLOW_HANG'}]})
    for(let i=0;i<100 && pool.status().accounts[0].inFlight===0;i++) await new Promise(r=>setTimeout(r,5))
    for(let i=0;i<4;i++) assert.match((await query(pool,'short'+i)).text,/key=idle/)
    assert.equal((await slow).reason.kind,'stop')
    assert.deepEqual(pool.status().accounts.map(k=>k.inFlight),[0,0])
  } finally {await pool.close()}
})

test('finishing one Pi session releases a terminal tool call even when its host sends no further turn', {timeout:10000}, async t=>{
  configure(t,['fixture-test'],1)
  const pool=createPool()
  try {
    const first=await query(pool,'terminal',{tools:[{name:'read',parameters:{type:'object'}}],
      messages:[{role:'user',content:'TRIGGER_TOOL'}]})
    assert.equal(first.reason.kind,'tool-calls')
    const next=query(pool,'next')
    pool.endSession('terminal')
    assert.equal((await next).reason.kind,'stop')
  } finally {await pool.close()}
})

test('memory-only session settlement frees a stranded tool, preserves siblings, and allows resume', {timeout:10000}, async t=>{
  configure(t,['fixture-test'],2)
  const owner=acquirePool(sdk.registerSessionResourceCleanup)
  try {
    const pool=owner.get()
    const parked={tools:[{name:'read',parameters:{type:'object'}}],messages:[{role:'user',content:'TRIGGER_TOOL'}]}
    for(const id of ['memory-a','memory-b']) assert.equal((await query(pool,id,parked)).reason.kind,'tool-calls')
    const waiting=query(pool,'third')
    owner.settleMemorySession('memory-a')
    assert.equal((await waiting).reason.kind,'stop')
    assert.equal(pool.status().conversations,2)
    // No file, shutdown handler, or agent_settled notification for this child.
    sdk.cleanupSessionResources('memory-b')
    assert.equal(pool.status().conversations,1)
    sdk.cleanupSessionResources('memory-b')
    assert.equal((await query(pool,'memory-a')).reason.kind,'stop')
    owner.settleMemorySession('memory-a')
    assert.equal(pool.status().conversations,2)
  } finally {await owner.release()}
})

test('admission queues survive the old deadline, drop cancelled waiters and resume in FIFO order', {timeout:45000}, async t=>{
  configure(t,['fixture-test'],1)
  delete process.env.PI_MISTRAL_POOL_QUEUE_TIMEOUT_MS
  const pool=createPool()
  try {
    const first=await query(pool,'park',{tools:[{name:'read',parameters:{type:'object'}}],
      messages:[{role:'user',content:'TRIGGER_TOOL'}]})
    assert.equal(first.reason.kind,'tool-calls')
    const controller=new AbortController()
    const cancelled=query(pool,'cancel',{signal:controller.signal})
    const ended=query(pool,'ended')
    const order=[]
    const survivors=['a','b'].map(id=>query(pool,id).then(r=>{order.push(id);return r.reason.kind}))
    while(pool.status().waitingForProcess!==4) await new Promise(r=>setTimeout(r,10))
    controller.abort()
    pool.endSession('ended')
    assert.deepEqual((await Promise.all([cancelled,ended])).map(r=>r.reason.kind),['aborted','aborted'])
    await new Promise(r=>setTimeout(r,30500))
    assert.equal(pool.status().waitingForProcess,2)
    pool.endSession('park')
    assert.deepEqual(await Promise.all(survivors),['stop','stop'])
    assert.deepEqual(order,['a','b'])
  } finally {await pool.close()}
})

test('finite admission timeout fails explicitly and frees the queue entry',async t=>{
  configure(t,['fixture-test'],1)
  process.env.PI_MISTRAL_POOL_QUEUE_TIMEOUT_MS='75'
  const pool=createPool()
  try {
    await query(pool,'park',{tools:[{name:'read',parameters:{type:'object'}}],messages:[{role:'user',content:'TRIGGER_TOOL'}]})
    const timed=await query(pool,'waiting')
    assert.equal(timed.reason.failure.code,'MAX_SESSIONS')
    assert.equal(pool.status().waitingForProcess,0)
    pool.endSession('park')
    assert.equal((await query(pool,'fresh')).reason.kind,'stop')
  } finally {await pool.close()}
})

test('parent and child sessions keep isolated connector tool tables through concurrent parked turns and a repeated parent turn', { timeout: 20000 }, async t => {
  // Regression for the legacy mistral-bridge defect: a shared mutable tool table let a
  // parent's second turn lose parent-only tools (Agent/SubagentWorkflow/get_subagent_result)
  // and leak the child-only StructuredOutput. Here every session type carries a distinct,
  // heterogeneous tool set; the fake peer reports exactly what the MCP connector returned
  // for tools/list, and per-session distinct tool results prove call/result routing.
  configure(t, ['fixture-iso-a', 'fixture-iso-b'])
  const pool = createPool()
  const parentTools = ['Agent', 'SubagentWorkflow', 'get_subagent_result'].map(name => ({ name, parameters: { type: 'object' } }))
  const childTools = ['StructuredOutput', 'child_read'].map(name => ({ name, parameters: { type: 'object' } }))
  const toolsOf = text => text.match(/:tools=\[([^\]]*)\]/)?.[1].split(',').filter(Boolean) ?? []
  const assertParentTools = (text, label) => {
    const names = toolsOf(text)
    assert.ok(names.length > 0, label + ': connector tools/list was captured')
    for (const name of ['Agent', 'SubagentWorkflow', 'get_subagent_result']) assert.ok(names.includes(name), label + ': keeps parent tool ' + name + ' (got ' + names + ')')
    assert.ok(!names.includes('StructuredOutput'), label + ': must not leak child-only StructuredOutput')
    assert.ok(!names.includes('child_read'), label + ': must not leak child-only child_read')
  }
  try {
    // 1. Parent turn 1: the connector must see exactly the parent tool table.
    const parentMsgs = [{ role: 'user', content: 'ECHO_TOOLS parent one' }]
    const p1 = await query(pool, 'iso-parent', { messages: parentMsgs, tools: parentTools })
    assert.equal(p1.reason.kind, 'stop', p1.reason.failure?.message)
    assertParentTools(p1.text, 'parent turn 1')
    parentMsgs.push({ role: 'assistant', content: [{ type: 'text', text: p1.text }], source: { kind: 'model', provider: 'mistral-pool' } })

    // 2. Six children concurrently call the child-only StructuredOutput tool and park mid-turn.
    const childStart = Array.from({ length: 6 }, (_, i) => query(pool, 'iso-child-' + i, {
      messages: [{ role: 'user', content: 'TRIGGER_TOOLCALL_StructuredOutput' }],
      tools: childTools,
    }))
    const parked = await Promise.all(childStart)
    const calls = parked.map((r, i) => {
      assert.equal(r.reason.kind, 'tool-calls', 'child ' + i + ': ' + r.reason.failure?.message)
      const call = r.chunks.find(e => e.block?.type === 'tool-call')?.block
      assert.equal(call?.name, 'StructuredOutput', 'child ' + i + ': the child-only tool call must surface in its own session stream')
      return call
    })

    // 3. While all six children are parked, the SAME parent session runs its second turn.
    //    Warm reuse (turn=2 proves the same fake-peer process) must still report parent tools.
    parentMsgs.push({ role: 'user', content: 'ECHO_TOOLS parent two' })
    const p2 = await query(pool, 'iso-parent', { messages: parentMsgs, tools: parentTools })
    assert.equal(p2.reason.kind, 'stop', p2.reason.failure?.message)
    assert.match(p2.text, /:turn=2:/, 'parent turn 2 should reuse the warm ACP session: ' + p2.text)
    assertParentTools(p2.text, 'parent turn 2 (with six child sessions parked)')

    // 4. Resume each child with a distinct result: correct routing returns each result only to its own session.
    await Promise.all(calls.map(async (call, i) => {
      const resumed = await query(pool, 'iso-child-' + i, {
        tools: childTools,
        messages: [
          { role: 'user', content: 'TRIGGER_TOOLCALL_StructuredOutput' },
          { role: 'assistant', content: [call], source: { kind: 'model', provider: 'mistral-pool' } },
          { role: 'tool', toolCallId: call.id, content: [{ type: 'text', text: 'child-result-' + i }] },
        ],
      })
      assert.equal(resumed.reason.kind, 'stop', resumed.reason.failure?.message)
      assert.equal(resumed.text, 'tool:child-result-' + i, 'child ' + i + ' must receive its own tool result')
    }))

    // 5. After all cross-traffic, a child follow-up turn still reports the child tool table.
    const c0msgs = [
      { role: 'user', content: 'TRIGGER_TOOLCALL_StructuredOutput' },
      { role: 'assistant', content: [calls[0]], source: { kind: 'model', provider: 'mistral-pool' } },
      { role: 'tool', toolCallId: calls[0].id, content: [{ type: 'text', text: 'child-result-0' }] },
      { role: 'assistant', content: [{ type: 'text', text: 'tool:child-result-0' }], source: { kind: 'model', provider: 'mistral-pool' } },
      { role: 'user', content: 'ECHO_TOOLS child check' },
    ]
    const c3 = await query(pool, 'iso-child-0', { messages: c0msgs, tools: childTools })
    assert.equal(c3.reason.kind, 'stop', c3.reason.failure?.message)
    const childNames = toolsOf(c3.text)
    assert.ok(childNames.includes('StructuredOutput'), 'child connector keeps StructuredOutput (got ' + childNames + ')')
    assert.ok(!childNames.includes('Agent'), 'child connector must not leak parent-only Agent')
    assert.ok(!childNames.includes('SubagentWorkflow'), 'child connector must not leak parent-only SubagentWorkflow')
  } finally { await pool.close() }
})

test('warm multi-turn sessions report delta token usage and clean Pi prompt metadata', async t => {
  configure(t, ['fixture-u001'])
  const pool = createPool()
  const tools = [{ name: 'read', parameters: { type: 'object' } }]
  try {
    const msgs = [{ role: 'user', content: 'ECHO_PROMPT first turn' }]
    const r1 = await query(pool, 'warm-usage', { messages: msgs, tools })
    assert.equal(r1.reason.kind, 'stop')
    assert.match(r1.text, /:turn=1:/)
    assert.match(r1.text, /:has_ctx=true:/)
    assert.match(r1.text, /:srv=pi:agent=pi-bridge:effort=max:has_pic=false:has_dsh=false/)
    const a1 = pool.status().accounts[0]
    assert.equal(a1.input, 100)
    assert.equal(a1.output, 10)
    assert.equal(a1.cachedInput, 0)

    msgs.push(
      { role: 'assistant', content: [{ type: 'text', text: r1.text }], source: { kind: 'model', provider: 'mistral-pool' } },
      { role: 'user', content: 'ECHO_PROMPT second turn with <picture>img</picture>' },
    )
    const r2 = await query(pool, 'warm-usage', { messages: msgs, tools })
    assert.equal(r2.reason.kind, 'stop')
    assert.match(r2.text, /:turn=2:/, 'second turn should reuse warm session: ' + r2.text)
    const a2 = pool.status().accounts[0]
    // Fake peer reports cumulative session totals (turn 1: 100/10/0, turn 2: 200/20/80).
    // Pool account stats must equal 200/20/80, not 300/30/80.
    assert.equal(a2.input, 200)
    assert.equal(a2.output, 20)
    assert.equal(a2.cachedInput, 80)

    // Force a session rebuild (effort change) so history passes through renderTranscript + sanitizeTranscript.
    msgs.push(
      { role: 'assistant', content: [{ type: 'text', text: r2.text }], source: { kind: 'model', provider: 'mistral-pool' } },
      { role: 'user', content: 'ECHO_PROMPT third turn after rebuild' },
    )
    const r3 = await query(pool, 'warm-usage', { messages: msgs, tools, reasoningEffort: 'high' })
    assert.equal(r3.reason.kind, 'stop')
    assert.match(r3.text, /:turn=1:/)
    assert.match(r3.text, /:effort=high:has_pic=true:has_dsh=false/)
    const a3 = pool.status().accounts[0]
    assert.equal(a3.input, 300)
    assert.equal(a3.output, 30)
    assert.equal(a3.cachedInput, 80)
  } finally { await pool.close() }
})

test('prepareRunnerVibeHome and buildVibeChildEnv enforce max default thinking, zero internal retry, clean Pi profile, and loopback NO_PROXY', () => {
  const dir = mkdtempSync(join(tmpdir(), 'pi-vibe-home-test-'))
  try {
    const { resolvedEffort } = prepareRunnerVibeHome({
      vibeHome: dir,
      upstream: 'https://api.mistral.ai',
      modelId: 'zai-glm-5-3',
      effort: undefined,
      serverName: 'pi',
      sourceVibeHome: join(dir, 'nonexistent'),
    })
    assert.equal(resolvedEffort, 'max')
    const configToml = readFileSync(join(dir, 'config.toml'), 'utf8')
    const promptMd = readFileSync(join(dir, 'prompts', 'pi_bridge.md'), 'utf8')
    const agentToml = readFileSync(join(dir, 'agents', 'pi-bridge.toml'), 'utf8')
    assert.match(configToml, /default_agent = "pi-bridge"/)
    assert.match(configToml, /api_retry_max_elapsed_time = 0\.0/)
    assert.match(configToml, /enable_model_catalog = false/)
    assert.match(configToml, /\[session_logging\]\nenabled = false/)
    assert.match(configToml, /name = "zai-glm-5-3"[\s\S]*?thinking = "max"/)
    assert.doesNotMatch(configToml + promptMd + agentToml, /DeepSeek Harness|\bdsh_bridge\b|\bdsh_await_result\b|\[DSH_RELAY\]/i)

    const env = buildVibeChildEnv({
      vibeHome: dir,
      apiKey: 'sk-test',
      base: { PATH: '/usr/bin', HTTP_PROXY: 'http://127.0.0.1:7890', NO_PROXY: 'example.com' },
      platform: 'linux',
    })
    assert.equal(env.NO_PROXY, 'example.com,127.0.0.1,localhost')
    assert.equal(env.no_proxy, 'example.com,127.0.0.1,localhost')

    prepareRunnerVibeHome({
      vibeHome: dir,
      upstream: 'https://api.mistral.ai',
      modelId: 'zai-glm-5-3',
      effort: undefined,
      serverName: '',
      sourceVibeHome: join(dir, 'nonexistent'),
    })
    const noToolPrompt = readFileSync(join(dir, 'prompts', 'pi_bridge.md'), 'utf8')
    assert.match(noToolPrompt, /No external tools are enabled/)
    assert.doesNotMatch(noToolPrompt, /run_typescript/)

    const srcVibe = join(dir, 'src_vibe')
    mkdirSync(srcVibe, { recursive: true })
    writeFileSync(join(srcVibe, '.env'), 'MISTRAL_API_KEY=from-vibe-cli\n')
    const explicitHome = join(dir, 'explicit_home')
    prepareRunnerVibeHome({ vibeHome: explicitHome, upstream: 'https://api.mistral.ai', modelId: 'zai-glm-5-3', effort: 'max', serverName: 'pi', copyDotEnv: false, sourceVibeHome: srcVibe })
    assert.equal(existsSync(join(explicitHome, '.env')), false)
    const localHome = join(dir, 'local_home')
    prepareRunnerVibeHome({ vibeHome: localHome, upstream: 'https://api.mistral.ai', modelId: 'zai-glm-5-3', effort: 'max', serverName: 'pi', copyDotEnv: true, sourceVibeHome: srcVibe })
    assert.equal(existsSync(join(localHome, '.env')), true)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('mapAcpError classifies real vibe-acp JSON-RPC codes and HTTP 402 Vibe allowance exhaustion', () => {
  assert.equal(mapAcpError(new JsonRpcRemoteError('session/prompt', { code: -31001, message: 'Rate limit exceeded' })).code, 'RATE_LIMIT')
  assert.equal(mapAcpError(new JsonRpcRemoteError('session/prompt', { code: -31002, message: 'Invalid API key' })).code, 'AUTH')
  assert.equal(mapAcpError(new JsonRpcRemoteError('session/prompt', { code: -31002, message: 'Model zai-glm-5-3 is not permitted for this plan' })).code, 'MODEL_DENIED')
  assert.equal(mapAcpError(new JsonRpcRemoteError('session/prompt', { code: -31003, message: 'Context limit exceeded' })).code, 'CONTEXT_WINDOW_EXCEEDED')
  assert.equal(mapAcpError(new JsonRpcRemoteError('session/prompt', { code: -32603, message: 'Monthly Vibe allowance exhausted (HTTP 402)' })).code, 'QUOTA')
})

test('queued sessions re-check account eligibility after waking from residentSlots', { timeout: 10000 }, async t => {
  configure(t, [], 1)
  const dir = mkdtempSync(join(tmpdir(), 'pi-pool-reselect-'))
  const poolFile = join(dir, 'pool.json')
  writeFileSync(poolFile, JSON.stringify({
    keys: [
      { id: 'k1', key: 'fixture-k101', kind: 'vibe', status: 'active', priority: 10 },
      { id: 'k2', key: 'fixture-k202', kind: 'vibe', status: 'active', priority: 1 },
    ],
  }))
  process.env.PI_MISTRAL_POOL_FILE = poolFile
  delete process.env.PI_MISTRAL_POOL_KEY_ENVS
  const pool = createPool()
  const tools = [{ name: 'read', parameters: { type: 'object' } }]
  try {
    const first = await query(pool, 'holder', { messages: [{ role: 'user', content: 'TRIGGER_TOOL' }], tools })
    assert.equal(first.reason.kind, 'tool-calls')
    const call = first.chunks.find(e => e.block?.type === 'tool-call').block

    const waiter = query(pool, 'waiter', { messages: [{ role: 'user', content: 'hello after queue' }] })
    while (pool.status().waitingForProcess !== 1) await new Promise(r => setTimeout(r, 10))

    // Holder resumes and triggers HTTP 402 on k1, marking k1 exhausted and freeing the 1 resident slot.
    const failedHolder = await query(pool, 'holder', {
      tools,
      messages: [
        { role: 'user', content: 'TRIGGER_TOOL' },
        { role: 'assistant', content: [call], source: { kind: 'model', provider: 'mistral-pool' } },
        { role: 'tool', toolCallId: call.id, content: [{ type: 'text', text: 'TRIGGER_POST_TOOL_402' }] },
      ],
    })
    assert.equal(failedHolder.reason.kind, 'error')
    assert.equal(pool.status().accounts[0].status, 'exhausted')

    const waiterRes = await waiter
    assert.equal(waiterRes.reason.kind, 'stop')
    assert.match(waiterRes.text, /:key=k202:/, 'waiter should switch to k2 immediately after waking: ' + waiterRes.text)
  } finally {
    await pool.close()
    rmSync(dir, { recursive: true, force: true })
  }
})

test('reloadAccounts hot-adds keys while preserving live stats, and orphan host registry reaper spares live hosts', async t => {
  configure(t, [])
  const dir = mkdtempSync(join(tmpdir(), 'pi-pool-reload-'))
  const poolFile = join(dir, 'pool.json')
  writeFileSync(poolFile, JSON.stringify({
    keys: [{ id: 'k1', key: 'fixture-r101', kind: 'vibe', status: 'active' }],
  }))
  process.env.PI_MISTRAL_POOL_FILE = poolFile
  delete process.env.PI_MISTRAL_POOL_KEY_ENVS
  const pool = createPool()
  try {
    assert.equal((await query(pool, 's1')).reason.kind, 'stop')
    const beforeInput = pool.status().accounts[0].input
    assert.ok(beforeInput > 0)

    writeFileSync(poolFile, JSON.stringify({
      keys: [
        { id: 'k1', key: 'fixture-r101', kind: 'vibe', status: 'active', weight: 2 },
        { id: 'k2', key: 'fixture-r202', kind: 'vibe', status: 'active', weight: 1 },
      ],
    }))
    pool.reloadAccounts()
    const st = pool.status()
    assert.equal(st.accounts.length, 2)
    assert.equal(st.accounts[0].input, beforeInput)

    // Verify readFirstLineSessionId fallback and multi-terminal host PID reaper.
    const sessionFile = join(dir, 'custom-session-name.jsonl')
    writeFileSync(sessionFile, '{"type":"session","id":"fallback-session-uuid-1"}\n{"type":"message"}\n')
    assert.equal(readFirstLineSessionId(sessionFile), 'fallback-session-uuid-1')

    const pidDir = join(dir, 'pids')
    mkdirSync(pidDir, { recursive: true })
    writeFileSync(join(pidDir, `host-${process.pid}-live.json`), JSON.stringify({
      hostPid: process.pid,
      pids: [{ pid: 42424, cmd: '/usr/bin/vibe-acp' }],
    }))
    writeFileSync(join(pidDir, 'host-999999-dead.json'), JSON.stringify({
      hostPid: 999999,
      pids: [{ pid: 53535, cmd: '/usr/bin/vibe-acp' }],
    }))
    const killed = []
    const reaped = reapOrphanHostRegistries(pidDir, {
      platform: 'linux',
      listProcesses: () => '42424 1 /usr/bin/vibe-acp\n53535 1 /usr/bin/vibe-acp\n',
      killPid: (pid) => killed.push(pid),
    })
    assert.equal(reaped, 1)
    assert.deepEqual(killed, [53535])
  } finally {
    await pool.close()
    rmSync(dir, { recursive: true, force: true })
  }
})

test('subagent sessions always lock thinking effort to max while main sessions honor requested thinking level', async t => {
  configure(t, ['fixture-submax'])
  const owner = acquirePool()
  try {
    owner.markRootSession('root-main')
    owner.markSubagent('sub-explicit')
    const pool = owner.get()

    // Main session explicitly asks for 'low' -> runs at 'low'.
    const mainRes = await query(pool, 'root-main', {
      messages: [{ role: 'user', content: 'ECHO_PROMPT main low' }],
      reasoningEffort: 'low',
    })
    assert.equal(mainRes.reason.kind, 'stop')
    assert.match(mainRes.text, /:effort=low:/)

    // Explicitly marked subagent inherits 'low' from parent -> forced to 'max'.
    const subExplicitRes = await query(pool, 'sub-explicit', {
      messages: [{ role: 'user', content: 'ECHO_PROMPT sub explicit' }],
      reasoningEffort: 'low',
    })
    assert.equal(subExplicitRes.reason.kind, 'stop')
    assert.match(subExplicitRes.text, /:effort=max:/)

    // Isolated / nested subagent (not in rootSessions while a root session is active) inherits 'off' -> forced to 'max'.
    const subNestedRes = await query(pool, 'sub-isolated-or-nested', {
      messages: [{ role: 'user', content: 'ECHO_PROMPT sub nested' }],
      model: 'deepseek-v4-1-flash-1017',
      reasoningEffort: 'off',
    })
    assert.equal(subNestedRes.reason.kind, 'stop')
    assert.match(subNestedRes.text, /:effort=max:/)
  } finally {
    await owner.release()
  }
})

test('pool loads simplified entries from PI_CODING_AGENT_DIR/mistral-pool.json including localLogin alongside explicit keys', async t => {
  configure(t, [])
  delete process.env.PI_MISTRAL_POOL_KEY_ENVS
  delete process.env.PI_MISTRAL_POOL_FILE
  const agentDir = mkdtempSync(join(tmpdir(), 'pi-agent-pool-'))
  process.env.PI_CODING_AGENT_DIR = agentDir
  writeFileSync(join(agentDir, 'mistral-pool.json'), JSON.stringify({
    keys: [
      { id: 'cli-account', localLogin: true },
      { id: 'vibe-2', key: 'fixture-v202' },
    ],
  }))
  const pool = createPool()
  try {
    const ids = pool.status().accounts.map(a => a.id)
    assert.deepEqual(ids, ['cli-account', 'vibe-2'])
  } finally {
    await pool.close()
    rmSync(agentDir, { recursive: true, force: true })
  }
})

test('bridge prompts omit raw <tool_call> tokens, recover from truncated thought-only turns, and fail persistent empty turns', async t => {
  configure(t, ['fixture-t001'])
  const dir = mkdtempSync(join(tmpdir(), 'pi-vibe-notooltag-'))
  const pool = createPool()
  try {
    prepareRunnerVibeHome({ vibeHome: dir, upstream: 'https://api.mistral.ai', modelId: 'zai-glm-5-3-flash', effort: 'max', serverName: 'pi', sourceVibeHome: join(dir, 'none') })
    const promptMd = readFileSync(join(dir, 'prompts', 'pi_bridge.md'), 'utf8')
    assert.doesNotMatch(promptMd, /<tool_call>|<tool_result>/)

    const recovered = await query(pool, 'cutoff-recover', {
      messages: [{ role: 'user', content: 'TRIGGER_THOUGHT_CUTOFF_ONCE please answer' }],
    })
    assert.equal(recovered.reason.kind, 'stop')
    assert.match(recovered.text, /ok:turn=2:key=t001:/)

    const persistentEmpty = await query(pool, 'cutoff-always', {
      messages: [{ role: 'user', content: 'TRIGGER_THOUGHT_ONLY_ALWAYS' }],
    })
    assert.equal(persistentEmpty.reason.kind, 'error')
    assert.equal(persistentEmpty.reason.failure.code, 'EMPTY_RESPONSE')
  } finally {
    await pool.close()
    rmSync(dir, { recursive: true, force: true })
  }
})

test('non-semantic message metadata mutations preserve warm parked tool continuations', async t => {
  configure(t, ['fixture-meta'], 2)
  const pool = createPool()
  const tools = [{ name: 'read', parameters: { type: 'object' } }]
  try {
    const first = await query(pool, 'meta-conv', {
      tools,
      messages: [{
        role: 'user',
        id: 'msg-1',
        content: [{ type: 'text', text: 'TRIGGER_TOOL', cache_control: { type: 'ephemeral' } }],
      }],
    })
    assert.equal(first.reason.kind, 'tool-calls')
    const call = first.chunks.find(e => e.block?.type === 'tool-call').block

    // Simulate an extension (e.g. pi-cache-optimizer) stripping cache_control on message 0 and changing non-semantic fields on step 2.
    const resumed = await query(pool, 'meta-conv', {
      tools,
      messages: [
        { role: 'user', id: 'msg-1-mutated', timestamp: 999, content: 'TRIGGER_TOOL' },
        { role: 'assistant', content: [{ ...call, providerOptions: { cached: true } }], source: { kind: 'model', provider: 'mistral-pool' } },
        { role: 'tool', toolCallId: call.id, content: [{ type: 'text', text: 'warm-ok', cache_control: { type: 'ephemeral' } }] },
      ],
    })
    assert.equal(resumed.reason.kind, 'stop')
    assert.equal(resumed.text, 'tool:warm-ok')
  } finally {
    await pool.close()
  }
})

test('five-key pool scales default slots by RAM and key count, bounds queued inFlight, and preserves root-cause lastError on NO_ACCOUNT', async t => {
  assert.equal(computeDefaultCapacity(1, 32 * 1024 ** 3), 8)
  assert.equal(computeDefaultCapacity(5, Math.round(7.8 * 1024 ** 3)), 11)
  assert.equal(computeDefaultCapacity(5, 32 * 1024 ** 3), 15)

  configure(t, ['fixture-s1', 'fixture-s2', 'fixture-s3', 'fixture-s4', 'fixture-s5'])
  delete process.env.PI_MISTRAL_POOL_MAX_SESSIONS
  delete process.env.PI_MISTRAL_POOL_MAX_REQUESTS
  const scaledPool = createPool()
  try {
    const expected = computeDefaultCapacity(5)
    assert.equal(scaledPool.status().maxLiveSessions, expected)
    assert.equal(scaledPool.status().maxConcurrentRequests, expected)
  } finally {
    await scaledPool.close()
  }

  // Verify NO_ACCOUNT from a queued waiter never overwrites the real QUOTA / AUTH lastError, and queued waiters do not inflate inFlight.
  configure(t, ['fixture-only'], 1)
  const singlePool = createPool()
  const tools = [{ name: 'read', parameters: { type: 'object' } }]
  try {
    const first = await query(singlePool, 'sole-holder', { messages: [{ role: 'user', content: 'TRIGGER_TOOL' }], tools })
    const call = first.chunks.find(e => e.block?.type === 'tool-call').block
    const waiter = query(singlePool, 'sole-waiter', { messages: [{ role: 'user', content: 'after 402' }] })
    while (singlePool.status().waitingForProcess !== 1) await new Promise(r => setTimeout(r, 10))
    // While sole-holder is parked between steps and sole-waiter is queued, inFlight must remain 0 (not 1 from queued waiter).
    assert.equal(singlePool.status().accounts[0].inFlight, 0)

    const holderEnd = await query(singlePool, 'sole-holder', {
      tools,
      messages: [
        { role: 'user', content: 'TRIGGER_TOOL' },
        { role: 'assistant', content: [call], source: { kind: 'model', provider: 'mistral-pool' } },
        { role: 'tool', toolCallId: call.id, content: [{ type: 'text', text: 'TRIGGER_POST_TOOL_402' }] },
      ],
    })
    assert.equal(holderEnd.reason.kind, 'error')
    const waiterEnd = await waiter
    assert.equal(waiterEnd.reason.failure.code, 'NO_ACCOUNT')
    const acc = singlePool.status().accounts[0]
    assert.equal(acc.status, 'exhausted')
    assert.equal(acc.lastError.code, 'QUOTA')
  } finally {
    await singlePool.close()
  }
})

test('formatToolCatalog teaches return-await + Promise.all and parallel MCP calls coalesce into one tool-calls turn', async t => {
  configure(t, ['fixture-par'])
  const pool = createPool()
  const tools = [
    { name: 'read', description: 'Read file', parameters: { type: 'object', properties: { path: { type: 'string' } }, required: ['path'] } },
    { name: 'grep', description: 'Search pattern', parameters: { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] } },
  ]
  try {
    const first = await query(pool, 'par-batch', {
      tools,
      messages: [{ role: 'user', content: 'TRIGGER_PARALLEL' }],
    })
    assert.equal(first.reason.kind, 'tool-calls')
    const calls = first.chunks.filter(e => e.block?.type === 'tool-call').map(e => e.block)
    assert.equal(calls.length, 2)
    assert.deepEqual(calls.map(c => c.name).sort(), ['grep', 'read'])

    const resumed = await query(pool, 'par-batch', {
      tools,
      messages: [
        { role: 'user', content: 'TRIGGER_PARALLEL' },
        { role: 'assistant', content: calls, source: { kind: 'model', provider: 'mistral-pool' } },
        { role: 'tool', toolCallId: calls[0].id, content: [{ type: 'text', text: 'R_' + calls[0].name }] },
        { role: 'tool', toolCallId: calls[1].id, content: [{ type: 'text', text: 'R_' + calls[1].name }] },
      ],
    })
    assert.equal(resumed.reason.kind, 'stop')
    assert.equal(resumed.text, 'parallel:R_read+R_grep')
  } finally {
    await pool.close()
  }
})

test('missing vibe-acp binary throws CONFIG without poisoning pool accounts', async t => {
  assert.equal(
    (() => { try { resolveVibeBinary('', { exists: () => false, env: { PATH: '' } }) } catch (e) { return e.code } })(),
    'CONFIG',
  )
  configure(t, ['fixture-good-1', 'fixture-good-2', 'fixture-good-3'])
  process.env.PI_MISTRAL_POOL_ACP = '/nonexistent/path/to/vibe-acp'
  const pool = createPool()
  try {
    const res = await query(pool, 'missing-bin')
    assert.equal(res.reason.kind, 'error')
    assert.equal(res.reason.failure.code, 'CONFIG')
    for (const acc of pool.status().accounts) {
      assert.equal(acc.status, 'active', `account ${acc.id} must remain active when binary is missing`)
    }
  } finally {
    await pool.close()
  }
})

test('secret redaction scrubs lastError, stream finish failure, streamModel errorMessage, and child stderr tails', async t => {
  const rpcSecret = 'sk-vibe-super-secret-leaksecret-9999'
  const stderrSecret = 'sk-vibe-stderr-crashleak-8888'
  configure(t, [rpcSecret, stderrSecret])
  const pool = createPool()
  const model = { provider: 'mistral-pool', api: 'pi-mistral-pool-acp', id: 'zai-glm-5-3' }
  try {
    const msg = await streamModel(
      sdk,
      () => pool,
      model,
      sdk.normalizeContext({ systemPrompt: 'test', tools: [], messages: [{ role: 'user', content: 'hi', timestamp: Date.now() }] }),
      { sessionId: 'redact-e2e' },
    ).result()
    assert.equal(msg.stopReason, 'error')
    assert.ok(!msg.errorMessage.includes(rpcSecret), 'streamModel errorMessage must not leak RPC key')
    assert.ok(!msg.errorMessage.includes(stderrSecret), 'streamModel errorMessage must not leak stderr key')
    assert.match(msg.errorMessage, /\[redacted\]/)
    for (const acc of pool.status().accounts) {
      if (acc.lastError) {
        assert.ok(!acc.lastError.message.includes(rpcSecret))
        assert.ok(!acc.lastError.message.includes(stderrSecret))
        assert.match(acc.lastError.message, /\[redacted\]/)
      }
    }
  } finally {
    await pool.close()
  }
})

test('mid-stream 402 after partial output does not failover or replay onto a second account', async t => {
  configure(t, ['fixture-mid1', 'fixture-mid2'])
  const pool = createPool()
  try {
    const res = await query(pool, 'no-post-output-retry', {
      messages: [{ role: 'user', content: 'TRIGGER_MIDSTREAM_402' }],
    })
    assert.equal(res.reason.kind, 'error')
    assert.equal(res.reason.failure.code, 'QUOTA')
    const [a1, a2] = pool.status().accounts
    assert.equal(a1.status, 'exhausted')
    assert.equal(a2.input, 0, 'second account must never receive a replayed turn after partial output')
    assert.equal(a2.status, 'active')
  } finally {
    await pool.close()
  }
})

test('0-chunk EMPTY_RESPONSE cools down pinned key to failover, retry_after clamps safely, generic -32000/403 do not kill keys, and reloadAccounts recovers/rotates', async t => {
  // 1. Tightened mapAcpError checks
  assert.equal(mapAcpError(new JsonRpcRemoteError('session/prompt', { code: -32000, message: 'Internal server glitch' })).code, 'PROVIDER_ERROR')
  assert.equal(mapAcpError(new JsonRpcRemoteError('session/prompt', { code: -32603, message: 'HTTP 403 Forbidden by proxy' })).code, 'PROVIDER_ERROR')
  assert.equal(mapAcpError(new JsonRpcRemoteError('session/prompt', { code: -31001, message: 'HTTP 429: retry-after: 999999999' })).failure.providerRetryAfterMs, MAX_RETRY_AFTER_MS)

  // 2. Huge retry-after never throws RangeError in status(), and 0-chunk EMPTY_RESPONSE fails over past affinity pin
  configure(t, ['fixture-zeroempty', 'fixture-huge429', 'fixture-healthy'])
  const pool = createPool()
  try {
    const res = await query(pool, 'pin-failover')
    assert.equal(res.reason.kind, 'stop')
    assert.match(res.text, /key=lthy/)
    const st = pool.status() // must not throw RangeError on huge429 cooldownUntil
    assert.ok(st.accounts[0].cooldownUntil !== null)
    assert.ok(st.accounts[1].cooldownUntil !== null)
  } finally {
    await pool.close()
  }

  // 3. reloadAccounts re-arms exhausted keys, removes deleted keys, and resets stats on key rotation
  const dir = mkdtempSync(join(tmpdir(), 'pi-pool-rearm-'))
  const poolFile = join(dir, 'pool.json')
  writeFileSync(poolFile, JSON.stringify({
    keys: [
      { id: 'k1', key: 'fixture-dead-1' },
      { id: 'k2', key: 'fixture-ok-2' },
    ],
  }))
  process.env.PI_MISTRAL_POOL_FILE = poolFile
  delete process.env.PI_MISTRAL_POOL_KEY_ENVS
  const reloadPool = createPool()
  try {
    assert.equal((await query(reloadPool, 'r1')).reason.kind, 'stop')
    assert.equal(reloadPool.status().accounts[0].status, 'exhausted')
    assert.ok(reloadPool.status().accounts[1].input > 0)

    // Reload with same k1 re-arms exhausted -> active
    reloadPool.reloadAccounts()
    assert.equal(reloadPool.status().accounts[0].status, 'active')

    // Remove k1 and rotate k2's secret -> length 1 and input resets to 0
    writeFileSync(poolFile, JSON.stringify({ keys: [{ id: 'k2', key: 'fixture-ok-2-rotated' }] }))
    reloadPool.reloadAccounts()
    const afterRotate = reloadPool.status().accounts
    assert.equal(afterRotate.length, 1)
    assert.equal(afterRotate[0].id, 'k2')
    assert.equal(afterRotate[0].input, 0)
  } finally {
    await reloadPool.close()
    rmSync(dir, { recursive: true, force: true })
  }
})

test('JsonRpcPeer tolerates stray stdout lines + EOF without newline, McpBridge rejects // safely, dispose wakes hung turns, and idle dshHome leaks are reaped', async t => {
  // 1. JsonRpcPeer EOF without trailing newline
  const input = new PassThrough()
  const output = new PassThrough()
  const invalidLines = []
  const peer = new JsonRpcPeer(input, output, { onInvalidLine: l => invalidLines.push(l) })
  const pending = peer.request('test/echo', {})
  input.write('not-json-banner\n')
  input.end('{"jsonrpc":"2.0","id":1,"result":{"ok":true}}')
  assert.deepEqual(await pending, { ok: true })
  assert.deepEqual(invalidLines, ['not-json-banner'])

  // 2. McpBridge rejects `GET // HTTP/1.1` with 400 instead of unhandled TypeError crash
  const bridge = new McpBridge({ listTools: () => [], callTool: async () => ({ content: [] }) })
  await bridge.start()
  try {
    const rawResp = await new Promise((resolve, reject) => {
      const sock = connectSocket(bridge.port, '127.0.0.1', () => {
        sock.write('GET // HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n')
      })
      let data = ''
      sock.setEncoding('utf8')
      sock.on('data', chunk => { data += chunk })
      sock.on('end', () => resolve(data))
      sock.on('error', reject)
    })
    assert.match(rawResp, /^HTTP\/1\.1 400\b/)
  } finally {
    await bridge.close()
  }

  // 3. Stray stdout keeps warm resident session alive, and pool.close() immediately wakes a wedged turn
  configure(t, ['fixture-robust'])
  const pool = createPool()
  try {
    const r1 = await query(pool, 'stray-warm', { messages: [{ role: 'user', content: 'TRIGGER_STRAY_STDOUT one' }] })
    assert.equal(r1.reason.kind, 'stop')
    const r2 = await query(pool, 'stray-warm', {
      messages: [
        { role: 'user', content: 'TRIGGER_STRAY_STDOUT one' },
        { role: 'assistant', content: [{ type: 'text', text: r1.text }], source: { kind: 'model', provider: 'mistral-pool' } },
        { role: 'user', content: 'TRIGGER_STRAY_STDOUT two' },
      ],
    })
    assert.match(r2.text, /:turn=2:/)

    const hung = query(pool, 'wedged-session', { messages: [{ role: 'user', content: 'TRIGGER_NEVER_FINISH' }] })
    while (pool.status().liveSessions < 1) await new Promise(r => setTimeout(r, 10))
    await new Promise(r => setTimeout(r, 40))
    const t0 = Date.now()
    await pool.close()
    const hungRes = await hung
    assert.ok(Date.now() - t0 < 2_000, 'dispose() must wake wedged #pump promptly')
    assert.equal(hungRes.reason.kind, 'aborted')
  } finally {
    await pool.close()
  }

  // 4. Idle crash dshHome with read-only files is recorded at startup and reaped when host dies
  const pidDir = mkdtempSync(join(tmpdir(), 'pi-idle-reap-'))
  const leakedHome = mkdtempSync(join(tmpdir(), 'pi-mistral-pool-leaked-'))
  const lockedFile = join(leakedHome, 'locked.txt')
  writeFileSync(lockedFile, 'readonly')
  chmodSync(lockedFile, 0o400)
  chmodSync(leakedHome, 0o500)
  writeFileSync(join(pidDir, 'host-999998-idle.json'), JSON.stringify({
    hostPid: 999998,
    dshHome: leakedHome,
    pids: [],
  }))
  try {
    reapOrphanHostRegistries(pidDir, { platform: 'linux', listProcesses: () => '' })
    assert.equal(existsSync(leakedHome), false, 'reaper must remove leaked idle dshHome even with 0500 permissions')
  } finally {
    rmSync(pidDir, { recursive: true, force: true })
  }
})

test('upstream disconnect and transient model-unavailable map to TRANSPORT failover without blocking models', async t => {
  configure(t, ['fixture-disconnect', 'fixture-tempunavail', 'fixture-goodok'])
  const pool = createPool()
  try {
    const res = await query(pool, 'net-failover')
    assert.equal(res.reason.kind, 'stop')
    assert.match(res.text, /key=odok/)
    const [a1, a2, a3] = pool.status().accounts
    assert.equal(a1.lastError.code, 'TRANSPORT')
    assert.equal(a2.lastError.code, 'TRANSPORT')
    assert.deepEqual(a2.blockedModels, [], 'transient unavailable must not block model on key')
    assert.ok(a3.input > 0)
  } finally {
    await pool.close()
  }
})

test('Esc in-flight abort through streamModel retires the runner and frees residentSlots immediately', async t => {
  configure(t, ['fixture-esc'], 1)
  const pool = createPool()
  const model = { provider: 'mistral-pool', api: 'pi-mistral-pool-acp', id: 'zai-glm-5-3' }
  const controller = new AbortController()
  try {
    const inflight = streamModel(
      sdk,
      () => pool,
      model,
      sdk.normalizeContext({ systemPrompt: 'test', tools: [], messages: [{ role: 'user', content: 'TRIGGER_NEVER_FINISH', timestamp: Date.now() }] }),
      { sessionId: 'esc-session', signal: controller.signal },
    ).result()

    while (pool.status().liveSessions < 1) await new Promise(r => setTimeout(r, 10))
    controller.abort()
    const abortedMsg = await inflight
    assert.equal(abortedMsg.stopReason, 'aborted')

    for (let i = 0; i < 100 && pool.status().liveSessions > 0; i++) {
      await new Promise(r => setTimeout(r, 10))
    }
    assert.equal(pool.status().liveSessions, 0, 'aborted turn must retire its vibe-acp runner')
    assert.equal(pool.status().activeTurns, 0, 'aborted turn must be marked finished/reclaimable')

    // Prove the single residentSlot is immediately usable by a new session without hanging.
    const followUp = await query(pool, 'after-esc')
    assert.equal(followUp.reason.kind, 'stop')
  } finally {
    await pool.close()
  }
})

test('oversized >7MiB images degrade to text placeholders, malformed config JSON hides key material, and EMPTY_RESPONSE records usage', async t => {
  // 1. Malformed JSON config must never leak embedded secret characters
  configure(t, [])
  delete process.env.PI_MISTRAL_POOL_KEY_ENVS
  const badDir = mkdtempSync(join(tmpdir(), 'pi-bad-json-'))
  const badFile = join(badDir, 'bad-pool.json')
  const embeddedSecret = 'sk-vibe-json-parse-leak-7777'
  writeFileSync(badFile, `{"keys":[{"key":"${embeddedSecret}",,}]}`)
  process.env.PI_MISTRAL_POOL_FILE = badFile
  try {
    assert.throws(
      () => createPool(),
      err => err.message.includes('Invalid JSON in Mistral pool config') && !err.message.includes(embeddedSecret),
    )
  } finally {
    delete process.env.PI_MISTRAL_POOL_FILE
    rmSync(badDir, { recursive: true, force: true })
  }

  // 2. Oversized image degrades to text placeholder instead of aborting turn, and EMPTY_RESPONSE records token usage
  configure(t, ['fixture-img'])
  const pool = createPool()
  try {
    const hugeBase64 = 'A'.repeat(10 * 1024 * 1024) // ~7.5 MiB decoded > 7 MiB limit
    const imgRes = await query(pool, 'huge-img', {
      model: 'zai-glm-5-3-flash',
      messages: [{
        role: 'user',
        content: [
          { type: 'image', mimeType: 'image/png', data: hugeBase64 },
          { type: 'text', text: 'check image fallback' },
        ],
      }],
    })
    assert.equal(imgRes.reason.kind, 'stop')

    const beforeInput = pool.status().accounts[0].input
    const emptyRes = await query(pool, 'empty-usage', {
      messages: [{ role: 'user', content: 'TRIGGER_THOUGHT_ONLY_ALWAYS' }],
    })
    assert.equal(emptyRes.reason.failure.code, 'EMPTY_RESPONSE')
    assert.ok(pool.status().accounts[0].input > beforeInput, 'EMPTY_RESPONSE exit must still record consumed tokens')
  } finally {
    await pool.close()
  }
})

test('MAX_KEY_ATTEMPTS=6 ceiling stops at 6 failing accounts, default 429 cooldown is 30s, cooldown clock expiry re-arms keys, and permission gate rejects bash even with pending calls', async t => {
  // Default 30s cooldown when retry-after header is absent
  assert.equal(mapAcpError(new JsonRpcRemoteError('session/prompt', { code: -31001, message: 'HTTP 429: Too Many Requests' })).failure.providerRetryAfterMs, 30_000)

  // 6 dead + 1 healthy: hits MAX_KEY_ATTEMPTS=6 ceiling and never touches 7th account
  configure(t, ['dead-1', 'dead-2', 'dead-3', 'dead-4', 'dead-5', 'dead-6', 'healthy-7'])
  const cappedPool = createPool()
  try {
    const res = await query(cappedPool, 'six-cap')
    assert.equal(res.reason.kind, 'error')
    assert.equal(res.reason.failure.code, 'QUOTA')
    assert.equal(cappedPool.status().accounts[6].input, 0, '7th account must not be reached past MAX_KEY_ATTEMPTS=6')
  } finally {
    await cappedPool.close()
  }

  // Cooldown clock expiry re-arms a rate-limited key (retry-after: 1s) + TRIGGER_PERMISSION rejects bash & allows run_typescript
  configure(t, ['fixture-limited', 'fixture-perm'])
  const expiryPool = createPool()
  try {
    const first = await query(expiryPool, 'rate-exp')
    assert.equal(first.reason.kind, 'stop')
    const cooldownMs = Date.parse(expiryPool.status().accounts[0].cooldownUntil) - Date.now()
    assert.ok(cooldownMs > 0 && cooldownMs <= 2_000, `expected ~1s retry-after cooldown, got ${cooldownMs}ms`)
    await new Promise(r => setTimeout(r, 1_150))
    assert.equal(expiryPool.status().accounts[0].cooldownUntil, null, 'cooldown should expire automatically by clock')

    const permRes = await query(expiryPool, 'perm-check', {
      messages: [{ role: 'user', content: 'TRIGGER_PERMISSION' }],
    })
    assert.equal(permRes.reason.kind, 'stop')
    assert.equal(permRes.text, 'perm:reject_once/allow_once')
  } finally {
    await expiryPool.close()
  }
})

test('wireExtensionLifecycle drives production session_start, deferred subagents:started -> usage -> completed, and session_shutdown with zero hook misses', async t => {
  configure(t, ['fixture-hook'])
  const handlers = new Map()
  const eventBus = new Map()
  const registrySym = Symbol('test-subagents-manager')
  const liveRecords = new Map()
  globalThis[registrySym] = { getRecord: id => liveRecords.get(id) }

  const stubPi = {
    on(event, fn) { handlers.set(event, fn) },
    events: {
      on(event, fn) {
        eventBus.set(event, fn)
        return () => eventBus.delete(event)
      },
    },
  }
  const warnings = []
  const { ensureOwner, syncPendingSubagents } = wireExtensionLifecycle(stubPi, {
    acquirePool,
    registerSessionResourceCleanup: sdk.registerSessionResourceCleanup,
    readFirstLineSessionId,
    registryKey: registrySym,
    warn: msg => warnings.push(msg),
  })

  try {
    // 1. Root session starts
    handlers.get('session_start')({}, {
      hasUI: true,
      sessionManager: { getSessionId: () => 'root-prod-1', getHeader: () => ({ id: 'root-prod-1' }) },
    })
    const owner = ensureOwner()
    assert.equal(owner.isRootSession('root-prod-1'), true)

    // 2. Subagent emits `subagents:started` BEFORE `record.session` exists (real @tintinweb/pi-subagents order)
    eventBus.get('subagents:started')({ id: 'agent-deferred-1' })
    assert.equal(owner.get().status().subagentHookMisses, 0)

    // 3. `onSessionCreated` populates record.session, then subagent calls streamSimple -> syncPendingSubagents binds it
    liveRecords.set('agent-deferred-1', { session: { sessionManager: { getSessionId: () => 'sub-prod-1' } } })
    syncPendingSubagents(owner)

    // Prove sub-prod-1 is locked to effort=max even if requested 'low', while root-prod-1 honors 'low'
    const rootTurn = await query(owner.get(), 'root-prod-1', {
      messages: [{ role: 'user', content: 'ECHO_PROMPT root check' }],
      reasoningEffort: 'low',
    })
    assert.match(rootTurn.text, /:effort=low:/)

    const subTurn = await query(owner.get(), 'sub-prod-1', {
      messages: [{ role: 'user', content: 'ECHO_PROMPT sub check' }],
      reasoningEffort: 'low',
    })
    assert.match(subTurn.text, /:effort=max:/)
    assert.equal(owner.get().status().conversations, 2)

    // 4. `subagents:completed` retires sub-prod-1 immediately
    eventBus.get('subagents:completed')({ id: 'agent-deferred-1', toolUses: 1 })
    assert.equal(owner.get().status().conversations, 1)
    assert.equal(owner.get().status().subagentHookMisses, 0)
    assert.deepEqual(warnings, [])
  } finally {
    delete globalThis[registrySym]
    await handlers.get('session_shutdown')({}, {
      sessionManager: { getSessionId: () => 'root-prod-1' },
    })
  }
})
