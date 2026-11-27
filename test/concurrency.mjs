import { tmpdir } from 'node:os'
import { randomUUID } from 'node:crypto'
import test from 'node:test'
import assert from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { acquirePool } from '../lib/pool.js'
import { streamModel } from '../lib/stream.js'
import {
  buildVibeChildEnv,
  mapAcpError,
  prepareRunnerVibeHome,
  readFirstLineSessionId,
  reapOrphanHostRegistries,
} from '../lib/acp-runtime.js'
import { JsonRpcRemoteError } from '../lib/jsonrpc.js'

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
    await new Promise(r=>setTimeout(r,80))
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
