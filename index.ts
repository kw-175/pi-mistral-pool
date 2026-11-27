import type { ExtensionAPI } from '@earendil-works/pi-coding-agent'
import { createAssistantMessageEventStream, getCurrentSystemPrompt, getCurrentTools, registerSessionResourceCleanup } from '@earendil-works/pi-ai'
import { readFirstLineSessionId, resolveModelSpec } from './lib/acp-runtime.js'
import { acquirePool } from './lib/pool.js'
import { streamModel } from './lib/stream.js'

const SUBAGENTS_MANAGER_KEY = Symbol.for('pi-subagents:manager')

interface SubagentEventPayload {
  id?: string
  sessionFile?: string
  parentAgentId?: string
  workflowId?: string
}

function resolveSubagentSessionId(payload: SubagentEventPayload, cache: Map<string, string>): string | undefined {
  const agentId = typeof payload?.id === 'string' && payload.id.length > 0 ? payload.id : undefined
  if (agentId) {
    const cached = cache.get(agentId)
    if (cached) return cached
    const registry = (globalThis as Record<symbol, { getRecord?: (id: string) => { session?: { sessionManager?: { getSessionId?: () => string } } } | undefined }>)[SUBAGENTS_MANAGER_KEY]
    const liveId = registry?.getRecord?.(agentId)?.session?.sessionManager?.getSessionId?.()
    if (typeof liveId === 'string' && liveId.length > 0) return liveId
  }
  const file = payload?.sessionFile
  if (typeof file === 'string' && file.length > 0) {
    const fromName = /_([a-f0-9-]{36})\.jsonl$/i.exec(file)?.[1]
    if (fromName) return fromName
    const fromHeader = readFirstLineSessionId(file)
    if (fromHeader) return fromHeader
  }
  return undefined
}

export default function (pi: ExtensionAPI) {
  let activeOwner: ReturnType<typeof acquirePool> | undefined
  const ensureOwner = () => (activeOwner ??= acquirePool(registerSessionResourceCleanup))
  const agentSessions = new Map<string, string>()
  let warnedSubagentHook = false

  const sdk = { createAssistantMessageEventStream, getCurrentSystemPrompt, getCurrentTools }
  const models = ['zai-glm-5-3', 'zai-glm-5-3-flash', 'deepseek-v4-1-flash-1017'].map(id => {
    const spec = resolveModelSpec(id)
    return { id, name: spec.displayName, reasoning: true, contextWindow: spec.maxContextLength,
      input: spec.supportsImages ? ['text', 'image'] as ('text' | 'image')[] : ['text'] as 'text'[],
      maxTokens: id.startsWith('deepseek') ? 128000 : 131072,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      thinkingLevelMap: { off: spec.thinkingLevels.includes('off') ? 'off' : null, minimal: null,
        low: 'low', medium: null, high: 'high', xhigh: 'max', max: 'max' } }
  })
  pi.registerProvider('mistral-pool', { name: 'Mistral Pool', api: 'pi-mistral-pool-acp',
    apiKey: 'local-acp', baseUrl: 'vibe-acp', models,
    streamSimple: (model, context, options) => streamModel(sdk, () => ensureOwner().get(), model, context, options) })
  pi.registerCommand('mistral-pool-status', {
    description: 'Show ACP slots, account activity, token counts, and the last error',
    handler: async (_args, ctx) => ctx.ui.notify(JSON.stringify(ensureOwner().get().status(), null, 2), 'info'),
  })

  let events: Array<() => void> = []
  pi.on('session_start', (_event, ctx) => {
    const owner = ensureOwner()
    const sessionId = ctx.sessionManager.getSessionId()
    const isChild = Boolean(ctx.sessionManager.getHeader()?.parentSession)
    if (isChild) {
      owner.markSubagent(sessionId)
    } else if (ctx.hasUI || !owner.hasRootSession()) {
      owner.markRootSession(sessionId)
      owner.reloadAccounts()
    } else {
      owner.markSubagent(sessionId)
    }
    if (events.length === 0) {
      events = (['started', 'completed', 'failed'] as const).map(event =>
        pi.events.on('subagents:' + event, (data: unknown) => {
          const payload = (data ?? {}) as SubagentEventPayload
          const subSessionId = resolveSubagentSessionId(payload, agentSessions)
          const agentId = typeof payload.id === 'string' ? payload.id : undefined
          if (subSessionId) {
            if (event === 'started') {
              if (agentId) agentSessions.set(agentId, subSessionId)
              owner.markSubagent(subSessionId)
            } else {
              if (agentId) agentSessions.delete(agentId)
              owner.endSession(subSessionId)
            }
          } else if (!payload.parentAgentId) {
            // Nested in-memory children have no sessionFile and are filtered from the top-level registry;
            // only warn when a top-level or workflow event lacks a resolvable session ID.
            owner.noteSubagentHookMiss()
            if (!warnedSubagentHook) {
              warnedSubagentHook = true
              console.warn('[mistral-pool] Could not resolve subagent sessionId from subagents:' + event + ' payload')
            }
          }
        }))
    }
  })
  pi.on('session_switch', (_event, ctx) => {
    if (ctx.hasUI) {
      ensureOwner().markRootSession(ctx.sessionManager.getSessionId())
    }
  })
  pi.on('agent_settled', (_event, ctx) => {
    activeOwner?.settleMemorySession(ctx.sessionManager.getSessionId())
  })
  pi.on('session_shutdown', async (_event, ctx) => {
    for (const unsubscribe of events) unsubscribe()
    events = []
    agentSessions.clear()
    const owner = activeOwner
    activeOwner = undefined
    if (owner) {
      owner.endSession(ctx.sessionManager.getSessionId())
      await owner.release()
    }
  })
}
