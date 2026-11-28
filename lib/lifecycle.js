const SUBAGENTS_MANAGER_KEY = Symbol.for('pi-subagents:manager')

export function resolveSubagentSessionId(payload, cache, readFirstLineSessionId, registryKey = SUBAGENTS_MANAGER_KEY) {
  const agentId = typeof payload?.id === 'string' && payload.id.length > 0 ? payload.id : undefined
  if (agentId) {
    const cached = cache.get(agentId)
    if (cached) return cached
    const registry = globalThis[registryKey]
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

export function wireExtensionLifecycle(pi, { acquirePool, registerSessionResourceCleanup, readFirstLineSessionId, registryKey = SUBAGENTS_MANAGER_KEY, warn = console.warn }) {
  let activeOwner
  const ensureOwner = () => (activeOwner ??= acquirePool(registerSessionResourceCleanup))
  const agentSessions = new Map()
  const pendingAgents = new Set()
  let warnedSubagentHook = false
  let events = []

  const syncPendingSubagents = (owner = ensureOwner()) => {
    for (const agentId of [...pendingAgents]) {
      const resolved = resolveSubagentSessionId({ id: agentId }, agentSessions, readFirstLineSessionId, registryKey)
      if (resolved) {
        pendingAgents.delete(agentId)
        agentSessions.set(agentId, resolved)
        owner.markSubagent(resolved)
      }
    }
    return owner
  }

  pi.on('session_start', (_event, ctx) => {
    const owner = ensureOwner()
    const sessionId = ctx.sessionManager.getSessionId()
    const isChild = Boolean(ctx.sessionManager.getHeader()?.parentSession)
    if (isChild) {
      owner.markSubagent(sessionId)
    } else if (ctx.hasUI || !owner.hasRootSession() || owner.isRootSession?.(sessionId)) {
      owner.markRootSession(sessionId)
      try {
        owner.reloadAccounts()
      } catch (err) {
        warn?.('[mistral-pool] ' + String(err?.message ?? err))
      }
    } else {
      owner.markSubagent(sessionId)
    }
    if (events.length === 0) {
      events = ['started', 'usage', 'completed', 'failed'].map(event =>
        pi.events.on('subagents:' + event, (data) => {
          syncPendingSubagents(owner)
          const payload = data ?? {}
          const agentId = typeof payload.id === 'string' && payload.id.length > 0 ? payload.id : undefined
          const subSessionId = resolveSubagentSessionId(payload, agentSessions, readFirstLineSessionId, registryKey)
          if (subSessionId) {
            if (agentId) pendingAgents.delete(agentId)
            if (event === 'started' || event === 'usage') {
              if (agentId) agentSessions.set(agentId, subSessionId)
              owner.markSubagent(subSessionId)
            } else {
              if (agentId) agentSessions.delete(agentId)
              owner.endSession(subSessionId)
            }
            return
          }
          if (event === 'started' && agentId) {
            pendingAgents.add(agentId)
            return
          }
          if (event === 'usage') {
            if (!payload.parentAgentId) owner.noteSubagentHookMiss()
            return
          }
          if (agentId) pendingAgents.delete(agentId)
          const hadActivity = !agentId || Boolean(payload.toolUses || payload.tokens || payload.usage)
          if (!payload.parentAgentId && hadActivity) {
            owner.noteSubagentHookMiss()
            if (!warnedSubagentHook) {
              warnedSubagentHook = true
              warn?.('[mistral-pool] Could not resolve subagent sessionId from subagents:' + event + ' payload')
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
    pendingAgents.clear()
    const owner = activeOwner
    activeOwner = undefined
    if (owner) {
      owner.endSession(ctx.sessionManager.getSessionId())
      await owner.release()
    }
  })

  return { ensureOwner, syncPendingSubagents }
}
