function messagesForVibe(messages) {
  return messages.filter(m => m.role !== 'system').map(m => {
    const blocks = typeof m.content === 'string' ? [{ type: 'text', text: m.content }] : m.content
    const content = blocks.map(b => {
      if (b.type === 'toolCall') return { type: 'tool-call', id: b.id, name: b.name, arguments: JSON.stringify(b.arguments) }
      if (b.type === 'thinking') return { type: 'reasoning', text: b.thinking }
      return b
    })
    return { role: m.role === 'toolResult' ? 'tool' : m.role, content,
      source: { kind: m.role === 'assistant' ? 'model' : m.role, provider: m.provider },
      toolCallId: m.toolCallId, isError: m.isError }
  })
}

export function streamModel(sdk, getPool, model, context, options = {}) {
  const stream = sdk.createAssistantMessageEventStream()
  const usage = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0,
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } }
  const msg = { role: 'assistant', api: model.api, provider: model.provider, model: model.id,
    content: [], timestamp: Date.now(), stopReason: 'stop', usage }
  async function run() {
    stream.push({ type: 'start', partial: msg })
    try {
      const pool = getPool()
      const system = sdk.getCurrentSystemPrompt(context.messages) || context.systemPrompt || ''
      const messageTools = sdk.getCurrentTools(context.messages)
      const tools = messageTools.length > 0 ? messageTools : (context.tools ?? [])
      const request = { provider: model.provider, model: model.id, sessionId: options.sessionId,
        system, tools,
        messages: messagesForVibe(context.messages), signal: options.signal, reasoningEffort: options.reasoning ?? 'max' }
      for await (const e of pool.stream(request)) {
        const i = e.index
        const emit = (type, fields = {}) => stream.push({ type, contentIndex: i, partial: msg, ...fields })
        switch (e.type) {
          case 'block-start':
            if (e.blockType === 'tool-call') break // name and ID arrive with the following delta
            if (e.blockType === 'reasoning') {
              msg.content[i] = { type: 'thinking', thinking: '' }
              emit('thinking_start')
            } else {
              msg.content[i] = { type: 'text', text: '' }
              emit('text_start')
            }
            break
          case 'text-delta':
            if (!msg.content[i] || msg.content[i].type !== 'text') break
            msg.content[i].text += e.text
            emit('text_delta', { delta: e.text })
            break
          case 'reasoning-delta':
            if (!msg.content[i] || msg.content[i].type !== 'thinking') break
            msg.content[i].thinking += e.text
            emit('thinking_delta', { delta: e.text })
            break
          case 'tool-call-delta': {
            let parsedArgs = {}
            let argsError
            try {
              const raw = JSON.parse(e.argumentsDelta)
              if (raw && typeof raw === 'object' && !Array.isArray(raw)) parsedArgs = raw
              else argsError = 'Tool arguments must be a JSON object'
            } catch (err) {
              argsError = String(err?.message ?? err)
            }
            msg.content[i] = {
              type: 'toolCall',
              id: e.id,
              name: e.name,
              arguments: parsedArgs,
              ...(argsError ? { argumentsError: argsError } : {}),
            }
            emit('toolcall_start')
            emit('toolcall_delta', { delta: e.argumentsDelta })
            break
          }
          case 'block-end':
            if (!msg.content[i]) break
            if (e.block.type === 'tool-call') emit('toolcall_end', { toolCall: msg.content[i] })
            else emit(e.block.type === 'reasoning' ? 'thinking_end' : 'text_end', { content: e.block.text })
            break
          case 'usage':
            usage.input += e.usage.inputTokens || 0
            usage.output += e.usage.outputTokens || 0
            usage.cacheRead += e.usage.cacheReadTokens || 0
            usage.totalTokens = usage.input + usage.output + usage.cacheRead
            break
          case 'finish':
            if (e.reason.kind === 'error' || e.reason.kind === 'aborted') {
              msg.stopReason = e.reason.kind
              const text = e.reason.failure?.message || e.reason.kind
              // Pi compacts and retries only when the text matches its overflow
              // patterns; Vibe's own context errors do not, so tag them.
              throw new Error(e.reason.failure?.code === 'CONTEXT_WINDOW_EXCEEDED' && !/context[_ ]length[_ ]exceeded/i.test(text)
                ? 'context_length_exceeded: ' + text
                : text)
            }
            msg.stopReason = { 'tool-calls': 'toolUse', 'max-tokens': 'length', stop: 'stop' }[e.reason.kind]
            if (!msg.stopReason) throw new Error('Unknown ACP finish: ' + e.reason.kind)
            stream.push({ type: 'done', reason: msg.stopReason, message: msg })
            return
        }
      }
      throw new Error('ACP stream ended without a finish event')
    } catch (error) {
      msg.stopReason = options.signal?.aborted || msg.stopReason === 'aborted' ? 'aborted' : 'error'
      msg.errorMessage = String(error.message ?? error)
      stream.push({ type: 'error', reason: msg.stopReason, error: msg })
    } finally { stream.end() }
  }
  void run()
  return stream
}
