import type { ExtensionAPI } from '@earendil-works/pi-coding-agent'
import { createAssistantMessageEventStream, getCurrentSystemPrompt, getCurrentTools, registerSessionResourceCleanup } from '@earendil-works/pi-ai'
import { piContextWindow, readFirstLineSessionId, resolveModelSpec } from './lib/acp-runtime.js'
import { wireExtensionLifecycle } from './lib/lifecycle.js'
import { acquirePool } from './lib/pool.js'
import { streamModel } from './lib/stream.js'

export default function (pi: ExtensionAPI) {
  const { ensureOwner, syncPendingSubagents } = wireExtensionLifecycle(pi, {
    acquirePool,
    registerSessionResourceCleanup,
    readFirstLineSessionId,
  })

  const sdk = { createAssistantMessageEventStream, getCurrentSystemPrompt, getCurrentTools }
  const models = ['zai-glm-5-3', 'zai-glm-5-3-flash', 'deepseek-v4-1-flash-1017'].map(id => {
    const spec = resolveModelSpec(id)
    return { id, name: spec.displayName, reasoning: true, contextWindow: piContextWindow(spec),
      input: spec.supportsImages ? ['text', 'image'] as ('text' | 'image')[] : ['text'] as 'text'[],
      maxTokens: id.startsWith('deepseek') ? 128000 : 131072,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      thinkingLevelMap: { off: spec.thinkingLevels.includes('off') ? 'off' : null, minimal: null,
        low: 'low', medium: null, high: 'high', xhigh: 'max', max: 'max' } }
  })
  pi.registerProvider('mistral-pool', { name: 'Mistral Pool', api: 'pi-mistral-pool-acp',
    apiKey: 'local-acp', baseUrl: 'vibe-acp', models,
    streamSimple: (model, context, options) => {
      const owner = syncPendingSubagents()
      return streamModel(sdk, () => owner.get(), model, context, options)
    } })
  pi.registerCommand('mistral-pool-status', {
    description: 'Show ACP slots, account activity, token counts, and the last error',
    handler: async (_args, ctx) => ctx.ui.notify(JSON.stringify(ensureOwner().get().status(), null, 2), 'info'),
  })
}
