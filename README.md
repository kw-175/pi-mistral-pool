# Mistral Pool for Pi

## Upstream project and Pi adaptation

This plugin is based on **lili-luo’s DSH plugin `dsh-mistral-pool` v0.5.0**, released under the MIT License. The port uses the DSH source at commit `c991f9c` as its starting point. [Original DSH plugin at that commit](https://github.com/lili-luo/dsh-plugin-bundle/tree/c991f9c7dfc65a1051dff75e0dc045350f1d5bb3/dsh-mistral-pool)

本插件基于 lili-luo 为 DSH 开发的 **dsh-mistral-pool 0.5.0** 修改而来。Pi 版沿用上游的多账号调度和 Vibe ACP 调用方式，并适配了 Pi 的模型注册、工具调用和会话生命周期。

## Using the Pi provider

The provider uses the official `vibe-acp` executable. Select `mistral-pool/zai-glm-5-3`, `mistral-pool/zai-glm-5-3-flash`, or `mistral-pool/deepseek-v4-1-flash-1017` in Pi. Run `/reload` after installing the extension or changing the key pool.

Install with Pi and have Mistral Vibe's `vibe-acp` executable available on your PATH:

```sh
pi install git:github.com/kw-175/pi-mistral-pool
```

For multiple accounts set `PI_MISTRAL_POOL_KEY_ENVS` to a comma-separated list of environment variable names containing your Vibe keys before starting Pi. For example, if both variables are already populated:

```sh
PI_MISTRAL_POOL_KEY_ENVS=MISTRAL_PRO_A,MISTRAL_PRO_B pi
```

Alternatively the extension reads active Vibe keys, priorities, and weights from `~/.pi/agent/mistral-pool.json`. Set `PI_MISTRAL_POOL_FILE` to override this path. When no override is set and the global file is missing, the legacy path is `~/.dsh/mistral-pool.json`. Running `/reload` in Pi refreshes the account list while preserving live counters and cooldowns for unchanged keys. An empty configured pool returns an error. With no pool configured, it uses `MISTRAL_API_KEY` if present or the local Vibe CLI login (`~/.vibe/.env` / OS keyring). Pool selection, session bindings and exhaustion state are per Pi process. Each new session picks an account; follow-up tool turns keep the same ACP session. Independent Pi processes schedule independently.

The provider honors Pi's current thinking setting in the main session (defaulting to `max` when unspecified) and always locks subagent sessions to `max` thinking depth regardless of the parent session's current thinking level. ACP usage events populate Pi token counts; Pi's reported cost does not measure subscription balance.

Run the isolated regression from the repo root with `node --test test/concurrency.mjs`. It uses the Pi SDK and a fake ACP peer and requires no account.

## Process slots and accounts

`PI_MISTRAL_POOL_MAX_SESSIONS` sets the number of resident Vibe processes.
`PI_MISTRAL_POOL_MAX_REQUESTS` sets simultaneous model requests. Each accepts
a positive integer and defaults to 8. When resident slots are full, a new
session retires the least recently used idle process. A session with a request
or pending tool result keeps its process. Pi session shutdown and identifiable
subagent completion release their own conversation.

An explicitly configured missing pool file fails with its path. New conversations
prefer the highest-priority eligible tier, then the lowest in-flight load per
unit of weight, with recent bindings breaking ties. Existing eligible bindings
stay pinned. A model permission denial excludes only that model and account.
A rate limit cools the account for the reported retry delay or 30 seconds.
Invalid credentials or exhausted credits exclude the account for this pool's
lifetime. Before any output, a request can retry on another eligible account.

Use `/mistral-pool-status` for current limits and per-account IDs, in-flight
requests, token counts, cooldowns, model exclusions, and the latest failure.
These counters are process-local. Input tokens include the cached-input subset.

For in-memory Pi sessions, the final `agent_settled` event clears a tool call
still parked after the host run finished. The Pi SDK session-disposal hook also
retires the matching conversation by its full session ID, including when a
child inherited the provider without loading its extension handlers. Normal
tool execution and between-turn waits remain protected.

Slot admission waits until capacity is available by default. Set
`PI_MISTRAL_POOL_QUEUE_TIMEOUT_MS` to a positive number of milliseconds to
limit each wait for a resident process or request slot (0 = unlimited).
Cancellation, session teardown, and pool shutdown wake queued requests.
`/mistral-pool-status` reports both queue lengths. This setting applies to
local slot admission; inference, conversation locks and upstream limits retain
their own timeouts.
