# Mistral Pool for Pi

如果你的 Mistral 账号已有 Vibe 额度，这个插件可以让你直接在 Pi 中使用它。你在 Pi 里选模型、发送消息、调用工具，插件在本机启动 Mistral 官方的 `vibe-acp`，用你的 Vibe CLI 登录态或指定的 Vibe key 发起请求。可用模型和实际额度由对应的 Mistral 账号决定。

如果你有多个账号，可以把它们放进同一个账号池。同一会话优先沿用原账号；某个账号失败时，插件按失败类型给它一个**有限冷却**（而不是永久拉黑），冷却结束后自动重新可用。只要这一轮请求尚未输出内容，且池中还有可用账号，插件就会换号重试。

本插件基于 **lili-luo 为 DSH 开发的 `dsh-mistral-pool` 0.5.0** 修改而来，沿用上游的多账号调度和 Vibe ACP 调用方式，为 Pi 适配了模型注册、工具调用和会话生命周期。上游采用 MIT 许可证，移植起点为提交 `c991f9c`。[DSH 上游源码](https://github.com/lili-luo/dsh-plugin-bundle/tree/c991f9c7dfc65a1051dff75e0dc045350f1d5bb3/dsh-mistral-pool) · [许可证](LICENSE)

## 安装与首次调用

本机需要安装 Pi 和 Mistral Vibe，并能运行 `vibe-acp`。如果你已经能在 Vibe CLI 中调用模型，可以直接安装插件：

```sh
pi install git:github.com/kw-175/pi-mistral-pool
```

1. 打开 Pi，或在已打开的会话中执行 `/reload`。
2. 输入 `/model`，搜索 `mistral-pool`，选择账号有权使用的模型。
3. 发送一条简短消息。收到回复后，输入 `/mistral-pool-status` 查看本次使用的账号及 token 计数。

插件注册以下三个模型：

- `mistral-pool/zai-glm-5-3`
- `mistral-pool/zai-glm-5-3-flash`
- `mistral-pool/deepseek-v4-1-flash-1017`

## 配置账号

**只使用本机登录态**时，可以直接开始使用。未配置账号池时，插件优先使用环境变量 `MISTRAL_API_KEY`；该变量为空时使用本机 Vibe CLI 登录态。

**添加第二个账号**时，在 `~/.pi/agent/mistral-pool.json` 中保留本机登录项，并为新账号添加单独的 `key`。例如：

```json
{
  "keys": [
    { "id": "vibe-cli-1", "localLogin": true },
    { "id": "vibe-2", "key": "在本机填入第二个账号的 Vibe key" }
  ]
}
```

`id` 是状态页显示的账号名称。另外两个可选字段影响选号：`priority`（越大越优先）和 `weight`（分摊权重，默认 1）。保存后执行 `/reload`，再用 `/mistral-pool-status` 检查账号列表。列表表示插件已读取配置，成功收到模型回复才能验证实际调用。文件内含凭据，在 Linux 或 macOS 上可用 `chmod 600 ~/.pi/agent/mistral-pool.json` 限制读取权限。

**使用环境变量管理多个 key**时，先设置保存密钥的变量，再把变量名传给插件：

```sh
PI_MISTRAL_POOL_KEY_ENVS=MISTRAL_PRO_A,MISTRAL_PRO_B pi
```

该方式优先于配置文件。使用文件时，可用 `PI_MISTRAL_POOL_FILE` 指定路径；默认先读 Pi 全局账号池文件，缺失时再读取旧版 DSH 路径 `~/.dsh/mistral-pool.json`。

## 额度、限流与失败处理

账号状态是**冷却**，不是永久禁用：`cooldownUntil` 到点后，选号逻辑会自动把该账号重新纳入候选，不需要重启 Pi。

| 插件看到的失败 | 归类 | 对账号的处理 | 换号重试 |
| --- | --- | --- | --- |
| 额度耗尽 / HTTP 402 / 余额不足 | `QUOTA` | 冷却 **30 分钟** | 是 |
| 凭据失效 / 401 / 鉴权类拒绝 | `AUTH` | 冷却 **15 分钟** | 是 |
| 限流 / HTTP 429 | `RATE_LIMIT` | 按上游 `retry-after`，夹在 **1 秒 – 1 小时**；无该字段时 30 秒 | 是 |
| 连接被掐断 / ECONNRESET / 502–504 / socket hang up | `TRANSPORT` | 冷却 **5 秒** | 是 |
| 上游返回空回合（0 输出） | `EMPTY_RESPONSE` | 冷却 **10 秒** | 是 |
| 该账号无权使用此模型 | `MODEL_DENIED` | 只封 **该账号 × 该模型**，**30 分钟** | 是，换其他账号 |
| 本机找不到 `vibe-acp` | `CONFIG` | 不动账号池，直接报错 | 否 |
| 上下文超限 / 模型拒绝 / 参数错误 | `CONTEXT_WINDOW_EXCEEDED` `REFUSAL` `INVALID_REQUEST` | 不动账号池 | 否 |

**换号的前提是「这一轮还没有输出任何内容」**（文本、思考、工具调用都算）。已经流式输出之后再失败，插件会把错误直接交给 Pi，不会重放到另一个账号——否则会出现重复内容和重复扣费。一轮请求最多尝试 6 个账号，全部失败就把最后一次错误抛给 Pi。

新会话开始时，选号顺序是：当前账号（若仍可用）→ 本会话绑定的账号 → `priority` 最高 → 在飞请求数 / `weight` 最小 → 该账号历史被绑定次数 / `weight` 最少。因此多个会话会自然摊到不同账号，而同一会话的多轮对话保持在同一账号上，命中上游的 prefix 缓存。

`/mistral-pool-status` 显示当前 Pi 进程内各账号的请求数、token 用量、冷却状态和最近错误。**查询订阅剩余额度，请以 Mistral 账号侧记录为准。** 多个 Pi 进程各自调度、各自计数。

## 安全

- key 只通过环境变量或 `0600` 的本地文件传入，**不写进 argv**（`ps` / `/proc/*/cmdline` 看不到），也不复制进 Pi 的会话记录。
- 子进程环境经过白名单过滤，只注入**当前账号**的 `MISTRAL_API_KEY`；池内其他 key 不会传给 `vibe-acp`。
- 错误信息、`lastError`、以及子进程 stderr 尾部在交给 Pi 之前统一脱敏：命中池内任一 key 会替换为 `[redacted]`，所以排障时粘日志不会连带泄露凭据。
- 账号池文件的 JSON 解析失败时，报错只说明位置与原因，不回显文件内容。

## 并发、内存与进程回收

`PI_MISTRAL_POOL_MAX_SESSIONS` 和 `PI_MISTRAL_POOL_MAX_REQUESTS` 分别控制常驻 `vibe-acp` 进程数和并发请求数。未设置时按账号池规模与本机物理内存自适应：

```
memCap   = clamp(floor(RAM × 0.32 / 220MB), 8, 16)
capacity = min(max(8, 账号数 × 3), memCap)
```

即单号/双号默认 8；账号多时按 `keys × 3` 扩展，但不会超过内存预算。每个常驻 `vibe-acp` 实测约 **220–250MB RSS**，所以 8GB 机器上上限是 11 个（约 2.5GB）。容量已满时请求排队等待。

进程不会一直留着：子代理会话一结束就拆掉对应进程；主会话在空闲后回收。

| 场景 | 回收时机 |
| --- | --- |
| 子代理完成 / 失败 / Pi 会话结束 | 立即（`endSession` → 关闭 peer → 终止进程） |
| 主会话空闲 | **480 秒**（8 分钟） |
| 子代理会话空闲 | 45 秒 |
| 可用内存低于 1.5GB | 主会话空闲阈值降到 **60 秒** |
| 模型停在「等 Pi 执行工具」状态 | 最多 **30 分钟**，期间占用一个常驻名额 |
| Pi 退出 | `dispose()` 全部终止；进程被强杀时由下一次启动的 PID 记录清理 |

扫描每 15 秒一次。工作目录是 `/tmp/pi-mistral-pool-*`，正常退出会删除；如果 Pi 被强杀，可能留下一个（下次启动时按 PID 记录清理）。排障要看进程时，记录在 `~/.cache/pi-mistral-pool/pids/host-*.json`（只含 PID、命令行和 runner 目录，不含凭据）。

## 环境变量

| 变量 | 作用 |
| --- | --- |
| `PI_MISTRAL_POOL_KEY_ENVS` | 逗号分隔的环境变量名，每个变量是一个 Vibe key。优先于配置文件 |
| `PI_MISTRAL_POOL_FILE` | 指定账号池 JSON 路径 |
| `PI_MISTRAL_POOL_MAX_SESSIONS` | 常驻 `vibe-acp` 进程上限 |
| `PI_MISTRAL_POOL_MAX_REQUESTS` | 并发请求上限 |
| `PI_MISTRAL_POOL_QUEUE_TIMEOUT_MS` | 本地排队上限（毫秒）。默认 `0` = 一直等；设置后超时会以 `MAX_SESSIONS` 失败 |
| `PI_MISTRAL_POOL_ACP` | 指定 `vibe-acp` 可执行文件路径（默认在 `~/.local/bin`、Homebrew、`/usr/local/bin`、`~/.cargo/bin`、`PATH` 中查找） |
| `PI_MISTRAL_POOL_UPSTREAM` | 覆盖上游 API 基址，默认 `https://api.mistral.ai` |
| `PI_MISTRAL_POOL_CACHE_DIR` | PID 记录目录，默认 `~/.cache/pi-mistral-pool` |

主会话沿用 Pi 的思考深度设置，未指定时默认 `max`；子代理一律使用 `max`。

## 开发测试

在已安装 Pi 的环境中，从插件仓库根目录执行回归测试。测试使用模拟 ACP 服务，无需提供真实账号，也不会写入你的真实账号池：

```sh
node --test test/concurrency.mjs
```

测试覆盖：账号切换与冷却、冷却到期复活、`retry_after` 夹取、`MODEL_DENIED` 隔离、输出后不换号、密钥脱敏、队列与并发、会话复用、子代理识别、异常断开与回收。