# Mistral Pool for Pi

如果你的 Mistral 账号已有 Vibe 额度，这个插件可以让你直接在 Pi 中使用它。你在 Pi 里选模型、发送消息、调用工具，插件在本机启动 Mistral 官方的 `vibe-acp`，用你的 Vibe CLI 登录态或指定的 Vibe key 发起请求。可用模型和实际额度由对应的 Mistral 账号决定。

如果你有多个账号，可以把它们放进同一个账号池。同一会话优先沿用原账号；某个账号失败时，插件按失败类型给它一个**有限冷却**（而不是永久拉黑），冷却结束后自动重新可用。只要这一轮请求尚未输出内容，且池中还有可用账号，插件就会换号重试。

本插件基于 **lili-luo 为 DSH 开发的 `dsh-mistral-pool` 0.5.0** 修改而来，沿用上游的多账号调度和 Vibe ACP 调用方式，为 Pi 适配了模型注册、工具调用和会话生命周期。上游采用 MIT 许可证，移植起点为提交 `c991f9c`。[DSH 上游源码](https://github.com/lili-luo/dsh-plugin-bundle/tree/c991f9c7dfc65a1051dff75e0dc045350f1d5bb3/dsh-mistral-pool) · [许可证](LICENSE)

## 前置条件

插件本身**不直接调用** Mistral API：它在本机拉起官方的 `vibe-acp` 子进程，由子进程用你的账号发起请求。所以「Pi 里能用模型」= 「本机 `vibe-acp` 跑得起来」+ 「至少一个账号有 Vibe 额度」。下面四件事缺一不可：

| 依赖 | 作用 | 检查方式 |
| --- | --- | --- |
| Pi 1.x | 宿主，插件以 Pi 扩展形式加载（1.7.0 实测） | `pi --version` |
| `mistral-vibe`（含 `vibe-acp`） | 真正发起请求的进程 | `vibe-acp --version` |
| 一个可用账号 | 额度来源：本机登录态或 API key | `vibe -p "hi"` 能回复 |
| 出网能力 | 子进程直连 `api.mistral.ai` | 公司网络需要配代理 |

### 1. 安装 Vibe（`vibe` 和 `vibe-acp`）

`vibe-acp` 不是单独的软件包，它随 **`mistral-vibe`** 一起安装。推荐用 [uv](https://docs.astral.sh/uv/)：

```sh
uv tool install mistral-vibe
```

实测版本 `mistral-vibe 3.1.5`，一次安装提供三个可执行文件：

- `vibe` —— 交互式 CLI，用来登录和自检；
- `vibe-acp` —— **插件实际调用的就是这个**；
- `vibe-app-server` —— 插件不使用。

装完验证：

```sh
vibe --version       # vibe 3.1.5
vibe-acp --version   # vibe-acp 3.1.5
```

**插件去哪里找 `vibe-acp`**（按顺序取第一个存在的文件）：

- Linux / macOS：`~/.local/bin/vibe-acp` → `/opt/homebrew/bin/vibe-acp` → `/usr/local/bin/vibe-acp` → `~/.cargo/bin/vibe-acp` → 扫 `PATH`；
- Windows：只找 `vibe-acp.exe`（`~/.local/bin` → `~/.cargo/bin` → `PATH`）。**`.cmd` / `.bat` 不会被采纳** —— Node 不允许不带 shell 直接启动批处理，所以 uv 装的 `vibe-acp.cmd` 在 Windows 上不可用。这种环境建议直接在 WSL 里跑 Pi。

装在别处就用 `PI_MISTRAL_POOL_ACP=/绝对路径/vibe-acp` 指定。找不到时插件报 `未找到本机 vibe-acp 可执行文件…`，归类 `CONFIG`，**不会**污染账号池状态。

### 2. 准备一个可用账号

两种凭据任选其一，也可以混用（同一个池里 `localLogin` 和 `key` 可以并存）。

**A. 本机 Vibe 登录态（最省事）**

```sh
vibe --setup         # 按提示设置 API key；也可以直接进 vibe 交互式登录
vibe -p "hi"         # 能拿到回复，说明登录态可用
```

走 `localLogin` 时，插件会给子进程传 `DBUS_SESSION_BUS_ADDRESS` / `XDG_RUNTIME_DIR` / `VIBE_CLI_OIDC_ENABLED`，并复制 `~/.vibe/.env`（存在时）到该 runner 的私有 `VIBE_HOME`，靠系统钥匙串取登录态。**所以在没有桌面会话的容器、纯 SSH 终端里，登录态通常拿不到**——这类环境请改用下面的 key。

**B. Vibe API key**

单个账号：`export MISTRAL_API_KEY=mstrl_...`，或写进 `~/.pi/agent/mistral-pool.json`。多个账号：用 `PI_MISTRAL_POOL_KEY_ENVS`（见下文「配置账号」）。

### 3. 网络与代理

子进程直接连 `https://api.mistral.ai`（可用 `PI_MISTRAL_POOL_UPSTREAM` 换成自建网关）。`HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY` / `NO_PROXY` 会透传给子进程，其中回环地址会自动加进 `NO_PROXY`（否则本地 MCP 桥会被代理劫持）。没有出网能力时的表现是 `TRANSPORT` 失败（冷却 5 秒后换号重试），不是鉴权错误。

### 4. 磁盘与权限

- `~/.pi/agent/`（可选，放账号池文件；建议 `chmod 600`）；
- `$TMPDIR` 下每个 runner 一个私有 `VIBE_HOME`（通常 1 MB 以内，含插件缓存），Pi 正常退出时删除；
- `~/.cache/pi-mistral-pool/pids/` 存进程记录，用于崩溃后清理孤儿进程。

## 快速自检

装完先跑这三行，都通过再装插件：

```sh
pi --version          # 1.x
vibe-acp --version    # 3.x
vibe -p "hi"          # 用的是 key 而不是登录态时，这步可以跳过
```

## 安装与首次调用

确认上面的自检全部通过后，安装插件：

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

空闲回收或为腾名额被挤掉的会话，不会丢掉上下文：插件为每个会话保留一份 Vibe 会话存档（在上面的工作目录里），下一轮先用 ACP `session/load` 原样恢复，只发送新的那条消息，上游 prompt cache 也能继续命中。只有系统提示、工具列表、模型、思考等级都没变，且 Pi 的历史仍是 Vibe 已见历史的延续时才恢复；Pi 压缩过历史、Vibe 找不到存档或加载失败时，退回到完整重放历史。完整历史超过 8MiB 的 ACP 帧上限时报 `context_length_exceeded`，由 Pi 先压缩再重试，不会悄悄截掉早期消息。会话结束时存档随之删除，最多保留 64 个。

插话和 Esc 不再重开进程：工具执行期间用户插话，或按 Esc 中断，插件向同一个 Vibe 会话发 `session/cancel`，等 Vibe 确认取消（最多 5 秒）后保留会话。下一轮只发送新增内容；当时还没交给 Vibe 的工具结果，以「迟到结果」文本附在这条新消息前面一起发送，插话本身仍作为用户消息。Vibe 没有按时确认取消、进程已退出，或 Pi 历史不再是 Vibe 已见历史的延续时，才退回到重建会话。

为让 Pi 先于 Vibe 压缩，插件向 Pi 报告的上下文窗口是 Vibe `auto_compact_threshold` 减 16k（GLM 5.3 为 934K）。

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

## 常见问题

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| `/model` 里找不到 `mistral-pool` | 扩展未加载，或项目未被信任 | 重启 Pi 或 `/reload`；确认 `pi install` 已生效 |
| `未找到本机 vibe-acp 可执行文件` | 没装 `mistral-vibe`，或不在搜索路径 | `uv tool install mistral-vibe`，或设 `PI_MISTRAL_POOL_ACP` |
| `NO_ACCOUNT` | 所有账号都在冷却，或凭据全部失效 | 看 `/mistral-pool-status` 的 `cooldownUntil`；AUTH / QUOTA 会自己恢复（15 / 30 分钟） |
| 状态里一直是 `auth_failed` | 登录态失效（无头机器常见） | 改用 API key，或重新 `vibe --setup` |
| 回复很慢但不报错 | 池已满，请求在排队（默认无上限） | 设 `PI_MISTRAL_POOL_QUEUE_TIMEOUT_MS`，或调大 `PI_MISTRAL_POOL_MAX_SESSIONS` |
| 第一个 token 很慢 | 冷启动要 spawn `vibe-acp` 并 initialize | 正常；后续轮次复用同一进程（空闲 8 分钟才回收） |

## 开发测试

在已安装 Pi 的环境中，从插件仓库根目录执行回归测试。测试使用模拟 ACP 服务，无需提供真实账号，也不会写入你的真实账号池：

```sh
node --test test/concurrency.mjs
```

测试覆盖：账号切换与冷却、冷却到期复活、`retry_after` 夹取、`MODEL_DENIED` 隔离、输出后不换号、密钥脱敏、队列与并发、会话复用、子代理识别、异常断开与回收。