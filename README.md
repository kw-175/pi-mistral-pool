# Mistral Pool for Pi

如果你的 Mistral 账号已有 Vibe 额度，这个插件可以让你直接在 Pi 中使用它。你在 Pi 里选模型、发送消息、调用工具，插件在本机启动 Mistral 官方的 `vibe-acp`，用你的 Vibe CLI 登录态或指定的 Vibe key 发起请求。可用模型和实际额度由对应的 Mistral 账号决定。

如果你有多个账号，可以把它们放进同一个账号池。同一会话优先沿用原账号；如果该账号额度耗尽，插件会将它标记为 `exhausted`。只要请求尚未输出内容，且池中还有可用账号，插件就可以换号重试。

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

`id` 是状态页显示的账号名称。保存后执行 `/reload`，再用 `/mistral-pool-status` 检查账号列表。列表表示插件已读取配置，成功收到模型回复才能验证实际调用。文件内含凭据，在 Linux 或 macOS 上可用 `chmod 600 ~/.pi/agent/mistral-pool.json` 限制读取权限。

**使用环境变量管理多个 key**时，先设置保存密钥的变量，再把变量名传给插件：

```sh
PI_MISTRAL_POOL_KEY_ENVS=MISTRAL_PRO_A,MISTRAL_PRO_B pi
```

该方式优先于配置文件。使用文件时，可用 `PI_MISTRAL_POOL_FILE` 指定路径；默认先读 Pi 全局账号池文件，缺失时再读取旧版 DSH 路径 `~/.dsh/mistral-pool.json`。

## 额度、限流与状态

| 遇到的情况 | 插件行为 |
| --- | --- |
| 新会话开始 | 优先使用可用账号中 `priority` 最高的一组，再按当前负载和 `weight` 选择账号。后续轮次优先沿用该账号。 |
| 账号额度耗尽或凭据失效 | 当前账号池停止选择该账号。请求尚未输出时，可以用其他可用账号重试。 |
| 账号被限流 | 按上游指定的时间冷却；未指定时默认冷却 30 秒。 |
| 账号无权使用某个模型 | 仅排除该账号与该模型的组合，该账号仍可用于其他获准模型。 |

`/mistral-pool-status` 显示当前 Pi 进程内各账号的请求数、token 用量、冷却状态和最近错误。**查询订阅剩余额度，请以 Mistral 账号侧记录为准。** 多个 Pi 进程各自调度、各自计数。

## 并发与开发测试

`PI_MISTRAL_POOL_MAX_SESSIONS` 和 `PI_MISTRAL_POOL_MAX_REQUESTS` 分别控制常驻 Vibe 进程数和并发请求数，默认均为 8。容量已满时，请求默认等待；设置 `PI_MISTRAL_POOL_QUEUE_TIMEOUT_MS` 可限制本地排队时间。主会话沿用 Pi 的思考深度设置，未指定时默认 `max`；子代理使用 `max`。

在已安装 Pi 的环境中，从插件仓库根目录执行回归测试。测试使用模拟 ACP 服务，无需提供真实账号：

```sh
node --test test/concurrency.mjs
```
