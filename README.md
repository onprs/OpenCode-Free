# OpenCode-Free

轻量级 OpenCode 免费模型本地兼容代理网关，支持 OpenAI 与 Anthropic 接口格式、免费模型自动发现、代理池调度与 Cloudflare WARP 自动切换公网 IP。

## 功能特性

- **多协议兼容**：提供 `/v1/chat/completions`、`/v1/messages`、`/v1/responses` 与 `/v1/models` 接口，可直接接入 OpenCode、Claude Code、Cursor 及各类 OpenAI/Anthropic SDK 客户端。
- **免费模型自动发现**：自动同步 OpenCode 当前可用的全部免费对话模型，免手动维护模型列表。
- **配额自动恢复**：检测到上游免费额度耗尽（HTTP 429）时，自动切换至备用代理或通过 Cloudflare WARP 更换公网出口 IP 并完成重试，同时保护进行中的流式响应免受中断。
- **代理池支持**：支持通过 `proxies.txt` 或环境变量接入 HTTP、HTTPS、SOCKS5 出站代理池，文件修改后自动热加载。
- **可视化控制台**：内置中英双语 Web 监控面板（`/dashboard`），支持查看当前出口 IP、模型请求与 Token 统计、IP 变更记录及手动切换出口 IP。

## 安装与运行

### 方式一：单二进制运行（Linux / Windows / macOS）

无需安装 Go 或克隆仓库，从 [v0.1.1 Release](https://github.com/onprs/OpenCode-Free/releases/tag/v0.1.1) 下载对应平台的文件。Web 控制台已内嵌，程序运行时会将状态与代理配置保存在当前目录的 `data/` 中。

Linux x86-64：

```bash
curl -fL -o opencode-free https://github.com/onprs/OpenCode-Free/releases/download/v0.1.1/opencode-free-linux-amd64
chmod +x opencode-free
./opencode-free serve
```

Windows x86-64 PowerShell：

```powershell
Invoke-WebRequest -Uri https://github.com/onprs/OpenCode-Free/releases/download/v0.1.1/opencode-free-windows-amd64.exe -OutFile opencode-free.exe
.\opencode-free.exe serve
```

macOS Apple Silicon：

```bash
curl -fL -o opencode-free https://github.com/onprs/OpenCode-Free/releases/download/v0.1.1/opencode-free-darwin-arm64
chmod +x opencode-free
./opencode-free serve
```

Release 同时提供 Linux ARM64 与 macOS Intel 可执行文件。服务启动后，打开 `http://127.0.0.1:8000/dashboard`；可通过 `--listen`、`--data-dir` 等参数调整监听地址与数据目录。

默认上游传输使用 [Bun 1.4.4 及以上版本](https://bun.sh/docs/installation)；如需此兼容路径，请单独安装并确保 `bun` 位于 `PATH` 中。找不到 Bun 时会回退到 Go 原生传输，但部分上游服务可能不兼容。Cloudflare WARP 为可选依赖，需要自动更换公网 IP 时单独安装并启动。

### 方式二：源码构建运行（Linux / Windows / macOS）

前置要求：已安装 Go 1.24 及以上版本和 [Bun 1.4.4 及以上版本](https://bun.sh/docs/installation)，并确保 `bun` 可执行文件位于 `PATH` 中。如需本地自动更换公网 IP，还需安装并启动 [Cloudflare WARP](https://one.one.one.one/) 客户端。

上游请求默认通过 Bun 发送，并使用所选的 HTTP、HTTPS 或 SOCKS5 出口代理。找不到 Bun 时会回退到 Go 原生传输；需要 Bun 的上游服务可能不兼容该回退路径。可通过 `UPSTREAM_BUN_PATH` 或 `--upstream-bun` 指定运行时路径。

1. 克隆仓库并编译：

   ```bash
   git clone https://github.com/onprs/OpenCode-Free.git
   cd OpenCode-Free
   go build -o opencode-free ./cmd/opencode-free
   ```

   Windows PowerShell：

   ```powershell
   git clone https://github.com/onprs/OpenCode-Free.git
   cd OpenCode-Free
   go build -o opencode-free.exe .\cmd\opencode-free
   ```

2. 启动服务：

   ```bash
   ./opencode-free
   ```

   Windows PowerShell：

   ```powershell
   .\opencode-free.exe
   ```

3. 打开浏览器访问控制台：`http://127.0.0.1:8000/dashboard`

### 方式三：Docker Compose 部署（内置 Cloudflare WARP）

前置要求：已安装 Docker 与 Docker Compose（Linux 宿主机需具备 `/dev/net/tun` 设备）。

```bash
git clone https://github.com/onprs/OpenCode-Free.git
cd OpenCode-Free
docker compose up -d --build
```

停止服务：

```bash
docker compose down
```

### 方式四：纯代理池轻量容器（无需 WARP 特权）

若使用自备代理池，可构建轻量 `lite` 目标镜像：

```bash
docker build --target lite -t opencode-free:lite .
docker run -d --name opencode-free \
  -p 127.0.0.1:8000:8000 \
  -e PROXY_LIST="http://user:pass@proxy1.example.com:8080,socks5://proxy2.example.com:1080" \
  opencode-free:lite
```

## 客户端接入配置

### OpenCode (`~/.config/opencode/opencode.jsonc`)

新版 `providers` 格式：

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "providers": {
    "opencode-free": {
      "name": "OpenCode Free",
      "package": "@opencode/ai/providers/openai-compatible",
      "settings": {
        "baseURL": "http://127.0.0.1:8000/v1"
      },
      "models": {
        "big-pickle": {
          "name": "Big Pickle"
        }
      }
    }
  }
}
```

旧版 `provider` 格式：

```jsonc
{
  "provider": {
    "opencode-free": {
      "npm": "@ai-sdk/openai-compatible",
      "options": {
        "baseURL": "http://127.0.0.1:8000/v1",
        "apiKey": "any"
      },
      "name": "OpenCode Free"
    }
  }
}
```

### Anthropic 兼容客户端（如 Claude Code）

将 Anthropic 基础地址指向 `http://127.0.0.1:8000`，API Key 填写任意非空字符串（若服务端设置了 `API_AUTH_KEY`，则填写对应密钥）。

## 出站代理池配置

支持在 `data/proxies.txt`（或运行目录下的 `proxies.txt`）中按行填写代理地址，`#` 开头为注释：

```text
http://username:password@proxy1.example.com:8080
socks5://proxy2.example.com:1080
```

也可通过环境变量 `PROXY_LIST` 传入逗号分隔的代理列表。

## 配置参数

可通过命令行参数或环境变量配置：

| 环境变量 | 命令行参数 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `LISTEN_ADDR` | `--listen` | `127.0.0.1:8000` | 服务监听地址（容器内默认为 `0.0.0.0:8000`） |
| `DATA_DIR` | `--data-dir` | `./data` | 状态数据与默认代理文件目录 |
| `PROXY_LIST_FILE` | `--proxy-file` | `./data/proxies.txt` | 代理池列表文件路径 |
| `PROXY_LIST` | — | `""` | 逗号分隔的出站代理 URL 列表 |
| `CUSTOM_OUTBOUND_PROXY` | — | `""` | 单个固定出站代理 URL |
| `REQUIRE_OUTBOUND_PROXY` | — | `0` | 设为 `1` 时若无可用代理则拒绝直连 |
| `API_AUTH_KEY` | `--api-key` | `""` | 下游访问 `/v1/*` 接口的可选鉴权密钥 |
| `DEFAULT_MODEL` | `--default-model` | `big-pickle` | 客户端未指定有效免费模型时的回退模型 |
| `MODEL_DISCOVERY_INTERVAL` | — | `300` | 免费模型目录自动刷新周期（秒） |
| `STREAM_TIMEOUT` | — | `600` | 单次流式推理请求超时时间（秒） |
| `WARP_ENABLED` | — | `1` | 是否启用 Cloudflare WARP 出口与自动切换 |
| `WARP_PROXY_ADDR` | `--warp-proxy` | `127.0.0.1:40000` | 本地 WARP SOCKS5 代理地址 |
| `ROTATE_ON_429` | — | `1` | 遇到上游 HTTP 429 时自动切换出口 IP 并重试 |
| `ROTATE_ON_429_COOLDOWN` | — | `30` | 自动触发 WARP 换 IP 的最小冷却间隔（秒） |
| `WARP_ROTATION_INTERVAL` | — | `0` | 定时换 IP 周期（秒，`0` 表示仅按需切换） |
| `ROTATOR_TOKEN` | — | `""` | 手动或远程触发换 IP 接口的鉴权令牌 |
| `TLS_COMPAT_MODE` | `--tls-compat` | `0` | 设为 `1` 时强制启用 HTTP/1.1 与 TLS 1.2 密码套件模式 |
| `UPSTREAM_BUN_PATH` | `--upstream-bun` | `bun` | Bun 运行时路径；空值使用 Go 原生传输 |
| `LOG_LEVEL` | `--log-level` | `INFO` | 日志级别：`DEBUG`、`INFO`、`WARN`、`ERROR` |
| `LOG_FORMAT` | `--log-format` | `text` | 日志输出格式：`text` 或 `json` |

## 接口列表

| 路径 | 方法 | 说明 |
| :--- | :--- | :--- |
| `/v1/chat/completions` | `POST` | OpenAI Chat Completions 兼容接口（支持流式与非流式） |
| `/v1/messages` | `POST` | Anthropic Messages 兼容接口（支持流式与非流式） |
| `/v1/responses` | `POST` | OpenAI Responses 兼容接口（支持流式与非流式） |
| `/v1/models` | `GET` | 当前可用的免费模型列表 |
| `/dashboard` | `GET` | Web 可视化控制台 |
| `/metrics` | `GET` | 运行统计指标（支持 JSON 与 Prometheus 格式） |
| `/health` | `GET` | 服务健康检查接口 |
