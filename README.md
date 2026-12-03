# Server Center

轻量级、可扩展的企业级统一运维管控平台（Go 1.24 + Vue 3 + TypeScript + Naive UI），采用**单二进制内嵌前端控制台 (`go:embed`) + 零入站端口反向 gRPC/WSS 节点探针**架构，面向 CentOS / Ubuntu 生产服务器与 Windows 本地开发调试环境。

## 核心能力全景

- **零入站端口反向长连接通信**：Agent 主动向 Center 发起 gRPC 双向流（支持 TLS/mTLS 与严苛网关 `/grpc-ws` WebSocket 降级），Control / Telemetry 双通道分离。
- **多引擎常驻进程管控与实时日志**：
  - `SupervisorDriver`：纯 Go 零重依赖 Unix Domain Socket XML-RPC 客户端（无需宿主机开放 9001 端口），防目录穿越原子配置下发；
  - `SystemdDriver`：Linux `systemd` 服务状态归一化、通配组启停、原子 unit 下发与 `daemon-reload`；
  - `MockDriver`：Windows 本地免依赖联调沙箱；
  - `LogTailer`：三级背压（单行 16KB 截断 / 100ms 或 32KB 封包 / 128 批有界环形缓冲丢弃统计）+ `logrotate` inode/copytruncate 跟随 + 多端引用计数按需启停 + `@xterm/xterm` 60fps 渲染终端。
- **离线自治分布式秒级 Cron 调度**：Agent 内嵌 `robfig/cron/v3` 与 `bbolt` 快照持久化，断网期间照常触发并按 `run_uuid` 重连分批幂等补传；支持 `SPECIFIED` / `BROADCAST` / `RANDOM` 路由、`SKIP`/`PARALLEL`/`REPLACE` 并发控制及基于进程组（`-pgid` / Windows Job Object）的超时与远程强杀。
- **异构消息队列中心与可插拔解码管道**：
  - 中心化纯 Go RESP2 Redis 连接池（TLS + ACL `AUTH` + `SELECT`），支持 List / Stream / ZSet / Laravel / BullMQ 实时水位与滑动窗口消费速率；
  - 可插拔 `PayloadDecoder` 串联管道：`base64`、`gzip`/`zlib`（`2 MiB` 防解压炸弹保护）、`json_pretty` 业务键提取、纯 Go 零 RCE 安全 `php_serialize`（自动解包 Laravel `CallQueuedHandler` `data.command` 嵌套序列化对象）；
  - 无损预览、Redis Lua 脚本原子死信单条/批量重推与清理、以及双确认异步队列清空 (`AsyncTask`)。
- **模板化告警中心**：飞书 / 企微 / 钉钉（HMAC-SHA256 加签） / 通用 Webhook / SMTP 邮件五类渠道，支持 AES-256-GCM 静态加密、五类规则（节点离线 / 高负载 / 进程 `FATAL` / Cron 失败 / 队列积压）、`fingerprint` 冷却收敛与维护静默窗。
- **企业安全：RBAC、不可篡改审计、OIDC SSO 与灰度自升级**：
  - 二维权限矩阵（功能权限码 + 节点 `Label Selector` 作用域）+ 只追加安全审计（LCS Unified Diff + 敏感凭据自动脱敏）；
  - 标准 OIDC Discovery + OAuth2 Authorization Code + PKCE (`S256`) 单点登录与群组→RBAC 角色映射；
  - 多架构 Agent 版本仓库（≤ 64MB 流式上传 + SHA-256 + 限时 HMAC 签名下载）与按节点/标签灰度下发 `SELF_UPGRADE`（下载校验 + `--version` 自检 + 原子替换 + `systemd` 无感重启）。

---

## 目录结构

```text
server-center/
├── proto/                  # Protobuf v1 契约与生成代码
├── pkg/
│   ├── crypto/             # AES-256-GCM / SHA-256 / 令牌工具
│   ├── transport/          # TLS/mTLS 与 WebSocket gRPC 隧道适配器
│   ├── procgroup/          # Linux -pgid / Windows JobObject 进程树强杀
│   ├── processdriver/      # ProcessDriver 接口 + supervisor / systemd / mock
│   ├── logtail/            # 三级背压实时日志追踪器
│   ├── decoder/            # PayloadDecoder 链 (base64/gzip/zlib/json/php_serialize)
│   ├── queuedriver/        # QueueDriver 接口 + 纯 Go Redis RESP2/Lua 驱动
│   └── alert/              # 五类模板化告警渠道
├── center/                 # 控制中心 (Gin REST + SSE + gRPC + go:embed SPA)
├── agent/                  # 节点探针 (bbolt + gopsutil + cronrunner + upgrader)
├── web/                    # Vue 3 + TypeScript + Pinia + Naive UI + xterm.js
├── deploy/
│   ├── config/             # center.example.yaml / agent.example.yaml
│   ├── systemd/            # server-center.service / server-agent.service
│   ├── nginx/              # server-center.conf (SSE + WSS + gRPC)
│   └── scripts/            # install-center.sh / install-agent.sh
├── build.ps1               # Windows 11 一键交叉编译脚本
└── Makefile                # Linux / macOS 构建脚本
```

---

## 本地快速启动（Windows 11 / Linux）

### 调试模式启动方式

1. 终端 1：启动 Control Center（后端 API + gRPC + 内置 SQLite）

```bash
go run ./center/cmd/center
```

2. 终端 2：启动 Node Agent（连接本地 Center + 自动启用 MockDriver）

```bash
$env:SC_AGENT_GRPC_ADDR = "127.0.0.1:9090"
$env:SC_AGENT_BOOTSTRAP_TOKEN = "bt_dev_default_token"
go run ./agent/cmd/agent
```

3. 终端 3：启动 Vue 3 Vite 热重载前端

```bash
pnpm --dir web dev
```

### 1. 一键构建（前端内嵌 + 静态交叉编译）

```powershell
# Windows 11 PowerShell：构建前端并输出 Windows + Linux amd64 全静态二进制（CGO_ENABLED=0）
.\build.ps1 -Version v1.0.0 -RunTests
```

或使用 Linux/macOS `Makefile`：

```bash
make all VERSION=v1.0.0
```

编译产物位于 `dist/`：

- `server-center-linux-amd64` / `server-agent-linux-amd64`（零 glibc 依赖，兼容 CentOS 7+ / Ubuntu 20.04+）
- `server-center-windows-amd64.exe` / `server-agent-windows-amd64.exe`

### 2. 本地联调运行

```powershell
# 终端 1：启动控制中心（默认 SQLite ./data/center.db，HTTP :8080，gRPC :9090）
.\dist\server-center-windows-amd64.exe

# 终端 2：启动本地节点探针（Windows 默认自动启用 MockDriver）
$env:SC_BOOTSTRAP_TOKEN = "bt_dev_default_token"
.\dist\server-agent-windows-amd64.exe
```

浏览器访问 `http://127.0.0.1:8080`，默认管理员账号：`admin` / `admin123`。

---

## Linux 生产部署（CentOS / Ubuntu）

### 1. 部署控制中心（Center）

```bash
sudo ./deploy/scripts/install-center.sh \
  --binary ./dist/server-center-linux-amd64 \
  --public-url https://ops.example.com
```

配置反向代理参考 [deploy/nginx/server-center.conf](deploy/nginx/server-center.conf)（已针对 SSE 关闭 `proxy_buffering` 并透传 `/grpc-ws` 与 `/servercenter.v1.`）。

### 2. 接入业务节点（Agent，零入站端口）

```bash
sudo ./deploy/scripts/install-agent.sh \
  --binary ./dist/server-agent-linux-amd64 \
  --grpc-addr ops.example.com:9090 \
  --ws-url wss://ops.example.com/grpc-ws \
  --token bt_xxxxxxxxxxxxxxxx \
  --env prod
```

`server-agent.service` 内置 `KillMode=process` 与 `Restart=always`，保证远程灰度自升级时绝不误杀受管业务进程并在 2 秒内自动以新版本拉起。
