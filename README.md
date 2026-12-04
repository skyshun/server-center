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
├── go.mod                                            # 根 Go Module（module server-center, go 1.24.0）
├── go.sum                                            # Go 依赖完整性校验锁文件
├── package.json                                      # 根 Monorepo 工程脚本（lint / format / typecheck / release）
├── pnpm-workspace.yaml                               # pnpm Workspace 定义（管理根工具链与 web/ 子工程）
├── pnpm-lock.yaml                                    # 前端与工程工具链依赖锁文件
├── Makefile                                          # Linux/macOS 构建、测试、前端打包与 CGO_ENABLED=0 交叉编译入口
├── build.ps1                                         # Windows 11 全栈构建、单测校验与 Windows/Linux 交叉编译脚本
├── README.md                                         # 项目全景能力、完整目录架构、本地联调与生产部署指引
├── .env.example                                      # 本地开发与部署环境变量示例模板
├── .editorconfig                                     # 跨 IDE 缩进、换行符与字符集统一规范
├── .gitattributes                                    # Git 行尾（LF/CRLF）与二进制文件属性规则
├── .gitignore                                        # Git 忽略规则（dist/、data/、node_modules/ 等）
├── .golangci.yml                                     # Go 静态分析与代码规范配置（golangci-lint）
├── .prettierrc.json                                  # Prettier 统一格式化规则
├── .prettierignore                                   # Prettier 忽略列表
├── .versionrc.json                                   # commit-and-tag-version 自动语义化版本与 Changelog 配置
├── commitlint.config.mjs                             # Conventional Commits 提交信息规范校验
├── lint-staged.config.mjs                            # Git 暂存区增量 Lint 与格式化规则
│
├── .github/                                          # [CI/CD 自动化流水线]
│   └── workflows/
│       ├── ci.yml                                    # PR/Push 自动执行 Web Lint/Typecheck/Build 与 Go Lint/Test
│       └── release.yml                               # Tag (v*.*.*) 触发多平台静态二进制构建与 GitHub Release 发布
│
├── .husky/                                           # [本地 Git Hooks 门禁]
│   ├── commit-msg                                    # 提交前校验 Conventional Commits 规范
│   ├── pre-commit                                    # 提交前触发 lint-staged 增量检查与格式化
│   └── pre-push                                      # 推送前执行静态检查与关键校验
│
├── scripts/                                          # [工程辅助脚本]
│   └── lint-go.mjs                                   # 跨平台自动定位 GOPATH/bin 下 golangci-lint 的封装执行器
│
├── proto/                                            # [协议层] 端到端强类型通信契约（单一真相源）
│   ├── buf.yaml                                      # Buf 模块定义与 Protobuf Lint 规则
│   ├── buf.gen.yaml                                  # Buf Go / gRPC 桩代码生成配置
│   ├── servercenter/
│   │   └── v1/
│   │       ├── common.proto                          # 通用枚举、主机画像、系统指标、进程/Cron/日志/升级公共模型
│   │       ├── control.proto                         # NodeControlService（RegisterNode + 双向 ControlStream：心跳/指令/Cron快照/自升级）
│   │       └── telemetry.proto                       # NodeTelemetryService（ReportMetrics / PushLogStream / SyncOfflineCronRuns）
│   └── gen/
│       └── go/
│           └── servercenter/v1/                      # 预生成的 Go Protobuf & gRPC 桩代码（免本地安装 protoc）
│               ├── common.pb.go
│               ├── control.pb.go
│               ├── control_grpc.pb.go
│               ├── telemetry.pb.go
│               └── telemetry_grpc.pb.go
│
├── pkg/                                              # [公共抽象与驱动层] 纯 Go 无业务状态驱动库（CGO_ENABLED=0 兼容）
│   ├── version/
│   │   └── version.go                                # 编译期 ldflags 注入 Version / GitCommit / BuildTime 信息
│   ├── envfile/
│   │   ├── envfile.go                                # 轻量 .env 解析器（仅补齐未设置的环境变量，缺失静默忽略）
│   │   └── envfile_test.go
│   ├── crypto/
│   │   ├── crypto.go                                 # AES-256-GCM 敏感凭据加解密、SHA-256 流式校验、HMAC 签名与令牌生成
│   │   └── crypto_test.go
│   ├── transport/
│   │   ├── tls.go                                    # Center/Agent TLS 与 mTLS 双向证书配置构建器
│   │   ├── wsconn.go                                 # gRPC over WebSocket (/grpc-ws) 二进制帧降级 net.Conn 适配器
│   │   └── transport_test.go
│   ├── procgroup/                                    # 跨平台进程组创建与整棵子进程树强杀
│   │   ├── procgroup.go                              # 统一命令执行与超时/取消控制 Runner 接口
│   │   ├── procgroup_unix.go                         # //go:build !windows -> Setpgid: true + Kill(-pgid, SIGKILL)
│   │   ├── procgroup_windows.go                      # //go:build windows  -> Windows JobObject / 进程树强杀适配
│   │   └── procgroup_test.go
│   ├── processdriver/                                # 常驻进程管控统一抽象与多引擎驱动
│   │   ├── driver.go                                 # ProcessDriver 接口、标准进程状态机 DTO 与错误定义
│   │   ├── config.go                                 # 防目录穿越/符号链接逃逸校验（.conf/.ini）与原子配置落盘
│   │   ├── config_test.go
│   │   ├── supervisor/                               # Supervisor 零端口驱动
│   │   │   ├── driver.go                             # SupervisorDriver 实现（启停重启、分组操作、配置下发与 reload）
│   │   │   ├── xmlrpc.go                             # 纯 Go Unix Domain Socket XML-RPC 客户端
│   │   │   ├── supervisor_test.go
│   │   │   └── xmlrpc_test.go
│   │   ├── systemd/                                  # Linux systemd 驱动
│   │   │   ├── driver.go                             # SystemdDriver（LC_ALL=C 多语言解析、核心 OS/平台服务硬保护、unit 校验与失败自动回滚）
│   │   │   └── driver_test.go
│   │   └── mock/                                     # 本地开发与自动化测试沙箱驱动
│   │       ├── driver.go                             # MockDriver（Windows 免依赖联调与模拟进程日志输出）
│   │       └── mock_test.go
│   ├── logtail/                                      # 实时日志追踪器与三级背压批处理管道
│   │   ├── config.go                                 # 背压阈值与生命周期常量（16KB 单行 / 100ms|32KB 封包 / 128 批缓冲 / 30m 空闲回收）
│   │   ├── ring.go                                   # 有界非阻塞 FIFO 环形缓冲（满时淘汰最旧批次并精确累计 dropped_lines）
│   │   ├── tailer.go                                 # LogTailer 核心循环（历史尾部读取、截断/轮转检测、批聚合推送）
│   │   ├── open_unix.go                              # //go:build !windows -> 基于 dev/inode 检测 logrotate 轮转与 copytruncate
│   │   ├── open_windows.go                           # //go:build windows  -> Windows 文件共享打开、偏移与截断轮询适配
│   │   └── tailer_test.go
│   ├── queuedriver/                                  # 消息队列中心化监控、预览与死信操作抽象
│   │   ├── driver.go                                 # QueueDriver 接口、队列类型/统计/消息 DTO 与 SSH 隧道配置模型
│   │   └── redis/                                    # 纯 Go Redis 队列驱动（支持 List / Stream / ZSet / Laravel / BullMQ）
│   │       ├── driver.go                             # 水位扫描、60s 滑动窗口消费速率、无损 Peek、Lua 原子 DLQ 重推/删除与 Purge
│   │       ├── pool.go                               # 中心化 Redis 连接池（TLS + ACL AUTH + SELECT + 复用健康检查）
│   │       ├── resp.go                               # 零第三方依赖纯 Go RESP2 协议编解码器
│   │       ├── ssh.go                                # 懒连接自重连 SSH 跳板机隧道（通过堡垒机安全穿透私网 Redis）
│   │       ├── redis_test.go
│   │       └── ssh_test.go
│   ├── decoder/                                      # 异构队列消息体可插拔链式解码管道
│   │   ├── pipeline.go                               # PayloadDecoder 接口、编解码注册表与链式执行管道
│   │   ├── base64_codec.go                           # Base64 编解码器
│   │   ├── gzip_codec.go                             # Gzip / Zlib 解压器（内置 2 MiB 解压上限防炸弹保护）
│   │   ├── json_codec.go                             # JSON 美化校验与业务主键提取器
│   │   ├── php_serialize.go                          # 纯 Go 零 RCE 安全 PHP serialize() 解析器（自动解包 Laravel CallQueuedHandler）
│   │   └── decoder_test.go
│   └── alert/                                        # 多渠道模板化告警分发引擎
│       ├── channel.go                                # AlertChannel 统一接口与五类渠道实现（飞书/企微/钉钉加签/通用 Webhook/SMTP TLS）
│       └── channel_test.go
│
├── center/                                           # [控制中心] 系统大脑与唯一状态真相源
│   ├── cmd/
│   │   └── center/
│   │       └── main.go                               # Center 启动入口（装配 Store/Auth/Session/Scheduler/Queue/Alert/Release/gRPC/HTTP 与优雅退出）
│   ├── ui/                                           # 前端单二进制内嵌桥接层
│   │   ├── embed.go                                  # //go:embed all:dist 静态资源服务与 Vue Router SPA History Fallback
│   │   ├── embed_test.go
│   │   └── dist/                                     # Vite 构建输出目录（含 .gitkeep / index.html / assets/）
│   └── internal/
│       ├── config/
│       │   └── config.go                             # YAML + 环境变量（含 .env）多源配置加载、默认值与合法性校验
│       ├── model/
│       │   └── models.go                             # GORM v2 领域实体（Node/Token/Process/AsyncTask/User/Role/Audit/Cron/Alert/Queue/Release）
│       ├── store/
│       │   ├── store.go                              # SQLite (纯 Go glebarez/sqlite) / MySQL / PostgreSQL 初始化、AutoMigrate 与全量仓储方法
│       │   └── store_test.go
│       ├── auth/
│       │   ├── jwt.go                                # 本地账号密码校验、JWT 签发/解析与 Bootstrap Token 鉴权
│       │   ├── oidc.go                               # 标准 OIDC Discovery + OAuth2 Authorization Code + PKCE (S256) 与群组角色映射
│       │   └── oidc_test.go
│       ├── rbac/
│       │   ├── rbac.go                               # 二维权限矩阵（功能权限码 + 节点 Label Selector 作用域过滤与通配校验）
│       │   └── rbac_test.go
│       ├── audit/
│       │   ├── audit.go                              # 只追加不可篡改审计日志服务、LCS Unified Diff、敏感脱敏与无截断流式中间件
│       │   └── audit_test.go
│       ├── session/
│       │   └── manager.go                            # 在线 Agent 会话注册表、心跳超时巡检、同步/异步指令派发与 AsyncTask 状态跟踪
│       ├── scheduler/
│       │   ├── scheduler.go                          # 分布式 Cron 编排器（版本推进、SPECIFIED/BROADCAST/RANDOM 选点、下发与补跑/强杀）
│       │   └── scheduler_test.go
│       ├── logbroker/
│       │   ├── broker.go                             # 多端实时日志订阅引用计数、会话复用与按需向 Agent 启停 LogTailer
│       │   └── broker_test.go
│       ├── eventhub/
│       │   └── hub.go                                # 全局 SSE 多路复用推送中心（节点状态/实时指标/异步任务进度/日志帧/告警事件）
│       ├── queue/
│       │   ├── manager.go                            # 队列连接池生命周期托管、凭据加密存储、解码链预览与异步清空/死信重推编排
│       │   └── manager_test.go
│       ├── alertengine/
│       │   ├── engine.go                             # 定时规则巡检（离线/负载/FATAL/Cron/积压）、指纹冷却收敛、静默窗判定与重试分发
│       │   └── engine_test.go
│       ├── release/
│       │   ├── manager.go                            # Agent 多架构二进制仓库（≤64MB 流式存储 + SHA-256 + 限时 HMAC 下载）与灰度升级编排
│       │   └── manager_test.go
│       ├── grpcserver/
│       │   └── server.go                             # NodeControlService & NodeTelemetryService gRPC 服务端实现（含凭证校验与流生命周期）
│       └── httpapi/                                  # Gin HTTP API 网关、鉴权/审计中间件与模块化控制器
│           ├── router.go                             # 路由总装（/healthz、/grpc-ws、/api/v1/*、节点/进程/任务/日志/SSE 控制器与 SPA 托管）
│           ├── process_guard.go                      # 进程操作网关安全护栏（systemd 名称归一化与系统/平台核心服务硬保护）
│           ├── process_guard_test.go                 # 进程安全护栏单元测试
│           ├── oidc.go                               # OIDC 公开配置、登录跳转与回调换签 JWT 控制器
│           ├── cron.go                               # Cron 作业 CRUD、启停、手动补跑、运行历史查询与远程强杀控制器
│           ├── queues.go                             # 队列连接/解码管道 CRUD、连通测试、水位统计、消息预览、DLQ 重推/删除与 Purge 控制器
│           ├── alerts.go                             # 告警渠道、告警规则、静默窗与告警事件流水/解决控制器
│           ├── releases.go                           # Agent 版本上传、列表/删除、HMAC 签名包下载与按节点/标签灰度发布控制器
│           ├── rbac_audit.go                         # RBAC 权限拦截中间件、节点作用域校验、角色/用户管理与审计日志 Diff 查询控制器
│           ├── integration_test.go                   # 端到端 HTTP + gRPC 集成测试
│           ├── queues_test.go                        # 队列 API 与解码链路测试
│           └── releases_oidc_test.go                 # 灰度发布大包上传/签名下载与 OIDC PKCE 登录流程测试
│
├── agent/                                            # [节点探针] 轻量零入站端口宿主机执行端（常驻内存 <= 25MB）
│   ├── cmd/
│   │   └── agent/
│   │       └── main.go                               # Agent 启动入口（--version 自检、配置与驱动装配、优雅退出与自升级退出码处理）
│   └── internal/
│       ├── config/
│       │   └── config.go                             # 启动参数、YAML、环境变量与本地数据目录初始化
│       ├── boltstore/
│       │   ├── store.go                              # bbolt 嵌入式 KV 存储（节点凭证、Cron 离线快照、待补传运行记录、幂等键）
│       │   └── store_test.go
│       ├── client/
│       │   ├── client.go                             # 反向长连接守护（直连 gRPC + WSS 自动降级、RegisterNode + Control/Telemetry 双通道）
│       │   ├── backoff.go                            # 带 ±20% 抖动的指数退避重连算法（1s -> 60s，稳态 30s 自动复位）
│       │   └── client_test.go
│       ├── collector/
│       │   ├── collector.go                          # gopsutil/v4 主机画像与 CPU/内存/磁盘/网络/负载轻量采集器
│       │   └── collector_test.go
│       ├── procmgr/
│       │   ├── manager.go                            # ProcessDriver 路由调度器（Supervisor/Systemd/Mock 指令执行、状态同步与配置下发）
│       │   └── manager_test.go
│       ├── cronrunner/
│       │   ├── runner.go                             # robfig/cron/v3 离线自治调度引擎、SKIP/PARALLEL/REPLACE 并发控制、进程组强杀与断点补传
│       │   ├── http_exec.go                          # HTTP 类型 Cron 作业执行器（支持自定义 Method/Headers/Body 与响应摘要捕获）
│       │   ├── runner_test.go
│       │   └── http_exec_test.go
│       ├── logmgr/
│       │   ├── manager.go                            # 活跃 LogTailer 会话生命周期管理器与 Telemetry PushLogStream 桥接
│       │   └── manager_test.go
│       └── upgrader/
│           ├── upgrader.go                           # 灰度自升级执行器（流式下载、SHA-256 校验、--version 预检、原子替换与 systemd 重启）
│           └── upgrader_test.go
│
├── web/                                              # [前端控制台] Vue 3 + TypeScript + Vite 6 + Pinia + Naive UI
│   ├── package.json                                  # 前端依赖与构建/类型检查/Lint 脚本
│   ├── tsconfig.json                                 # TypeScript 严格编译配置
│   ├── vite.config.ts                                # Vite 配置（开发代理 /api & /grpc-ws，构建输出至 ../center/ui/dist）
│   ├── eslint.config.mjs                             # ESLint 9 Flat Config（Vue 3 + TypeScript + Prettier）
│   ├── index.html                                    # SPA HTML 入口
│   ├── public/
│   │   ├── .gitkeep                                  # 公共静态资源占位
│   │   ├── favicon.svg                               # 矢量品牌 Favicon（复用 Server Center 脉冲波形图标）
│   │   └── favicon.ico                               # 多尺寸抗锯齿 ICO 图标（16/32/48px）
│   └── src/
│       ├── main.ts                                   # Vue 应用初始化（Pinia / Router / Naive UI 全局挂载）
│       ├── App.vue                                   # 应用主框架、深色运维主题 (darkTheme)、全局导航与 SSE 生命周期绑定
│       ├── env.d.ts                                  # Vite / Vue 类型声明
│       ├── styles/
│       │   └── main.css                              # 全局样式、滚动条与运维终端布局定制
│       ├── api/
│       │   └── client.ts                             # Axios 拦截器、Token 续期/401 处理与全业务域强类型 REST API 封装
│       ├── composables/
│       │   └── useRealtimeStream.ts                  # 全局唯一 SSE 长连接复用器（指数退避重连与多事件订阅分发）
│       ├── router/
│       │   └── index.ts                              # 路由表、登录态/RBAC 权限守卫与 OIDC 回调处理
│       ├── stores/                                   # Pinia 全局状态库
│       │   ├── auth.ts                               # 登录态、当前用户信息、权限码校验与 OIDC 状态
│       │   ├── nodes.ts                              # 节点实时列表、在线状态、主机指标快照与增量 SSE 同步
│       │   └── tasks.ts                              # 全局异步任务队列、实时进度追踪与抽屉联动状态
│       ├── components/                               # 跨页面高复用运维组件
│       │   ├── LogTerminal.vue                       # 基于 @xterm/xterm + FitAddon 的 60fps 实时日志终端（搜索/暂停/清屏/丢弃提示）
│       │   ├── DiffViewer.vue                        # 审计日志与配置变更 Unified Diff 高亮对比视图
│       │   └── AsyncTaskDrawer.vue                   # 全局异步指令实时执行进度抽屉（支持多节点明细查看）
│       └── views/                                    # 9 大核心业务视图
│           ├── LoginView.vue                         # 本地账号登录与 OIDC 单点登录入口
│           ├── DashboardView.vue                     # 全局运营大盘（节点存活率、集群水位、异常进程、队列积压与近期告警）
│           ├── NodesView.vue                         # 节点管理、标签编辑、实时资源监控与 Agent 一键接入脚本生成
│           ├── ProcessesView.vue                     # Supervisor/Systemd/Mock 进程管控（系统服务保护/二次确认/配置托管与实时日志终端）
│           ├── CronJobsView.vue                      # 秒级 Shell/HTTP Cron 编排、路由策略、手动补跑、强杀与执行历史明细
│           ├── QueuesView.vue                        # 队列连接（含 SSH 隧道）、解码链配置预览、积压速率大盘、DLQ 重推与清空
│           ├── AlertsView.vue                        # 五类告警渠道、规则策略、维护静默窗与告警事件处理流水
│           ├── ReleasesView.vue                      # 多架构 Agent 二进制版本上传管理与按节点/标签灰度自升级控制台
│           └── AuditRbacView.vue                     # 角色权限矩阵、用户授权管理与全量操作审计（含 Diff 弹窗）
│
├── deploy/                                           # [部署与运维套件] Linux 生产环境标准化交付物
│   ├── config/
│   │   ├── center.example.yaml                       # Center 生产配置模板（DB / HTTP / gRPC / TLS / OIDC / 存储路径）
│   │   └── agent.example.yaml                        # Agent 生产配置模板（连接地址 / WSS 降级 / 驱动选择 / bbolt 路径）
│   ├── systemd/
│   │   ├── server-center.service                     # Center systemd 守护服务单元
│   │   └── server-agent.service                      # Agent systemd 守护单元（KillMode=process + Restart=always 支持无感自升级）
│   ├── nginx/
│   │   └── server-center.conf                        # Nginx 反向代理模板（关闭 SSE 缓冲、透传 /grpc-ws 与 gRPC HTTP/2）
│   └── scripts/
│       ├── install-center.sh                         # CentOS / Ubuntu 一键安装部署与初始化 Center 脚本
│       └── install-agent.sh                          # 业务节点零入站端口一键注册安装脚本（自动适配 CentOS 7 / Ubuntu systemd 与 Supervisor）
│
├── data/                                             # [运行期数据目录 · Git 忽略] 本地调试默认 SQLite (center.db) / bbolt / 上传包存储
└── dist/                                             # [构建产物目录 · Git 忽略] build.ps1 / Makefile 输出的多平台静态二进制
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
.\build.ps1 -Version v1.0.0 -RunTests # 全量发布
.\build.ps1 -SkipWeb # 只改了后端 Go 代码（未动 web/）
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
sha256sum -c ./dist/server-center-linux-amd64.sha256
sudo ./deploy/scripts/install-center.sh \
  --binary ./dist/server-center-linux-amd64 \
  --public-url https://ops.example.com
```

脚本会自动完成:

1. 创建低权限系统账号 servercenter 及目录 /opt/server-center/{bin,data,releases}、/etc/server-center/。
2. 自动生成随机高强度 SC_MASTER_KEY 和 SC_JWT_SECRET 写入 /etc/server-center/center.env（权限 0600）。
3. 拷贝配置模板至 /etc/server-center/center.yaml，默认开箱使用纯 Go SQLite（/opt/server-center/data/center.db）。
4. 注册并启动 systemd 服务 server-center（开机自启）。
   生产安全与配置必查项（编辑 /etc/server-center/center.yaml 后执行 sudo systemctl restart server-center）：

- 修改默认管理员密码与初始 Token：模板中默认为 admin / ChangeMe123! 及 bt_replace_with_initial_token，首次上线务必修改或在控制台登录后立即改密并轮换接入令牌。
- 数据库选型：中小规模直接用内置 SQLite 即可；若需高可用/外部库，可将 database.driver 改为 mysql 或 postgres 并填写 dsn。

配置反向代理参考 [deploy/nginx/server-center.conf](deploy/nginx/server-center.conf)（已针对 SSE 关闭 `proxy_buffering` 并透传 `/grpc-ws` 与 `/servercenter.v1.`）。

### 2. 接入业务节点（Agent，零入站端口，支持多台业务服务器接入节点）

```bash
# token 获取：先登录管理后台 → 进入 节点资产 → 打开接入向导，生成一个 Bootstrap Token（例如 bt_xxxxxxxx）
sudo ./deploy/scripts/install-agent.sh \
  --binary ./dist/server-agent-linux-amd64 \
  --grpc-addr ops.example.com:9090 \
  --ws-url wss://ops.example.com/grpc-ws \
  --token bt_xxxxxxxxxxxxxxxx \
  --env prod
```

### 3. 控制中心健康检查与运行日志

```bash
curl -s http://127.0.0.1:8080/healthz
sudo systemctl status server-center
sudo journalctl -u server-center -f
```

### 4. 业务节点 Agent 日志与常驻内存检查（预期 <= 25~30MB）

```bash
sudo systemctl status server-agent
sudo journalctl -u server-agent -f
ps -o pid,rss,vsz,comm -C server-agent
```

`server-agent.service` 内置 `KillMode=process` 与 `Restart=always`，保证远程灰度自升级时绝不误杀受管业务进程并在 2 秒内自动以新版本拉起。

---

## 线上迭代升级与回滚指引

由于前端 SPA 已通过 `go:embed` 内嵌至控制中心单二进制，且后端启动时自动执行 GORM `AutoMigrate`（向后兼容自动补齐新表/新字段），后续版本迭代无需重跑安装脚本，也不会影响既有配置（`/etc/server-center/`）与数据（`/opt/server-center/data/`）。

### 1. 控制中心（`server-center`）标准升级步骤

#### ① 本地编译最新产物

```powershell
# 改动了前端（web/）或全量发布（含单测校验）
.\build.ps1 -RunTests

# 仅改动了后端 Go 代码（未动 web/），跳过前端构建加速
.\build.ps1 -SkipWeb
```

> 若线上存在 ARM64 服务器，追加 `-IncludeArm64` 参数即可同步生成 `*-linux-arm64`。

#### ② 仅上传 1 个二进制文件到控制中心 `/tmp`

> 先上传到 `/tmp` 而非直接覆盖运行中的 `/opt/server-center/bin/server-center`，可避免 Linux 报 `Text file busy` 错误。

```powershell
scp .\dist\server-center-linux-amd64 root@<CENTER_IP>:/tmp/server-center-linux-amd64
```

#### ③ 备份、原子替换并重启服务

登录控制中心服务器执行：

```bash
# 1. 备份当前版本二进制（用于异常秒级回滚）
sudo cp /opt/server-center/bin/server-center /opt/server-center/bin/server-center.bak

# 2. （若本次改动涉及数据库模型 center/internal/model，建议顺手备份 SQLite）
sudo cp /opt/server-center/data/center.db /opt/server-center/data/center.db.bak.$(date +%F_%H%M)

# 3. 原子替换二进制并保持正确属主与可执行权限
sudo install -m 0755 -o servercenter -g servercenter /tmp/server-center-linux-amd64 /opt/server-center/bin/server-center

# 4. 重启控制中心（在线的 Agent 会在 1~2 秒内自动重连恢复，业务不受影响）
sudo systemctl restart server-center
```

#### ④ 升级后验收

```bash
curl -s http://127.0.0.1:8080/healthz
sudo systemctl status server-center
sudo journalctl -u server-center -n 50 --no-pager
```

> 若本次包含前端页面或静态资源（如 `favicon`）改动，浏览器按 `Ctrl + F5` 强刷缓存即可看到最新效果。

### 2. 控制中心快速回滚

如新版本出现异常，可立即切回上一个二进制版本（如有表结构不兼容变更，一并恢复对应数据库备份）：

```bash
sudo install -m 0755 -o servercenter -g servercenter /opt/server-center/bin/server-center.bak /opt/server-center/bin/server-center
sudo systemctl restart server-center
```

### 3. 业务节点（`server-agent`）灰度自升级

如果版本迭代涉及 `agent/` 或 `proto/` 协议变更，**无需逐台 SSH 登录业务服务器手动替换**：

1. **先升级控制中心（`server-center`）**，确保服务端兼容新协议。
2. 登录管理后台 → 进入 **「灰度版本发布（Releases）」** 页面。
3. 上传最新编译的 `dist/server-agent-linux-amd64`（可选同时上传 `linux-arm64`），填写版本号与变更说明。
4. 按节点或标签（如先 `env=staging`，验证无误再 `env=prod`）下发灰度自升级任务；Agent 会自动完成签名下载 → SHA-256 校验 → `--version` 自检 → 原子替换 → `systemd` 无感重启，不中断受管业务进程。

### 4. 按改动范围的升级检查清单

| 本次改动范围                                      | 本地编译方式            | 线上需要更新的对象                                    | 额外注意事项                                            |
| ------------------------------------------------- | ----------------------- | ----------------------------------------------------- | ------------------------------------------------------- |
| 仅改前端（`web/`）                                | `.\build.ps1`           | 仅替换 `server-center` 二进制                         | Agent 无需变动；浏览器 `Ctrl + F5` 强刷                 |
| 仅改控制中心后端（`center/`）                     | `.\build.ps1 -SkipWeb`  | 仅替换 `server-center` 二进制                         | Agent 无需变动                                          |
| 改动数据模型（`center/internal/model`）           | `.\build.ps1 -RunTests` | 替换 `server-center` 二进制                           | 重启前先备份 `center.db`（或导出 MySQL/PG）             |
| 新增配置项（`deploy/config/center.example.yaml`） | 按需编译                | 替换 `server-center` 二进制                           | 对照 `/etc/server-center/center.yaml` 按需补充新字段    |
| 改动探针或协议（`agent/`、`proto/`）              | `.\build.ps1 -RunTests` | 先替换 `server-center`，再后台灰度推送 `server-agent` | 通过控制台「灰度版本发布」一键滚动升级，无需 SSH 业务机 |
