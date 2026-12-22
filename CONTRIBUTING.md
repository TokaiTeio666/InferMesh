# 参与开发（Contributing）

感谢参与 InferMesh。本文档说明本地开发、测试、代码约定与提交检查，帮助快速提交高质量变更。

## 开发环境

- JDK 21（脚本会从 `java` 命令自动定位 `JAVA_HOME`）
- Maven 3.9+
- Docker（Redis / PostgreSQL / 可选 vLLM 容器）
- Python 3.10+（端到端验证与压测脚本，仅使用标准库）
- 可选：NVIDIA GPU + NVIDIA Container Toolkit（真实 vLLM）

## 模块职责

| 模块 | 职责 | 关键包 |
| --- | --- | --- |
| `infermesh-common` | 共享 DTO、Prometheus 指标解析、响应头常量 | `io.infermesh.common` |
| `infermesh-gateway` | OpenAI 兼容网关、认证限流、调度、Redis 租约、熔断、SSE 代理 | `io.infermesh.gateway.*` |
| `infermesh-control-plane` | Model Registry、管理 API、Reconciler、Autoscaler、Dashboard | `io.infermesh.control.*` |
| `infermesh-mock-worker` | vLLM 兼容 Mock Worker、故障注入 | `io.infermesh.mock` |
| `scripts/` | 构建、启停、演示、端到端验证、基准测试 | — |
| `deploy/` | Compose、Dockerfile、Prometheus/Grafana、Kubernetes | — |
| `docs/` | 架构、设计、API、配置、运维、实验与 ADR | — |

## 常用命令

```powershell
# 构建 + 单元测试
.\scripts\build.ps1

# 仅构建（跳过测试）
.\scripts\build.ps1 -SkipTests

# 仅单元测试
.\scripts\test.ps1 -NoE2E

# 启动本机平台
.\scripts\start-local.ps1

# 重启应用（保留 Redis/Postgres）
.\scripts\start-local.ps1 -Restart

# 端到端验证（需平台已启动）
python .\scripts\verify_platform.py

# 压测：调度策略对比（自动部署 3 个 Mock Worker，其中一个注入慢延迟）
python .\scripts\benchmark.py --prepare --model bench-qwen-7b --replicas 3 `
  --requests 48 --concurrency 8 --max-tokens 32 --slow-worker-index 2 --slow-delay-ms 800

# 压测：多并发档位真实负载（持久连接、固定 Token 数、可指定网关实例与策略）
python .\scripts\loadtest.py --model qwen-real --concurrencies 1,4,8,16,24 `
  --requests 24 --max-tokens 64 --include-usage --ignore-eos --label my-loadtest

# V2 优先级隔离场景（P3 饱和背景 + P0 探测；需先部署测试模型）
python .\scripts\v2_scenarios.py --model v2-bench --background 8 --duration 12

# 停止
.\scripts\stop-local.ps1 -AppsOnly
```

也可以直接使用 Maven：

```powershell
$env:JAVA_HOME = (Split-Path (Split-Path (Get-Command java).Source -Parent) -Parent)
mvn -pl infermesh-gateway -am test
mvn -pl infermesh-control-plane -am test
```

## 代码约定

- **Java 21**：优先使用 `record` 表达不可变 DTO / 配置快照；构造器注入，不用字段注入。
- **网关线程模型**：WebFlux 请求路径上禁止阻塞调用（`block()`、同步 JDBC、阻塞 HTTP）。确需阻塞的周期任务放在调度线程或 `Schedulers.boundedElastic()`。
- **状态变更**：跨网关共享状态放 Redis 并使用 Lua 保证原子性；同进程热路径可用 `ConcurrentHashMap` + 明确的并发控制（如 `SchedulerService` 的短选择锁）。
- **错误格式**：网关错误保持 OpenAI 风格 `{"error":{...}}`；控制面错误保持统一信封与稳定 `code`。
- **指标命名**：平台自定义指标使用 `infermesh_` 前缀；Worker 指标对齐 vLLM 的 `vllm:*` 名称。
- **配置**：新增配置项写入 `application.yml` 并给出默认值、在 `*Properties` 中添加 getter/setter，同步更新 [15 · 配置参考](docs/15-configuration.md)。
- **日志**：不记录 Prompt / 输出内容；使用 `requestId`、`workerId` 关联排障。
- **密钥**：不要提交真实密钥或本地覆盖配置；`.gitignore` 已忽略 `.env.local`、`application-local.yml` 等。
- **注释**：只在解释"为什么"或非直观约束时写注释，避免复述代码。

## 新增功能检查清单

### 新增调度策略

1. 在 `SchedulingStrategy` 增加枚举值与解析别名。
2. 在 `SchedulerService` 的评估/排序逻辑中实现新策略，并决定是否需要额外 Filter 条件。
3. 在 `GatewayController` 的 `availableStrategies` 与 [14 · API 参考](docs/14-api-reference.md) 中补充文档。
4. 在 `SchedulerServiceTest` 增加确定性用例（含预占冲突、过期指标等边界）。
5. 如可用于实验，更新 `scripts/benchmark.py` 与 [09 · 测试与性能实验](docs/09-testing.md)。

### 修改网关 / 调度器

- 单元测试至少覆盖：候选过滤、评分、预占冲突重试、重试边界。
- 运行 `python scripts/verify_platform.py`，确认 68 项端到端检查仍通过。
- 涉及调度权重、公平性或准入行为时，运行 `scripts/loadtest.py` 与/或 `scripts/benchmark.py` 做前后 A/B，并将原始 JSON 结果保存到 `benchmarks/results/`。
- 涉及流式行为时，确认：
  - 首个 Token 前失败可故障转移且不提前提交响应头；
  - 已输出 Token 后失败只发送 `stream_interrupted` 事件、不发送 `[DONE]`；
  - 所有路径（成功/异常/取消）都释放租约；
  - 客户端取消能传播到上游并释放并发槽位。

### 修改控制面

- 数据库变更必须向后兼容，`schema.sql` 使用 `IF NOT EXISTS`（当前无迁移工具）。
- 涉及 Reconciler 时，考虑：扩容、缩容、进程死亡重启、External Worker、控制面重启恢复、端口复用。
- 涉及 Autoscaler 时，更新 `AutoscalerTest` 并验证冷却/边界/收敛保护。
- 管理 API 改动同步更新 [14 · API 参考](docs/14-api-reference.md) 与 Dashboard（如需要）。

### 修改 Mock Worker

- 保持 OpenAI API 与 `/metrics` 兼容性；新增故障模式需更新 `FaultMode`、`FaultRequest`、文档与 `scripts/verify_platform.py`（若纳入验证）。
- 确认并发信号量在所有路径（成功、错误、取消）都释放。

### 修改部署

- `deploy/docker-compose.yml` 改动后运行 `docker compose -f deploy/docker-compose.yml config -q`。
- 修改镜像/端口/环境变量后同步更新 [15 · 配置参考](docs/15-configuration.md) 与 [16 · 运维手册](docs/16-operations.md)。
- Kubernetes 清单改动后至少做 YAML 语法与 `kubectl apply --dry-run=client` 校验（如本地有 kubectl）。

## 提交前检查

- [ ] `.\scripts\build.ps1`（含单元测试）通过
- [ ] 平台启动后 `python .\scripts\verify_platform.py` 通过
- [ ] 新增/变更的配置、API、行为已更新对应文档（通常在 `docs/13`、`14`、`15`、`16` 中）
- [ ] 没有提交 `target/`、`.run/`、`logs/`、临时文件或真实密钥
- [ ] 文档内部链接有效（相对路径与锚点）

## 提交信息建议

使用简洁的祈使句说明变更目的，例如：

```text
gateway: retry pre-first-token failures on another worker
control-plane: reset worker start time on restart
docs: add API reference and operations runbook
```

如果使用多行提交信息，可在正文说明影响范围、配置变化与验证命令。

## 文档地图

| 想了解 | 阅读 |
| --- | --- |
| 项目定位与概念 | [01 · 项目概述](docs/01-overview.md)、[02 · 系统架构](docs/02-architecture.md) |
| 调度算法 | [03 · 请求调度器设计](docs/03-scheduler.md) |
| 实例管理与扩缩容 | [04 · 模型实例管理](docs/04-instance-management.md)、[05 · 自动扩缩容](docs/05-autoscaling.md) |
| 故障处理 | [06 · 故障处理与高可用](docs/06-fault-tolerance.md) |
| 当前实现与运行 | [13 · 实现说明与运行指南](docs/13-implementation.md) |
| 接口与配置 | [14 · API 参考](docs/14-api-reference.md)、[15 · 配置参考](docs/15-configuration.md) |
| 运维与排障 | [16 · 运维手册](docs/16-operations.md) |
| 关键架构取舍 | [17 · 架构决策记录](docs/17-adr.md) |
| 测试与实验 | [09 · 测试与性能实验](docs/09-testing.md) |

