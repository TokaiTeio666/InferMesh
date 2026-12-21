# Changelog

本项目的显著变更记录在此文件中。格式参考 [Keep a Changelog](https://keepachangelog.com/)；版本仍处于早期开发阶段。

## [0.1.0-SNAPSHOT] — 2026-12-22

首个可运行版本：从设计文档落地为可在本机启动、被调用并通过真实 vLLM 验证的分布式推理平台。

### Added

**核心模块**

- `infermesh-common`：共享指标快照、Prometheus 文本解析器（兼容 vLLM 指标名变化）、Worker 注册模型、响应头常量。
- `infermesh-gateway`：
  - OpenAI 兼容入口：`POST /v1/chat/completions`、`POST /v1/completions`、`GET /v1/models`。
  - SSE 流式代理：逐帧透传、客户端取消传播、首个 Token 前故障转移、已输出 Token 后 `stream_interrupted` SSE 错误事件。
  - API Key 认证与 `X-Admin-Key` 保护的管理/诊断接口。
  - Redis Lua 令牌桶限流（按租户，本地降级）。
  - 三种调度策略：Round Robin、Least Loaded、LLM-aware（Filter–Score–Pick，权重可配，运行时热切换）。
  - 直接抓取 Worker `/health` 与 `/metrics`（运行/等待请求、KV Cache、TTFT、TPOT），过期指标降级。
  - Redis ZSET 租约并发预占（requestId 幂等、逐请求 TTL、Lua 原子）、pending 计数与同网关选择锁、Redis 故障本地降级。
  - 自研三态熔断器（CLOSED / OPEN / HALF_OPEN、失败率与慢调用率）。
  - 诊断接口：`/internal/workers`、`/internal/scheduler/status`、`/internal/scheduler/strategy`、`/internal/circuit/reset`。
- `infermesh-control-plane`：
  - PostgreSQL Model Registry（`model`、`model_version`、`deployment`、`worker_instance`）。
  - 管理 API：模型注册/查询/删除、部署、扩缩容、Worker 列表、外部 Worker 注册/删除、部署查询、扩缩容状态与手动评估。
  - 期望状态 Reconciler：创建缺失 Worker、进程死亡自动重启、健康状态同步、`DRAINING` 优雅摘流、状态机。
  - 本地进程编排器：按槽位分配 `19001–19100` 端口并启动/停止 `infermesh-mock-worker` JVM。
  - 内置 Autoscaler：等待队列/KV Cache 阈值扩容、空闲与低 KV 缩容、冷却与 min/max 保护。
  - Redis 注册表差分发布；控制面重启后自动恢复受管 Worker。
  - Dashboard（`/`）：模型部署、实时 Worker 评分/KV/熔断、策略热切换、扩缩容操作。
- `infermesh-mock-worker`：vLLM 兼容 API/SSE 与 Prometheus 指标、并发排队模拟、可配置 TTFT/TPOT、故障注入模式（`ERROR`、`TIMEOUT`、`SLOW`、`NOT_READY`、`FAIL_BEFORE_FIRST_TOKEN`、`FAIL_AFTER_N_TOKENS`）。

**部署与脚本**

- `scripts/`：`build.ps1`、`start-infra.ps1`、`start-local.ps1`、`stop-local.ps1`、`demo.ps1`、`test.ps1`、`verify_platform.py`、`benchmark.py`。
- `deploy/docker/`：gateway / control-plane / mock-worker Dockerfile。
- `deploy/docker-compose.yml`：Redis、PostgreSQL、控制面（容器内运行 Mock Worker）、网关、Prometheus、Grafana。
- `deploy/prometheus/prometheus.yml`、`deploy/grafana/provisioning/datasources/prometheus.yml`。
- `deploy/kubernetes/`：命名空间、演示基础设施、控制面（含 RBAC/Secret）、网关多副本、真实 vLLM GPU Worker 模板及说明。

**测试与实测**

- 单元测试 21 项（common 4、gateway 13、control-plane 4）。
- 端到端验证脚本 56 项检查（`scripts/verify_platform.py`）。
- 调度策略对比（Mock 3 Worker，其中 1 个 +800ms 慢实例）：LLM-aware 平均 TTFT 232.71ms vs Round Robin 370.65ms；吞吐 9.701 vs 7.754 req/s。
- 真实 vLLM 0.35.0 + Qwen2.5-0.5B-Instruct（RTX 4070 Laptop 8GB）单/双副本接入验证与压测；原始结果保存在 `benchmarks/results/`。
- 多网关共享 Redis 租约验证（2 网关、16 并发、2×8 并发上限 Worker，8/8 分布无超卖）。
- Docker Compose 核心服务栈实测（部署 2 副本、流式调用、Dashboard 代理）。

**文档**

- 设计文档 01–12 与术语表。
- [13 · 实现说明与运行指南](docs/13-implementation.md)。
- [14 · API 参考](docs/14-api-reference.md)。
- [15 · 配置参考](docs/15-configuration.md)。
- [16 · 运维手册](docs/16-operations.md)。
- [17 · 架构决策记录（ADR）](docs/17-adr.md)。
- `README.md`、`CONTRIBUTING.md`、`CHANGELOG.md`。

### Known limitations

- Fabric8 Kubernetes 原生模型编排（创建/删除 Deployment、Leader Election）尚未接入；K8s 清单为演示/模板。
- KEDA ScaledObject 运行时集成尚未接入；当前使用内置 Autoscaler。
- Prefix Cache-aware Routing、多租户公平调度、模型灰度、P/D 分离尚未实现。
- 控制面不支持多活；本地编排器 Worker 生命周期与控制面进程半绑定。
- 流式请求未强制总时长超时；仅首 Token 超时与帧间空闲超时。
- Compose 的 Redis/PostgreSQL 为单副本临时数据，仅用于开发。
