# Changelog

本项目的显著变更记录在此文件中。格式参考 [Keep a Changelog](https://keepachangelog.com/)；版本仍处于早期开发阶段。

## [V2] — 分布式请求调度实现（2026-12-23）

### Added

- 请求优先级：P0–P3、租户策略（`max-inflight` / `default-priority` / `allowed-priorities`）、`X-InferMesh-Priority`（支持别名与越权回退）、`AdmissionContext` 贯穿调度/租约/代理。
- 全局动态等待队列（Redis，单主）：每模型优先级 ZSET + 租户 ZSET + expiry 索引 + meta；Leader CAS 选主 Dispatcher；Aging 防饥饿（不授 headroom）；受控 lookahead + 租户轮转；队列满/超时/取消/过期清理；队列指标。
- 分层并发限制：租户 → 模型 → Worker 租约在一个 Lua 中原子获取；P0/P1 headroom；租约周期续租；本地分层回退；`InflightInspector` 保持兼容 V1 Worker 租约键。
- L0–L3 降级阶梯（L1 拒 P3、L2 拒 P2/P3、L3 仅 P0）、迟滞、手动覆盖 TTL、`GET /internal/degradation`、`POST /internal/degradation/override`、`POST /internal/degradation/clear`、`degraded_l*` 错误码与指标。
- 标签感知 Prometheus 解析、MetricState（OK/MISSING/PARSE_ERROR）、原始 `_sum/_count` 保留；`WorkerEwmaTracker` 直方图增量 EWMA（处理重启/零样本）；共享 EWMA Hash 尽力写入。
- 陈旧/缺失指标惩罚；候选耗尽语义修复（`max-pick-attempts<=0` 遍历全部候选）。
- 非重试 4xx 熔断中性结果；`X-InferMesh-Priority` + 服务端内部 ULID 风格 requestId（客户端 ID 仅追踪）。
- `scripts/v2_scenarios.py`（优先级隔离场景）；`verify_platform.py` 新增降级/优先级队列检查（58 → 68 项）；gateway 单测增至 27 项（总 37 项）。

### Changed

- 默认 `scheduler.max-pick-attempts` 由 3 改为 0（尝试全部合格候选）。
- 新增 `limits` / `queue` / `degradation` 配置组与 `metrics.ewma-alpha` / `metrics.stale-penalty`。
- 队列开启时容量等待升级为分布式优先队列；队列关闭自动回退 `proxy.capacity-wait-ms`。

### Testing / Performance（2026-12-23，详见 docs/09-testing.md 9.11）

- 单测 37 项全部通过；端到端 68 项全部通过。
- 优先级隔离（Mock 2×4 容量，12s）：P0 20/20，TTFT 平均 125.07ms / P95 142.52ms；P3 62/62，平均 574.42ms / P95 1714.34ms。
- 队列并发扫描（容量 8）：c=8/16/32 均 32/32 成功；c=32 仍 16.195 req/s、Worker 分布 16/16、0 重试。
- 持续稳定性（c=32 超容量 4×，160 请求）：160/160 成功，18.446 req/s，295.14 tok/s，P50 TTFT 121.11ms / P95 7.73s（排队）；分布 80/80；网关内存 601.9→569.3MB；结束后 Redis 租约/限制键清空、队列深度 0、降级 L0。
- 真实 vLLM 两副本轻量回归 c=1/4/8 × 16 请求（32 tokens）：各档 16/16 成功，c=8 吞吐 335.65 tok/s、TTFT P50 75.88ms、分布 8/8。
- 环境记录：16 并发长请求使共享 8GB GPU 上两 vLLM EngineCore 出现 CUDA unknown error；平台正确检测 UNHEALTHY/降级，重启 Docker/WSL GPU 后恢复。

## [Unreleased] — 第二轮压测与迭代改进（2026-12-22）

### Added

- `scripts/loadtest.py`：真实压测工具（每个 VU 复用 HTTP/1.1 keep-alive 连接、多并发档位、流式/非流式、`stream_options.include_usage` 真实 Token 统计、`ignore_eos` 固定输出长度、TTFT/TPOT/延迟/分布/错误/重试统计，结果输出 JSON）。
- 网关新增配置 `infermesh.scheduler.tie-break-epsilon`（默认 0.01）、`infermesh.proxy.capacity-wait-ms`（默认 3000）、`infermesh.proxy.capacity-retry-interval-ms`（默认 50）。
- 网关新增指标 `infermesh_capacity_wait_total`、`infermesh_capacity_wait_exhausted_total`。
- `verify_platform.py` 新增 2 项容量等待端到端检查（56 → 58 项）；调度器新增 3 个单元测试（21 → 24 项）。

### Changed

- **LLM-aware 默认权重**调整为 `waiting 0.20 / running 0.15 / kv 0.20 / ttft 0.45`（原 `0.35 / 0.25 / 0.25 / 0.15`）。
- **近等分公平轮转**：LLM-aware 对分数在 `best + tie-break-epsilon` 内的候选、Least Loaded 对相同 `effectiveLoad`/`waitingRequests` 的候选进行按模型轮转。
- **有界容量等待**：调度器区分 `capacityExhausted` 与无合格 Worker；网关对容量已满情况按 50ms 重试调度最多 3s，超时才返回 `503 no_available_worker`（`capacity-wait-ms=0` 可恢复立即拒绝）。
- 文档/脚本中的测试计数、默认权重、新增配置与指标同步更新至 09/11/13/14/15/16/17、README、CONTRIBUTING。

### Fixed

- Mock Worker 流式请求的 TTFT 指标之前记录了整请求耗时，现改为按配置的首 Token 延迟登记 `vllm:time_to_first_token_seconds_*`，与真实 vLLM 语义一致。

### Testing / Performance（本机实测，详见 docs/09-testing.md 9.10）

- Mock 慢 Worker 调度：LLM-aware 平均 TTFT 214.82ms → 117.53ms、P95 898.17ms → 109.75ms、慢 Worker 请求 7/48 → 1/48；最终相较 Round Robin 平均 TTFT -68.3%、P95 -88.1%、吞吐 +40.4%。
- 真实 vLLM 两副本 c=16 持续 240 请求：240/240 成功、11.776 req/s、753.66 tok/s、TTFT P50 73.82ms / P95 98.68ms / P99 106.46ms，分布 120/120，0 重试；网关内存 430.8MB → 434.3MB，租约清空。
- 过载容量等待 A/B（c=24）：短突发成功率 66.7% → 100%；24 VU × 96 持续突发 16.7% → 85.4%，排队尾延迟增加为已记录权衡。
- 公平性 A/B（顺序 40 请求）：Least Loaded 分布 17/23（CV 0.15）→ 20/20（CV 0.00）。
- 单元测试 24 项全部通过；端到端检查 58 项全部通过。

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

- 单元测试 21 项（common 4、gateway 13、control-plane 4；第二轮迭代后当前为 24 项，见 Unreleased）。
- 端到端验证脚本 56 项检查（`scripts/verify_platform.py`；第二轮迭代后当前为 58 项，见 Unreleased）。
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
