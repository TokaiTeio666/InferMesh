# 17 · 架构决策记录（ADR）

> 记录当前实现中的关键取舍。每条包含：背景、决策、结果与后续条件。
> 设计目标与完整方案见 [13 · 实现说明与运行指南](13-implementation.md)。

## ADR-001：使用 vLLM 作为推理引擎，不自研推理引擎

**背景**：项目目标是 AI Infra 的平台层（调度、管理、路由、弹性伸缩、容错），而不是模型计算本身。自研推理引擎会陷入 Continuous Batching、KV Cache、算子与 CUDA 的细节，偏离目标。

**决策**：vLLM 负责模型加载、Batching、KV Cache 和 GPU 推理；InferMesh 通过 OpenAI 兼容 HTTP API 与 SSE 协议接入，并提供可替换的 Mock Worker 用于无 GPU 环境开发和故障测试。

**结果**：

- 平台层可独立迭代与测试；真实 vLLM 0.35.0 + Qwen2.5-0.5B 已验证通过网关调度。
- 代价：受 vLLM API/指标版本变化影响；需要兼容指标名细微差异（解析器已兼容旧版 KV 指标名）。
- 后续：新引擎只需实现 OpenAI 兼容 API 与关键指标即可接入。

## ADR-002：基于 Spring WebFlux 自定义网关，而非 Spring Cloud Gateway 静态路由

**背景**：目标 Worker 必须在每个请求时由调度器动态决定，且需要实现"首个 Token 前故障转移、不向客户端提前提交响应头"的流式语义。

**决策**：使用 Spring Boot 3 + WebFlux + WebClient + Reactor Netty 实现自定义代理。网关在内存中合并静态 Worker 与 Redis 注册表，周期抓取指标，调度后直接代理到目标 Worker。

**结果**：

- 可精确控制首帧检测、重试、取消传播、SSE 错误事件与响应头。
- 无法复用 Spring Cloud Gateway 的路由 DSL、过滤器生态；需要自行维护代理逻辑与测试。
- 后续若采用 Spring Cloud Gateway，需要确认其不缓冲 SSE 且能支持动态目标 + 首 Token 前重试。

## ADR-003：Redis ZSET 租约（Lua）代替简单计数器 + TTL

**背景**：多个网关并发调度同一 Worker 时，仅凭周期性指标会同时选到"看起来空闲"的实例。设计初稿采用"计数器 + TTL"，但在长请求与短请求混合时，TTL 被持续刷新可能掩盖计数漂移，且异常时难以精确按请求回收。

**决策**：

- 键 `infermesh:worker:{id}:leases` 为 ZSET，成员为 `requestId`，分值为过期时间戳。
- 预占 Lua 原子执行：清理过期租约 → 检查上限 → `ZADD`。
- 释放为 `ZREM requestId`（天然幂等）。
- 控制面通过同一 Lua 计数脚本检查在途请求，用于优雅摘流。

**结果**：

- 跨网关并发安全；实测两网关 16 并发 × 2 Worker（各上限 8）无超卖，结束时租约清空。
- 代价：每个请求多一次（或两次）Redis 往返；Redis 故障时需要降级。
- 降级：`local-fallback-enabled=true` 时回退为本地租约表；`false` 时 fail-closed。
- 同网关补充 `pendingReservations` 计数 + 选择锁，避免 Redis 往返窗口内连续选到同一 Worker。

## ADR-004：开发/演示使用本地进程编排器；K8s 与外部 Worker 注册并行支持

**背景**：设计目标包含 Kubernetes 生命周期管理，但开发机没有可用集群；同时真实 vLLM 通常以独立容器/进程运行。

**决策**：

- 控制面抽象出"期望副本 → 实际 Worker"的 Reconciler 语义。
- 当前实现提供 `LocalProcessOrchestrator`：启动/停止 `infermesh-mock-worker` 子 JVM，完整验证部署、扩缩、重启、摘流、对账。
- 提供 `POST /admin/workers` 注册外部 Worker（真实 vLLM），Reconciler 负责健康检查与状态同步。
- 提供 `deploy/kubernetes/` 清单与 RBAC；K8s 原生 Deployment 编排（Fabric8）作为下一步。

**结果**：

- 无需 K8s 集群即可演示完整控制循环；真实 vLLM 通过外部注册即可接入。
- 已知限制：控制面当前不能通过管理 API 直接创建 Kubernetes Deployment/Pod；本地编排器进程与控制面进程半绑定，强杀会留下孤儿进程。
- 演进条件：存在可用 GPU 集群后，实现 `KubernetesOrchestrator`（Deployment/Service 创建、Watch Pod、EndpointSlice、Leader Election）。

## ADR-005：自研三态熔断器，而非直接引入 Resilience4j

**背景**：流式推理请求的"慢调用"语义应以首 Token 时间（TTFT）为主，且需要在 HALF_OPEN 时控制探测并发；需要与调度器 Filter 紧密联动。

**决策**：实现 `WorkerCircuitBreakerService`：滑动窗口统计失败率与慢调用率；CLOSED/OPEN/HALF_OPEN 三态；`isBlocked()` 供 Filter 过滤，`allowRequest()` 获取半开探测配额，`recordCancel()` 归还配额。

**结果**：

- 无额外依赖；行为可被单元测试精确覆盖；可按 Worker 动态实例化。
- 未实现 Resilience4j 的指标导出与 Spring Boot 配置集成；后续可替换为 Resilience4j 或补充 Micrometer 指标（已有 `infermesh_circuit_transitions_total`）。

## ADR-006：内置自动扩缩容控制器，KEDA 作为生产化演进

**背景**：需求是基于推理指标（等待队列、KV Cache）扩缩容，而非 CPU；先自研便于理解与验证控制逻辑。

**决策**：在控制面实现 `Autoscaler`：周期抓取 Ready Worker `/metrics`，按平均等待/KV Cache 阈值扩容，按空闲时间与低 KV 缩容，带冷却与边界保护。

**结果**：

- 本地 Mock 部署已实测"负载 → 1→2 扩容 → 空闲 → 缩容"全过程。
- 尚未接入 KEDA ScaledObject / HPA、集群 GPU 容量检查与 Pending 告警。
- 演进条件：生产 K8s 环境可迁移阈值到 KEDA PromQL，或保留自研控制器并在其内集成 GPU 容量 API。

## ADR-007：调度器直接抓取 Worker `/metrics`，同时用 Prometheus 做外部观测

**背景**：设计架构中 Prometheus 是监控核心；如果调度路径每次查询 Prometheus，会把监控系统变成请求路径上的强依赖。

**决策**：

- 网关以 `metrics.scrape-interval-ms` 周期直接抓取各 Worker `/health` 与 `/metrics`，维护内存快照。
- 指标超过 `stale-after-ms` 时标记过期，LLM-aware 退化为基于虚拟并发的评分。
- 网关与控制面通过 Actuator 暴露 Prometheus 指标；Compose 提供 Prometheus + Grafana 抓取平台与 Worker 指标。

**结果**：

- 调度不依赖 Prometheus 可用性；代价是每个 Worker 被网关与控制面/监控重复抓取，多网关场景有重复抓取开销。
- 后续可在网关间共享指标快照或接入 Service Monitor / Prometheus Agent。

## ADR-008：模块化单体起步，不拆微服务

**背景**：早期拆出独立 Router/Scheduler/Registry 服务会增加网络跃点、部署复杂度与一致性问题。

**决策**：保持 `infermesh-gateway` 一个运行单元（内部按 auth / ratelimit / registry / metrics / scheduler / reservation / circuit / proxy 分包）；控制面独立；Mock Worker 与真实 Worker 作为独立进程/容器。

**结果**：

- 调度逻辑可在进程内以单元测试验证，无额外 RPC；网关无状态、可水平扩展。
- 已知限制：调度与代理在同一 JVM，重 CPU/GC 可能互相影响；后续有独立扩缩容需求时再拆分。

## ADR-009：Mock Worker 作为一等模块

**背景**：没有 GPU 的开发机/CI 也需要端到端验证网关、调度、租约、熔断、流式中断与自动扩缩容，且需要确定性故障注入。

**决策**：实现 `infermesh-mock-worker`：OpenAI 兼容 API、与 vLLM 同名的 Prometheus 指标、可配置 TTFT/TPOT/并发/排队、7 种故障模式；由控制面本地编排器或 Compose 启动。

**结果**：

- 68 项端到端检查可在无 GPU 环境稳定运行；调度对比实验可复现。
- Mock 指标与真实 vLLM 行为存在差异（如 KV 使用率模型、Token 分块方式）；实验结论必须区分 Mock 与真实 GPU 环境。
- 安全性注意：`/internal/fault` 不应暴露在生产网络。

## ADR-010：模型元数据与部署期望状态放 PostgreSQL，临时协调放 Redis

**背景**：需要持久化的模型/版本/部署/实例状态，以及低延迟的注册表、并发租约、限流桶与对账摘流检查。

**决策**：

- PostgreSQL 存储 `model`、`model_version`、`deployment`、`worker_instance`；启动时执行幂等 `schema.sql`。
- Redis 存储 Worker 注册表 Hash、租约 ZSET、限流 Hash；控制面周期对账并发布注册表差分。

**结果**：

- 数据面故障隔离：PostgreSQL 不可用不阻断已部署模型的推理（网关依赖 Redis 注册表）。
- Redis 为临时状态，重启后自动重建；限流/租约短时重置可能带来突然放量，生产需加速率限制本地兜底与 Redis 高可用。
- 开发 Compose 容器无持久卷；生产必须配置持久化或托管数据库。

## ADR-011：真实 vLLM 通过外部 Worker 注册接入，而非立即实现完整 K8s 驱动

**背景**：单机 Docker + GPU 可立即验证真实模型推理与指标；Kubernetes 驱动需要集群与额外测试成本。

**决策**：提供 `POST /admin/workers` 将任意 OpenAI 兼容 + Prometheus 指标的 Worker 注册进平台；控制面负责健康检查与注册发布，网关使用同一套指标/调度路径。

**结果**：

- 已实测一块 8GB GPU 上两个真实 vLLM 副本通过网关调度；外部 Worker 也适用于 K8s Service 端点（通过 K8s 清单手工部署 vLLM 后注册）。
- 尚未有自动发现/同步 K8s Service 与 Pod 生命周期；后续 `KubernetesOrchestrator` 可在此接口之上演进。

## ADR-012：压测驱动的调度公平性、过载准入与默认权重调整

**背景**：第二轮真实负载压测（`scripts/loadtest.py`，真实 vLLM 两副本 + Mock 慢 Worker，详见 [09 · 测试与性能实验](09-testing.md) 9.10）暴露了三个问题：

1. 顺序低并发下，累计平均 TTFT 的微小历史差异与确定性排序会导致流量偏向一个 Worker；Least Loaded 在同负载/同队列时也固定选第一个。
2. 所有合格 Worker 租约已满时，网关立即返回 503；24 VU（超出 2×8 容量 50%）突发下仅 16/96 成功。
3. 默认权重下 TTFT 权重仅 0.15，Mock 慢 Worker 仍承接 7/48 请求，P95 约 898ms；同时 Mock Worker 流式请求错误地把整请求耗时记入 TTFT 指标。

**决策**：

- **近等分轮转**：LLM-aware 对分数落在 `[best, best + tie-break-epsilon]`（默认 0.01）内的候选按模型轮转；Least Loaded 对相同 `effectiveLoad`/`waitingRequests` 的候选轮转；明显差异仍优先。
- **有界容量等待**：调度器通过 `NoAvailableWorkerException.capacityExhausted` 区分"无合格 Worker"与"容量已满"；代理对后者每 50ms 重试调度，最多 `capacity-wait-ms=3000` 再返回 503，并通过 `infermesh_capacity_wait_total` / `_exhausted_total` 观测。
- **默认权重调整**：LLM-aware 默认权重改为 `waiting 0.20 / running 0.15 / kv 0.20 / ttft 0.45`。
- **Mock 指标修正**：流式响应完成时登记配置的 `ttftMs`，与真实 vLLM 的 TTFT 直方图语义一致。

**结果与权衡**：

- Mock 慢 Worker 实验：LLM-aware 平均 TTFT 214.82ms → 117.53ms，P95 898.17ms → 109.75ms，慢 Worker 请求 7/48 → 1/48；Round Robin 仍为 P95 ~922ms。
- 真实 vLLM 顺序 40 请求：Least Loaded 分布 17/23（CV 0.15）→ 20/20（CV 0.00）；LLM-aware 在历史均衡时保持 23/17（CV 0.15），初始 6/14 的粘性偏差不再复现；P50 TTFT 约 42.7ms → 40.1ms。
- 真实 vLLM c=24：短突发成功 16/24 → 24/24；持续 24 VU × 96 成功 16/96 → 82/96；代价是排队请求 TTFT 尾延迟显著增加（P99 约 2.6s），因此保留配置项供按 SLO 权衡；真实 vLLM A/B 新权重的 c=16 吞吐/延迟未出现回归（583 tok/s vs 547 tok/s，TTFT P95 85.49ms vs 92.27ms，处于同机波动范围）。
- 后续可演进：基于 delta 的历史 TTFT/EWMA 而非累计平均、带优先级的请求队列、按租户背压。

