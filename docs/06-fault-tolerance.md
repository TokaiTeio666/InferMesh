# 06 · 故障处理与高可用

## 6.1 故障矩阵

这是一个很重要的系统设计模块。需要覆盖的故障类型与处理方式：

| 故障情况 | 检测方式 | 处理方案 | 恢复方式 |
| --- | --- | --- | --- |
| vLLM Worker 宕机 | Readiness / Liveness Probe、健康检查、连接失败 | 从调度池摘除、Kubernetes 重启 Pod | Pod 重启并通过 Readiness 后重新注册 |
| Gateway 宕机 | 负载均衡健康检查、Kubernetes Probe | 多副本部署、Service / LB 转发到其他副本 | 自动重启 / 重新调度副本 |
| Scheduler 宕机 | 健康检查 | 多副本部署、无状态化；状态在 Redis | 新副本接管，读取 Redis 与缓存恢复 |
| Redis 宕机 | 连接失败、健康检查 | 限流与并发额度降级（本地限流 / 保守策略） | Redis 恢复后重新同步状态，注意计数一致性 |
| GPU 显存不足 | vLLM 指标、请求错误（OOM）、Pod 异常 | 请求拒绝 / 限流、节点隔离、重新调度到其他 Worker | 释放显存、降载、恢复后重新加入 |
| 模型加载失败 | Startup Probe 失败、Pod CrashLoopBackOff | 不注册为可用 Worker、告警 | 修复配置 / 镜像后重新部署 |
| 某个 Worker 响应超时 | 超时检测、慢调用统计 | 熔断、尝试其他实例（仅在尚未返回 Token 时） | 熔断半开探测成功后恢复 |
| Kubernetes 节点宕机 | Node NotReady、Pod 状态 | Pod 被调度到其他可用节点 | 节点恢复或新节点加入后重新调度 |
| 指标系统不可用（Prometheus） | 查询失败、指标过期 | 调度降级为基于虚拟并发计数的 Least Loaded | 指标恢复后回到 LLM-aware 调度 |
| 控制面不可用 | 管理 API 不可达 | 已部署模型的数据面流量不受影响 | 恢复后通过 Reconciler 继续对账 |

## 6.2 健康检查体系

InferMesh 需要区分三种不同层次的"健康"：

| 层次 | 负责方 | 信号 | 作用 |
| --- | --- | --- | --- |
| 容器存活 | Kubernetes Liveness Probe | `/health` 连续失败 | 重启容器 |
| 实例就绪 | Kubernetes Readiness Probe + Control Plane 注册检查 | `/health` 通过、模型可服务 | 决定是否加入调度池 |
| 服务质量 | 调度器 + 熔断器 | 错误率、超时、慢调用比例 | 临时摘除或降级，不一定重启容器 |

注意事项：

- **模型加载期间不能被 Liveness 误杀**：使用 Startup Probe 覆盖加载阶段。
- **Readiness 失败不等于需要重启**：可能只是暂时过载或显存压力，摘流即可。
- **熔断是应用层质量信号**：即使 K8s Readiness 仍然通过，连续超时的 Worker 也应被熔断过滤。

## 6.3 熔断机制

假设 Worker A 连续发生推理超时，不应该继续把请求发给它。可以维护三个状态：

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: 错误率 / 慢调用比例超过阈值
    OPEN --> HALF_OPEN: 等待窗口结束
    HALF_OPEN --> CLOSED: 探测请求成功
    HALF_OPEN --> OPEN: 探测请求失败
```

| 状态 | 行为 |
| --- | --- |
| `CLOSED` | 正常接收请求，统计错误率与慢调用比例 |
| `OPEN` | 停止向该 Worker 分配新请求；调度器 Filter 阶段直接过滤 |
| `HALF_OPEN` | 允许少量探测请求；成功后恢复正常，失败则重新打开 |

可以使用 **Resilience4j** 实现初版熔断器。

### 配置示例（示意）

```yaml
resilience4j:
  circuitbreaker:
    instances:
      worker-default:
        slidingWindowType: COUNT_BASED
        slidingWindowSize: 20
        minimumNumberOfCalls: 10
        failureRateThreshold: 50
        slowCallRateThreshold: 50
        slowCallDurationThreshold: 10s
        waitDurationInOpenState: 30s
        permittedNumberOfCallsInHalfOpenState: 3
        automaticTransitionFromOpenToHalfOpenEnabled: true
```

### 实现要点

- 每个 Worker 维护独立的熔断器（按 `workerId` 动态创建 / 获取）。
- **失败定义**：连接失败、5xx、首个 Token 超时、流式中断等。客户端主动取消不应计为 Worker 失败。
- **慢调用**：例如 TTFT 超过阈值或长时间无新 Token，可计入慢调用比例。
- 熔断状态变化需要事件日志与指标（`circuit_state{worker}`、`circuit_transitions_total`）。
- 熔断打开后，调度器 Filter 阶段直接排除该 Worker；若全部 Worker 熔断，返回 `503` 并触发告警。
- 与 K8s Readiness 联动可选：持续熔断时可标记 Worker 为不健康，交由控制面处理；但不要把熔断等同于重启。

## 6.4 流式请求的故障处理

这里有一个容易被忽略的问题。

假设：

```text
Client -> Gateway -> Worker A
```

Worker A 已经向用户返回了：

```text
你好，分布式系统是一种
```

突然 Worker A 宕机。

这个时候**不能简单地把请求重新发送给 Worker B**，因为用户已经收到了一部分 Token。重新生成可能导致：

- 输出内容重复。
- 上下文丢失。
- 生成结果不一致。

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant WA as Worker A
    participant WB as Worker B

    C->>G: 推理请求 (request_id=req-123)
    G->>WA: 转发
    WA-->>G: Token 1..N（已开始返回）
    G-->>C: Token 1..N
    Note over WA: Worker A 宕机
    WA--xG: 连接中断
    Note over G: 已返回部分 Token，不能透明重试
    G-->>C: SSE error 事件并关闭流
    Note over C: 客户端可使用 request_id 发起新请求
    Note over G,WB: 若尚未返回任何 Token，则可重试其他 Worker
```

### 处理规则

| 时机 | 处理方式 |
| --- | --- |
| 尚未开始返回 Token（包括连接失败、首个 Token 超时前） | 满足条件时可以重试其他 Worker（有界次数） |
| 已经开始返回 Token | **不能透明切换**；返回中断错误（SSE error 事件）或截断标记，由客户端决定是否通过请求 ID 发起新请求 |
| 用户主动取消请求 | Gateway 应将取消信号传递给 vLLM，及时释放 GPU 计算与并发额度 |
| Worker 在预填充阶段失败 | 通常尚未返回 Token，可安全重试（注意重复计算成本） |

### 设计细节

- **请求 ID**：为每个请求生成 `requestId`，用于日志追踪、额度释放幂等、客户端续接与问题定位。
- **SSE 错误表达**：HTTP 响应头已发送后无法再改状态码，应通过 SSE 事件（如 `event: error` 或 OpenAI 风格的错误 JSON）告知客户端，然后关闭连接。
- **重试预算**：限制单请求最大重试次数与重试总耗时，避免故障时重试风暴放大负载。
- **幂等性**：Chat Completions 本身通常无副作用，但重试会产生重复计算；对带副作用的扩展接口需额外考虑幂等键。
- **取消传播**：在 WebFlux 中监听客户端断开 / 取消信号，取消上游订阅，触发额度释放（`doFinally`）。
- **可观测**：记录 `stream_interrupted_total`、`retry_total{phase}`、已输出 Token 数（不记录内容），便于统计影响面。

## 6.5 优雅下线（Graceful Shutdown）

下线 Worker 时，要先从调度列表移除，再等待正在执行的流式请求完成，最后终止 Pod。

```mermaid
sequenceDiagram
    participant CP as Control Plane / Scaler
    participant R as Worker Registry
    participant S as Scheduler
    participant G as Gateway
    participant W as vLLM Worker

    CP->>R: 标记 Worker 为 DRAINING
    R-->>S: 同步状态
    S->>S: Filter 过滤 DRAINING，不再分配新请求
    Note over W: 在途流式请求继续执行
    G->>W: 等待在途请求完成 / 超时
    W-->>G: 流结束
    G->>R: 释放额度（inflight -> 0）
    CP->>W: 发送 SIGTERM / 缩容 Pod
    W->>W: 退出
    CP->>R: 标记 TERMINATED 并注销
```

实现要点：

- **先摘流，再终止**：调度器必须能识别 `DRAINING` 状态并立即停止分配。
- **等待在途请求**：可基于 Redis 中该 Worker 的虚拟并发额度归零判断，或由 Gateway 上报活跃请求数；设置最大等待时间。
- **Kubernetes 配合**：设置合理的 `terminationGracePeriodSeconds`，必要时使用 `preStop` Hook 延迟终止；使用 `PodDisruptionBudget` 防止驱逐导致全部副本同时下线。
- **Gateway 自身优雅下线**：停止接收新请求、等待在途 SSE 流结束（或达到宽限期），再退出。
- **避免误判**：如果只是短暂指标抖动，不要触发下线；下线应来自缩容、发布、维护等明确事件。

## 6.6 高可用部署与降级策略

| 组件 | 故障影响 | 高可用 / 降级策略 |
| --- | --- | --- |
| Gateway | 入口不可用 | 多副本 + Service / 负载均衡；滚动发布；健康检查；连接排空 |
| Scheduler | 无法选择 Worker | 与 Gateway 同进程时可随 Gateway 多副本；拆出后保持无状态、多副本；共享 Redis 额度 |
| Control Plane | 无法部署 / 扩缩容 / 对账 | 数据面继续服务；多副本 + Leader Election；恢复后对账 |
| Redis | 限流与并发额度失效 | 主从 / Sentinel / Cluster 或托管服务；本地限流降级；重连后重建计数并告警 |
| PostgreSQL | 管理 API 与配置更新失败 | 主从 / 备份；Gateway 缓存模型与部署配置，短时故障不阻断推理 |
| Prometheus | 调度指标过期、扩缩容失效 | 指标过期降级为虚拟并发 Least Loaded；扩缩容暂停并告警 |
| Kubernetes API | 无法扩缩容 / 对账 | 已有 Worker 继续服务；操作退避重试；恢复后对账 |
| 单个 Worker / GPU 节点 | 部分容量损失、在途流中断 | 调度摘除、Pod 重建或重新调度；流式中断按 6.4 处理 |
| 模型仓库 / 权重下载 | 新副本无法启动 | 节点权重缓存、镜像预热、重试与告警 |

### Redis 故障时的并发额度降级

Redis 不可用时，并发额度预占无法跨实例协调。可选的降级策略：

| 策略 | 行为 | 风险 |
| --- | --- | --- |
| `local-fallback` | 每个 Gateway 使用本地并发限制 + 本地 Least Loaded | 多 Gateway 之间可能超卖，但比完全放行可控 |
| `fail-closed` | 拒绝无法预占的请求 | 可用性下降，但保护 Worker |
| `fail-open` | 放行请求 | 可能压垮 Worker，不推荐作为默认 |

无论采用哪种策略，都应在恢复后重置 / 校准计数，并记录降级指标与告警。具体策略应结合业务 SLA 选择。

## 6.7 超时与重试策略

| 超时项 | 说明 | 建议 |
| --- | --- | --- |
| 连接超时 | Gateway 连接 Worker 的时间 | 较短（如 1～3 秒） |
| 首个 Token 超时（TTFT timeout） | 从转发到收到第一个 Token | 按模型与 SLO 配置（如 30～60 秒） |
| 流空闲超时 | 两个 Token 之间的最大间隔 | 防止半开连接长期占用资源 |
| 总请求超时 | 单请求最大总耗时 | 结合 `max_tokens` 与模型速度设置 |
| 重试次数 | 单请求最大重试次数 | 有界（如 1～2 次），仅限尚未输出 Token 的阶段 |
| 退避策略 | 重试间隔 | 指数退避 + 抖动，避免重试风暴 |

## 6.8 可观测性

- **指标（Prometheus）**：请求量、成功率、错误分类、TTFT / TPOT、队列长度、Worker 状态、熔断状态、额度预占失败、降级次数、扩缩容事件、Pending Pod。
- **链路追踪（OpenTelemetry）**：为请求生成 trace，至少覆盖 Gateway 入口、调度决策、Worker 转发；透传 `traceparent`。
- **日志**：结构化日志包含 `requestId`、`model`、`workerId`、调度原因、耗时、错误类别；不记录敏感 Prompt / 输出内容。
- **告警**：无可用 Worker、Worker 全部熔断、持续 5xx、扩缩容后长期 Pending、模型加载失败、流式中断率异常、Redis / Prometheus 不可用。

## 6.9 故障演练清单

主动制造故障并观察系统行为（详见 [09 · 测试与性能实验](09-testing.md) 实验三）：

1. 关闭 Worker A。
2. 让 Worker B 响应超时。
3. 让一个 Pod 进入 NotReady。
4. 关闭一个 Gateway。
5. 模拟 Redis 不可用。

观察要点：

- 新请求是否自动避开故障 Worker？
- 是否能够自动恢复模型副本？
- 是否存在请求丢失？
- 调度状态是否能够恢复？
- 流式请求中断时是否能够正确处理？
- 降级策略是否按配置生效，恢复后是否回到正常状态？

## 6.10 当前实现状态

- **熔断器**：`WorkerCircuitBreakerService` 为自研实现，支持滑动窗口（默认 10 次）、最小调用次数（5）、失败率阈值（0.5）、慢调用阈值（8s）、慢调用率阈值（0.5）、OPEN 持续时间（15s）与 HALF_OPEN 最大探测数（2）。调度 Filter 通过 `isBlocked()` 排除 OPEN Worker；实际转发前用 `allowRequest()` 获取 HALF_OPEN 探测配额，取消时归还。
- **首 Token 前故障转移**：网关通过桥接上游流并等待第一个数据帧后才向客户端提交响应头；若在首个 Token 前出现连接失败、HTTP 5xx/429/408、空流或首 Token 超时，会释放本次租约并最多重试 `maxRetries` 次（默认 2）到其他 Worker，响应头 `X-InferMesh-Attempt` 记录最终尝试次数。
- **流式中断**：一旦已向客户端写出 Token，上游失败不再透明重试；网关写入 `data: {"error":{"code":"stream_interrupted",...}}` SSE 事件并结束流，不发送 `[DONE]`。该行为已由端到端脚本验证。
- **优雅下线**：Reconciler 将缩容 Worker 标记 `DRAINING` 并发布到 Redis；网关 Filter 立即过滤；Reconciler 通过 Redis 计数脚本检查租约数，等待 `drainTimeoutMs`（默认 3s）且在途为零，或达到 `drainMaxWaitMs`（默认 15s）后停止进程并删除记录。
- **健康检查**：控制面周期调用 `/health`；进程死亡时自动重启（带 3 秒重启节流），并将 `createdAt` 重置为重启时刻，避免 Startup 阶段被误判为 UNHEALTHY。网关侧独立抓取 `/health` 与 `/metrics`，指标过期时进入基于虚拟并发的降级评分。
- **Redis 不可用降级**：限流与并发租约在 Redis 异常时分别回退到本地令牌桶 / 本地租约表（可配置 `fail-closed` 关闭本地回退）；恢复后自动回到 Redis。
- **已验证故障演练**：Worker 返回 500 的重试与熔断、首 Token 前失败转移、流式输出后中断、Pod/Worker 缩容摘流、控制面重启后自动恢复被终止的 Worker 进程。
