# 03 · 请求调度器设计

> 这是整个项目最值得自己实现的模块，也是最能体现分布式系统能力的部分。

## 3.1 设计目标

假设三个实例的负载情况如下（示例数据，仅用于说明）：

| 指标 | Worker A | Worker B | Worker C |
| --- | --- | --- | --- |
| 正在执行请求 | 5 | 12 | 20 |
| 等待请求 | 1 | 8 | 15 |
| KV Cache 使用率 | 35% | 65% | 93% |
| TTFT | 0.8s | 1.8s | 4.2s |
| 健康状态 | 正常 | 正常 | 正常 |

其中 **TTFT（Time To First Token）** 是从请求提交到收到第一个 Token 的时间。

三个实例都能处理当前请求时，显然应该把新请求分配给 Worker A。调度器需要自动、稳定、低开销地做出这个决定，并满足：

| 目标 | 说明 |
| --- | --- |
| 负载感知 | 综合排队、运行请求、KV Cache、TTFT 等指标，而非只看请求计数 |
| 并发安全 | 多个 Gateway / Scheduler 副本同时调度时，不会把大量请求打向同一个"看起来空闲"的实例 |
| 低开销 | 不在每次请求时遍历访问所有 Worker；基于缓存指标与轻量计算 |
| 可观测 | 每次决策都有原因、指标快照与结果，便于排障与实验分析 |
| 可降级 | 指标过期、Redis 故障时仍有明确的降级策略 |
| 可演进 | Round Robin → Least Loaded → LLM-aware → Prefix Cache-aware |

## 3.2 调度器在链路中的位置

```text
Client → Gateway（认证 / 限流）
       → Router：按 model / version 找到对应 Worker Pool
       → Scheduler：Filter → Score → Pick → 预占并发额度
       → Gateway：转发至目标 vLLM Worker（SSE）
       → 请求结束：释放并发额度
```

调度器只负责"选哪个 Worker + 预占额度"，不负责实际转发和流式代理。

## 3.3 三阶段演进

| 阶段 | 算法 | 解决的问题 | 主要局限 | 对应里程碑 |
| --- | --- | --- | --- | --- |
| 第一阶段 | Round Robin | 均匀分配请求次数 | 无法感知实例真实负载 | 阶段二 |
| 第二阶段 | Least Loaded | 按运行请求数选择最空闲实例 | 忽略请求异构性、KV Cache、排队与延迟 | 阶段二 |
| 第三阶段 | LLM-aware（Filter–Score–Pick） | 综合排队、运行、KV Cache、TTFT 选实例 | 依赖指标采集与并发协调 | 阶段三 |
| 进阶 | Prefix Cache-aware Routing | 复用相同前缀的 KV Cache，减少 Prefill 计算 | 需要前缀哈希与缓存状态跟踪 | 阶段六 |

### 3.3.1 第一阶段：轮询调度（Round Robin）

最简单的方案：

```java
public class RoundRobinScheduler {

    private final AtomicInteger index = new AtomicInteger(0);

    public Worker select(List<Worker> workers) {
        int next = Math.floorMod(
            index.getAndIncrement(),
            workers.size()
        );

        return workers.get(next);
    }
}
```

调度过程：

```text
Request 1 -> Worker A
Request 2 -> Worker B
Request 3 -> Worker C
Request 4 -> Worker A
Request 5 -> Worker B
```

**优点**：实现简单，能够均匀分配请求次数。

**缺点**：无法感知模型实例当前的真实负载。例如 Worker A 正在处理 2 个请求，Worker C 正在处理 100 个请求，轮询仍然可能把新请求发给 C。

### 3.3.2 第二阶段：基于负载的调度（Least Loaded）

为每个 Worker 维护一份运行状态：

```java
public class WorkerMetrics {

    private String workerId;

    // 正在执行的请求数
    private int runningRequests;

    // 等待请求数
    private int waitingRequests;

    // KV Cache 使用率
    private double kvCacheUsage;

    // 近期 TTFT
    private double avgTtft;

    // 健康状态
    private boolean healthy;
}
```

实现一个简单的负载选择器：

```java
public Worker select(List<Worker> workers) {

    return workers.stream()
        .filter(Worker::isHealthy)
        .min(Comparator.comparingInt(
            Worker::getRunningRequests
        ))
        .orElseThrow(() ->
            new RuntimeException("No available worker")
        );
}
```

这比轮询更好，但仍然有明显缺陷，因为大模型推理并不是简单的请求计数问题。

假设：

- 请求 A：输入 100 Token，生成 50 Token。
- 请求 B：输入 10,000 Token，生成 5,000 Token。

这两个请求消耗的计算资源和显存资源差别很大。因此，需要从单纯的请求数量调度，升级为**感知 Token、KV Cache 和生成延迟**的调度。

### 3.3.3 第三阶段：LLM-aware 智能调度

这是项目最重要的技术亮点。调度流程分为 **Filter → Score → Pick** 三步：

```mermaid
flowchart TD
    A["收到推理请求"] --> B["按 model / version 获取候选 Worker 列表"]
    B --> C["Filter：过滤不可用节点"]
    C --> D{"存在合格节点？"}
    D -- 否 --> E["返回 503 / 进入等待队列（可选）"]
    D -- 是 --> F["Score：计算候选节点负载分数"]
    F --> G["Pick：选择分数最低的节点"]
    G --> H["预占并发额度（Redis Lua）"]
    H --> I{"预占成功？"}
    I -- 否 --> G
    I -- 是 --> J["转发至 vLLM"]
    J --> K["推理完成后释放额度"]
```

> 预占失败时，将该节点从本轮候选中剔除并重新 Pick（有界重试），避免多个调度器反复竞争同一节点。

#### 第一步：Filter，过滤不合格实例

过滤条件：

- Worker 是否健康？
- 是否处于 `READY` 状态？
- 是否已经进入下线（`DRAINING`）流程？
- 是否支持当前模型版本？
- GPU 显存和 KV Cache 是否还有足够余量？
- 是否触发熔断（Circuit Breaker 为 `OPEN`）？

示例：

```text
Worker A：正常           -> 保留
Worker B：正常           -> 保留
Worker C：KV Cache 99%   -> 视策略过滤
Worker D：宕机           -> 过滤
```

策略可配置：例如 KV Cache 使用率超过阈值（如 95%）时过滤，或保留但给予极高分数；也可为不同模型设置不同阈值。

#### 第二步：Score，计算负载分数

设计一个加权负载评分算法：

```text
Score_i = 0.20 * Q_i + 0.15 * R_i + 0.20 * K_i + 0.45 * T_i
```

> 这是第二轮压测后调整的默认权重。初始设计权重为 `0.35 / 0.25 / 0.25 / 0.15`；压测发现
> 异构 TTFT 场景下慢副本规避不足，调优后 Mock 慢副本实验平均 TTFT 从 214.82ms 降至 117.53ms、
> P95 从 898.17ms 降至 109.75ms（详见 [09 · 测试与性能实验](09-testing.md) 9.10）。

| 符号 | 含义 |
| --- | --- |
| `Q_i` | 等待队列压力（waiting queue pressure） |
| `R_i` | 正在运行的请求压力（running request pressure） |
| `K_i` | KV Cache 使用率（KV cache usage） |
| `T_i` | TTFT 延迟压力（time-to-first-token pressure） |

这些变量先统一归一化到 0～1，**分数越低代表节点越适合接收新请求**。

归一化方式示例（初始设计，需压测校准）：

| 变量 | 归一化示例 |
| --- | --- |
| `Q_i` | `min(1, waitingRequests / queueCapacity)` |
| `R_i` | `min(1, runningRequests / maxConcurrency)` |
| `K_i` | `kvCacheUsage`（本身为 0～1） |
| `T_i` | `min(1, avgTtft / ttftTarget)`，其中 `ttftTarget` 可参考 SLO 或近期集群中位数的倍数 |

示例计算结果（合成数据，仅用于说明算法）：

```text
Worker A: 0.21
Worker B: 0.52
Worker C: 0.91
```

选择 Worker A。

> **权重说明**：当前默认值 0.20 / 0.15 / 0.20 / 0.45 是经过本机 Mock 慢副本实验与真实 vLLM 负载对比后确定的初始生产值，并不是行业统一标准。后续必须继续通过压测与实验调整，并记录每次调整的依据与效果（实验见 [09 · 测试与性能实验](09-testing.md) 9.10）。

#### 第三步：Pick，选取最优节点

选择分数最低的合格节点。

但这里有一个非常值得深入研究的问题：**并发竞争和负载信息滞后**。

假设两个 Gateway 同时收到 100 个请求，它们都读取到了同一份旧监控数据，都认为 Worker A 最空闲。结果 100 个请求同时被分配给 Worker A。

解决方式：

1. **定期采集 Worker 指标**，不要每次请求都遍历访问所有 Worker。
2. 在调度时维护**虚拟并发计数**。
3. 采用 **Redis Lua 脚本原子预占** Worker 的并发额度。
4. 请求完成后释放额度，并给预占操作设置 **TTL**，防止服务异常导致计数永远不释放。
5. 对指标设置**过期时间**，避免使用过时的负载数据。

```mermaid
sequenceDiagram
    participant SA as Scheduler A
    participant SB as Scheduler B
    participant R as Redis
    participant WA as Worker A

    SA->>R: EVAL reserve(workerA, limit, ttl)
    R-->>SA: 1（预占成功，inflight=1）
    SB->>R: EVAL reserve(workerA, limit, ttl)
    R-->>SB: 0（已满，需重选）
    SA->>WA: 转发推理请求
    WA-->>SA: SSE 流式响应
    SA->>R: EVAL release(workerA)
```

这部分可以进一步研究 Redis 原子操作、并发控制、分布式状态管理。详细设计见 [3.6 并发竞争与原子预占](#36-并发竞争与原子预占)。

## 3.4 Worker 运行状态模型

调度器需要的 Worker 视图不仅是 `WorkerMetrics`，还应包含身份、生命周期和熔断状态：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `workerId` | String | Worker 唯一标识（可用 Pod UID / 名称） |
| `modelId` / `modelVersion` | String | 所属模型与版本 |
| `endpoint` | String | 推理服务地址（如 `http://10.0.0.12:8000`） |
| `state` | Enum | `STARTING` / `READY` / `DRAINING` / `UNHEALTHY` / `TERMINATED` |
| `healthy` | boolean | 健康检查结果 |
| `runningRequests` | int | 正在执行的请求数（来自 vLLM 指标） |
| `waitingRequests` | int | 等待请求数（来自 vLLM 指标） |
| `kvCacheUsage` | double | KV Cache 使用率（0～1） |
| `avgTtft` | double | 近期 TTFT（秒） |
| `maxConcurrency` | int | 允许预占的最大并发额度 |
| `virtualInflight` | int | 平台侧已预占但尚未释放的额度（Redis） |
| `circuitState` | Enum | `CLOSED` / `OPEN` / `HALF_OPEN` |
| `metricsUpdatedAt` | Instant | 指标最近更新时间，用于判断数据新鲜度 |
| `lastHeartbeat` | Instant | 最近一次健康探测 / 心跳时间 |

### Worker 生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> STARTING
    STARTING --> READY: 模型加载完成且 Readiness 通过
    STARTING --> UNHEALTHY: 启动失败 / 探测超时
    READY --> UNHEALTHY: 健康检查失败 / 熔断
    UNHEALTHY --> READY: 恢复并通过健康检查
    READY --> DRAINING: 触发缩容 / 下线
    DRAINING --> TERMINATED: 在途请求完成或超时
    UNHEALTHY --> TERMINATED: 无法恢复 / 删除
```

只有 `READY` 且未熔断、未下线的 Worker 才会进入调度候选池。

## 3.5 指标采集与数据新鲜度

### 指标来源

vLLM 已能以 Prometheus 格式暴露推理指标，常见指标包括：

| 指标 | 含义 |
| --- | --- |
| `vllm:num_requests_running` | 正在执行的请求数 |
| `vllm:num_requests_waiting` | 等待调度的请求数 |
| `vllm:kv_cache_usage_perc` | KV Cache 使用率 |
| `vllm:time_to_first_token_seconds` | TTFT 直方图 |
| `vllm:inter_token_latency_seconds` | 输出 Token 间隔（TPOT 相关） |

> 不同 vLLM 版本的指标名称与标签可能略有差异（例如早期版本使用 `vllm:gpu_cache_usage_perc` 等），实现时必须以目标版本实际 `/metrics` 输出为准，并通过集成测试锁定版本兼容性。

### 采集方式

推荐：

1. Prometheus 定期抓取每个 Worker 的 `/metrics`（例如每 5～15 秒）。
2. Scheduler 侧维护本地指标快照，由采集器定期从 Prometheus HTTP API 查询并刷新，或在同进程中周期性聚合。
3. **不在每次推理请求时访问所有 Worker 或 Prometheus**，避免调度路径被监控系统拖慢。

### 数据新鲜度

- 每个指标快照记录 `metricsUpdatedAt`。
- 若 `now - metricsUpdatedAt > staleAfter`（例如 3 个抓取周期），标记为**过期指标**。
- 过期策略可配置：
  - 保守模式：不参与 Score 排序，或给予惩罚分数；
  - 降级模式：忽略过期指标，仅按平台侧 `virtualInflight`（Redis 并发额度）做 Least Loaded；
  - 若 Prometheus 整体不可用，调度器应降级而不是整体不可用。

## 3.6 并发竞争与原子预占

### 问题场景

```text
Gateway 1 ──读取负载──> Worker A 看起来空闲
Gateway 2 ──读取负载──> Worker A 看起来空闲
Gateway 1 ──分配请求──> Worker A
Gateway 2 ──分配请求──> Worker A
... 大量请求同时打到 Worker A
```

仅依赖周期性指标无法解决毫秒级并发竞争，因此需要**调度时原子预占**。

### Redis 键与 Lua 脚本

建议的并发额度键：

```text
infermesh:worker:{workerId}:inflight
```

**预占（reserve）**：

```lua
-- KEYS[1] = infermesh:worker:{workerId}:inflight
-- ARGV[1] = maxConcurrency
-- ARGV[2] = ttlMillis
local current = tonumber(redis.call('GET', KEYS[1]) or '0')
local limit = tonumber(ARGV[1])
if current >= limit then
    return 0
end
redis.call('INCR', KEYS[1])
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return 1
```

**释放（release）**：

```lua
-- KEYS[1] = infermesh:worker:{workerId}:inflight
local current = tonumber(redis.call('GET', KEYS[1]) or '0')
if current <= 0 then
    return 0
end
return redis.call('DECR', KEYS[1])
```

返回值约定：`1` 表示预占成功，`0` 表示额度已满或无需释放，负数 / 异常表示 Redis 调用失败。

### 关键实现要求

| 要求 | 说明 |
| --- | --- |
| 预占前选节点 | Pick 得到目标 Worker 后立即预占；预占失败则剔除该节点并重选（有界重试） |
| 全路径释放 | 成功、异常、超时、客户端取消都必须释放；使用 `try / finally` 或 Reactor `doFinally` |
| 幂等释放 | 每个请求携带 `requestId`，避免重复释放导致计数被多减 |
| TTL 兜底 | 预占设置 TTL，防止 Gateway 崩溃导致额度永久占用 |
| TTL 选择 | TTL 应大于最长请求耗时；更精确的方案是按请求粒度设置租约过期时间（见下） |
| 降级策略 | Redis 不可用时，可退化为每 Gateway 本地并发限制 + 本地 Least Loaded，并记录降级指标；策略需可配置 |
| 与真实容量关系 | `maxConcurrency` 是平台侧虚拟并发上限，应结合 vLLM 的 `max_num_seqs`、队列容量与压测结果设置，不等于无限排队 |

### 更精确的租约方案（可选进阶）

简单的计数器 TTL 在"一个长请求 + 多个短请求"混合场景下不够精确：每次预占刷新 TTL，可能掩盖计数漂移。可选方案是使用 **Redis ZSET 租约**：

```text
键：infermesh:worker:{workerId}:leases
成员：requestId
分值：leaseExpireAtEpochMillis
```

- 预占 Lua：先 `ZREMRANGEBYSCORE` 清理过期租约 → `ZCARD` 检查上限 → `ZADD` 当前请求 → `PEXPIRE` 整个键。
- 释放 Lua：`ZREM` 对应 `requestId`。
- 通过 `requestId` 天然幂等，且每个请求有独立过期时间。

第一版可先用计数器方案，压测验证后在阶段三或阶段六升级。

## 3.7 与熔断、下线的联动

Filter 阶段的输入不仅来自指标，还包括：

- **熔断状态**：Circuit Breaker 为 `OPEN` 的 Worker 直接过滤；`HALF_OPEN` 只允许少量探测请求。详见 [06 · 故障处理与高可用](06-fault-tolerance.md)。
- **下线状态**：`DRAINING` 的 Worker 不再接收新请求，只等待在途请求完成。
- **就绪状态**：Kubernetes Readiness 未通过或健康探测失败的 Worker 不进入候选池。

## 3.8 调度失败与降级

| 情况 | 处理策略 |
| --- | --- |
| 没有任何合格 Worker | 返回 `503 Service Unavailable`（结构化错误），记录 `NO_CANDIDATE` 原因；可选地进入有界等待队列（后续演进） |
| 预占冲突 | 剔除该 Worker，重新 Pick；超过重试次数后返回 `503` 或降级选择 |
| 指标过期 | 按配置使用降级模式：基于虚拟并发计数做 Least Loaded，并标记 `FALLBACK_STALE_METRICS` |
| Redis 不可用 | 使用本地并发限制降级；记录 `FALLBACK_LOCAL_LIMITER`；避免完全放行导致过载 |
| 转发前失败（尚未返回任何 Token） | 满足重试条件时可选择其他 Worker 重试（有界次数） |
| 已开始流式返回 | **不能透明切换 Worker**，按流式中断语义处理（见 06） |
| 客户端取消 | 取消上游推理请求，释放并发额度 |

## 3.9 Prefix Cache-aware Routing（进阶）

对于相同或相似前缀的 Prompt，尽量把请求分配到已经缓存了对应前缀 KV Cache 的 Worker，这样能够减少重复的 Prefill 计算。

这也是 [llm-d](https://github.com/llm-d/llm-d) 的重要设计方向。它通过 Endpoint Picker（EPP）根据实时指标、KV Cache 状态和路由策略选择实例。

基本思路：

1. 对请求的 Prompt 做前缀块哈希（例如按固定 Token 块切分并计算哈希链）。
2. 维护"前缀哈希 → 已缓存该前缀的 Worker"的路由信息（可由 Worker 上报、网关侧近似统计，或借助推理引擎的 KV 事件）。
3. 调度时若多个 Worker 负载接近，优先选择命中前缀缓存的 Worker。
4. 需要权衡：前缀缓存带来的 Prefill 节省 vs 负载均衡；避免热点 Worker 过载。

**版本计划**：

- 第一版：Least Loaded。
- 第二版：加权 Filter–Score–Pick。
- 第三版：再考虑 Prefix Cache 感知。

## 3.10 多租户与公平调度（规划）

阶段六可探索：

- 租户配额与优先级（API Key 维度）。
- 加权公平排队，防止大租户长期占满队列。
- 按模型 / 租户隔离 Worker 池（资源池分区）。
- 与网关限流协同：入口限流 + 调度层公平性。

## 3.11 配置示例

> 以下为初始实验配置，实际阈值应根据模型、GPU 和工作负载测试确定。

```yaml
infermesh:
  scheduler:
    strategy: llm-aware          # round-robin | least-loaded | llm-aware
    weights:
      waiting: 0.20
      running: 0.15
      kv-cache: 0.20
      ttft: 0.45
    tie-break-epsilon: 0.01      # LLM-aware 近等分候选轮转阈值
    filter:
      max-kv-cache-usage: 0.95   # 超过该值视为 KV Cache 饱和（示例）
      min-kv-cache-headroom: 0.05
    metrics:
      refresh-interval: 5s
      stale-after: 15s
      stale-policy: fallback-least-loaded   # exclude | fallback-least-loaded
    reservation:
      enabled: true
      default-max-concurrency: 32
      ttl: 120s
      max-pick-retries: 2
      redis-failure-policy: local-fallback  # local-fallback | fail-closed
    capacity-wait-ms: 3000      # 合格 Worker 租约已满时的最大等待时长
    capacity-retry-interval-ms: 50
    timeouts:
      first-token: 30s
      idle-stream: 60s
      total-request: 300s
```

## 3.12 可观测性与测试要点

### 决策可观测

建议记录每次调度的结构化事件（日志或指标）：

```json
{
  "requestId": "req-7f3a...",
  "model": "qwen-7b",
  "strategy": "llm-aware",
  "candidates": 3,
  "selectedWorker": "worker-a",
  "score": 0.21,
  "reason": "SELECTED",
  "metricAgeMs": 2400,
  "reservation": "acquired"
}
```

原因码示例：

| 原因码 | 含义 |
| --- | --- |
| `SELECTED` | 正常选中 |
| `FILTERED_UNHEALTHY` | 健康检查失败 |
| `FILTERED_NOT_READY` | 未就绪 |
| `FILTERED_DRAINING` | 正在下线 |
| `FILTERED_KV_SATURATED` | KV Cache 饱和 |
| `FILTERED_CIRCUIT_OPEN` | 熔断打开 |
| `RESERVE_CONFLICT` | 并发额度预占失败 |
| `FALLBACK_STALE_METRICS` | 指标过期降级 |
| `NO_CANDIDATE` | 无可用候选 |

建议指标：

- `infermesh_scheduler_decisions_total{strategy,worker,result}`
- `infermesh_scheduler_decision_latency_seconds`
- `infermesh_scheduler_reserve_failures_total{worker}`
- `infermesh_scheduler_fallback_total{reason}`
- `infermesh_worker_virtual_inflight{worker}`

### 测试要点

1. **单元测试**：Filter 条件组合、Score 归一化与权重、Pick 排序与平局处理、无候选异常。
2. **确定性快照测试**：给定一组固定指标，断言选中预期 Worker 与分数。
3. **并发测试**：多线程 / 多实例同时预占同一 Worker，验证 Redis Lua 不超卖；验证异常与取消路径正确释放。
4. **TTL 测试**：模拟 Gateway 崩溃不释放，验证额度最终自动恢复。
5. **降级测试**：Prometheus 不可用、指标过期、Redis 不可用时的行为。
6. **性能测试**：调度逻辑自身开销（微秒 / 毫秒级）不应成为瓶颈；压测方案见 [09 · 测试与性能实验](09-testing.md)。

## 3.13 当前实现说明

- **代理与调度实现**：当前网关基于 Spring WebFlux（Reactor Netty + WebClient）实现动态目标代理，未使用 Spring Cloud Gateway 的静态路由表；调度器位于 `infermesh-gateway/.../scheduler`，可在运行时通过 `POST /internal/scheduler/strategy` 或 Dashboard 热切换策略。
- **并发额度**：实际采用 Redis ZSET 租约（键 `infermesh:worker:{workerId}:leases`，成员为 `requestId`、分值为过期时间戳），Lua 脚本原子执行"清理过期租约 → 检查上限 → 插入新租约"；释放使用 `ZREM`，天然幂等。计数器 + TTL 的设计仅作为简化备选保留在文档中。
- **同网关竞争**：除 Redis 原子性外，网关在评估与发起预占的短临界区加了选择锁，并维护 `pendingReservations` 计数，`inflight = max(localLeases + pending, sharedRedisInflight)`；实测 10 并发请求可稳定分散到 2 个 Worker（6/6 或 5/5），不再扎堆。
- **负载压力定义**：`R_i = min(1, max(runningRequests, virtualInflight) / maxConcurrency)`，即用实时虚拟并发兜底指标抓取间隔内的滞后；`Q_i`、`K_i`、`T_i` 分别为等待队列、KV Cache 使用率、TTFT 相对目标值的归一化压力。
- **公平性与过载**：LLM-aware 对分数落在 `[best, best + tie-break-epsilon]` 的候选进行按模型轮转；Least Loaded 对相同 `effectiveLoad` + `waitingRequests` 的候选轮转。当候选存在但租约已满时，代理层按 `capacity-retry-interval-ms` 重试调度最多 `capacity-wait-ms`（默认 3s），超时才返回 503。
- **熔断**：Filter 阶段调用 `WorkerCircuitBreakerService.isBlocked()`；实际执行前通过 `allowRequest()` 获取 HALF_OPEN 探测名额；当前为自研实现而非 Resilience4j。
- **Mock 指标**：Mock Worker 流式完成后按配置的首 Token 延迟登记 `vllm:time_to_first_token_seconds_*`（不再误记整请求耗时），与真实 vLLM 语义一致。
- **实测**：单元测试覆盖过滤、评分、策略、预占冲突重试、近等分轮转、容量耗尽区分与熔断三态；端到端脚本验证了三种策略、容量等待与故障转移，两轮压测与 A/B 结果见 [09 · 测试与性能实验](09-testing.md) 9.9 / 9.10。
