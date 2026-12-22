# 18 · V2 技术方案：分布式请求调度

> **定位**：V1 解决了“把请求选到一个可用 Worker 上，并在过载/故障时尽量不失败”。
> V2 解决的是**全局调度**：多个网关、多个模型池、多个租户同时竞争有限 GPU 时，
> 由谁先执行、排在哪个队列、允许多少并发、坏节点如何隔离、压力大时如何有序降级。
>
> 本文档基于当前代码真实边界撰写，并经过代码一致性、分布式系统、LLM Serving/GPU 三个视角的评审修正。

## 18.0 前提、边界与兼容策略

1. **协调存储边界（重要）**：V2.0 的队列、分层租约、选主与共享状态使用**单主（非 Cluster）Redis**
   （当前部署即 standalone Redis，可通过主从/Sentinel 做高可用）。所有 Lua 脚本涉及多个 key，
   Redis Cluster 模式下会因跨 slot 失败；V2.0 明确不支持 Cluster，Cluster 适配列入 V2.x（见 18.7）。
2. **Worker 单模型假设**：当前 `WorkerRegistration` 一个 Worker 只服务一个 `model`；V2 沿用该假设。
   单 Worker 多模型需要按模型拆分租约/评分，不在本次范围。
3. **渐进发布**：`priority`、`queue`、`limits`、`ejection`、`degradation`、`metrics.gpu` 等能力各自带开关，
   默认关闭时回退到 V1 行为；先在本机 Mock + 真实 vLLM 两副本压测验证，再逐项开启。
4. **V1 现状修正**：V1 在指标过期时只是把 `Q/K/T` 置 0、仅按虚拟并发计算（**没有惩罚陈旧指标**，
   缺失快照还被当作可用），因此陈旧空闲 Worker 可能被高估；V2 将其作为必须修复的问题（见 18.3.5 / 18.3.7）。
   另外 V1 的网关只记录了 Micrometer TTFT 定时器（流式首帧）和请求总时长，**没有每请求 TPOT 观测，
   也没有跨网关 EWMA**；这些是 V2 新增基础设施。
5. **不重复造推理引擎**：优先级只影响网关侧准入/排队顺序；不假设 vLLM 能抢占已运行的解码请求。

## 18.1 现状与差距（V1 → V2）

| V2 能力 | V1 已有 | V2 需要补齐 / 修正 |
| --- | --- | --- |
| 多实例负载均衡 | Round Robin / Least Loaded / LLM-aware；近等分轮转；Redis 虚拟并发 | 容量权重（weight 同时作用于评分与有效并发）、请求成本预估、全局一致近期指标（共享 EWMA）、冷启动渐进放量 |
| 请求优先级 | 无 | 优先级分类（P0–P3）、租户策略与 Header 校验、全局排序、Aging 防饥饿、高优保留额度（按原始优先级判断） |
| 动态请求队列 | 容量满时网关内每 50ms 重试调度最多 3s（无队列、无公平性、无跨实例协调） | 分布式有界优先队列、每优先级/租户公平、显式状态机、幂等、过期清理、内存/字节背压、ETA、跨网关出队 |
| 并发限制 | 每 Worker 的 Redis ZSET 租约（`maxConcurrency`） | 分层租约（租户 → 模型 → Worker）原子获取/释放、P0/P1 保留额度、租约确认与续租、失败重绑 |
| 故障节点剔除 | `/health` 抓取、`DRAINING`、熔断 OPEN 过滤、Reconciler 健康状态 | 明确唯一权威状态与优先级；SUSPECT/EJECTED 轻量叠加；共享剔除与指数退避（带计数持久化）；Panic 阈值只限制质量类剔除；心跳字段与静态 Worker 豁免 |
| 熔断和降级 | 自研三态熔断器；Redis 不可用时限流/租约本地降级；指标过期时仅退化为虚拟并发评分（**未惩罚陈旧指标**，见 18.0） | 显式错误分类表、按模型阈值、中性结果、重试预算与租约重绑；L0–L3 降级阶梯（唯一写者、迟滞、优先级策略）、手动覆盖 TTL、Redis 不对称分区处理 |
| 基于 GPU 显存和队列长度的路由 | vLLM `kv_cache_usage_perc`、`num_requests_waiting`、累计平均 TTFT | 用 **vLLM KV 池** 而非 DCGM 设备空闲显存做请求级可行性；DCGM 仅用于设备健康/异常；请求成本与输出长度估计；近期 EWMA；等待时间估计（谨慎，默认权重 0）；prefix cache 语义说明 |

**V1 可复用**：Redis 原子租约思路、ZSET/TTL、网关 Reactor 非阻塞链路、`WorkerCircuitBreakerService`、
`loadtest.py` 多档位持久连接压测、`verify_platform.py` 68 项回归。

## 18.2 总体架构

```mermaid
flowchart TB
    C["Client / OpenAI SDK<br/>Authorization + X-InferMesh-Priority"] --> GW["Gateway 实例<br/>认证 · 限流 · 优先级校验 · 成本预估 · AdmissionContext"]
    GW --> ADM{"Admission Pipeline"}
    ADM -->|"1. 快速路径: 调度 + 分层租约"| SCH["Scheduler v2<br/>Filter → Score → Pick"]
    SCH -->|"成功"| PROXY["SSE Proxy → Worker"]
    SCH -->|"无合格 Worker"| REJ1["立即 503"]
    SCH -->|"合格但容量满"| Q["全局等待队列<br/>Redis: 优先级/租户子队列 + 元数据"]
    ADM -->|"队列满 / 超截止时间 / 降级拒绝"| REJ2["429/503 + Retry-After"]
    Q --> DISP["Leader Dispatcher（CAS 选主 + fencing）"]
    DISP -->|"原子: 出队 + 分层租约 + meta=ADMITTED"| RES["Redis<br/>leases · limits · result"]
    RES -->|"Pub/Sub 通知 owner + owner 批量回查兜底"| OWNER["Owner Gateway<br/>校验 + 代理"]
    OWNER --> PROXY
    subgraph INPUTS["调度输入（周期采集 + 共享 EWMA）"]
        WM["Worker /metrics<br/>running · waiting · kv_cache · 原始直方图"]
        GPU["vLLM KV 池容量/使用率<br/>+ DCGM 设备健康（仅异常信号）"]
        OBS["网关请求观测<br/>TTFT/TPOT EWMA（共享存储）"]
    end
    CACHE["调度缓存<br/>WorkerSnapshot + MetricState + 共享 EWMA"] --> SCH
    CACHE --> DISP
    WM --> CACHE
    GPU --> CACHE
    OBS --> CACHE
    subgraph SAFETY["容错与降级"]
        HEALTH["生命周期状态(控制面权威)<br/>+ SUSPECT/EJECTED 叠加"]
        CB["熔断器 + 中性结果 + 重试预算"]
        DEG["降级阶梯 L0-L3（Leader 唯一写者）"]
    end
    HEALTH --> SCH
    CB --> SCH
    DEG --> ADM
    DEG --> OWNER
```

### 请求生命周期

1. **入口**：认证/限流（沿用 V1）→ 生成**服务端内部 `requestId`（ULID）**（客户端 `X-InferMesh-Request-Id`
   仅用于追踪，不参与租约/队列键，避免不同客户端复用 ID 互相覆盖）→ 解析租户策略与优先级 →
   校验 `prompt_tokens + max_tokens <= maxModelLen` → 估算 prompt/期望输出 Token 与 queuedBytes →
   构造 `AdmissionContext`。
2. **快速路径**：Scheduler v2 计算候选（Filter → Score → Pick）→ **一次 Lua** 原子获取分层租约
   （租户、模型、Worker）→ 成功则直接代理，不增加额外 RTT。
3. **排队路径**：仅当“存在合格 Worker 但**所有**合格候选的 Worker 租约都满”（先修复 V1 的
   `maxPickAttempts` 截断语义：候选遍历不得在还有空闲 Worker 时判定容量耗尽）→ 入全局队列；
   若队列配额/降级策略/截止时间不许则返回拒绝。
4. **出队**：Leader 以受控的 lookahead 选择请求与候选 Worker，执行**认领 Lua**：
   校验状态/截止时间/owner 存活 → 分层租约占位（按失败码决定换 Worker/跳过租户/终止模型）→
   出队并写 `meta.state=ADMITTED`、`meta.workerId`、`attempt` 与 result → Pub/Sub 唤醒 owner。
5. **Owner 代理**：owner 在本地复核降级级别、Worker 本地熔断/剔除状态（可用 NACK 协议重新入队）；
   确认租约（将认领短 TTL 转为运行租约），代理期间周期续租；完成后释放全部层租约、写 EWMA 观测。
6. **失败**：首 Token 前失败在重试预算内尝试另一 Worker（**租约重绑**：保留租户/模型层，仅替换 Worker 层）；
   已输出 Token 后不透明重试，返回 `stream_interrupted`。

## 18.3 逐项技术方案

### 18.3.1 多实例负载均衡

1. **容量权重（weight）必须同时作用于并发上限**：注册信息新增 `weight`（默认 1.0）。
   Worker 的有效并发 `effectiveMax = max(1, round(maxConcurrency × weight × rampFactor))`，
   该值同时用于租约 Lua 的上限与评分归一化分母；否则 weight=2 的 Worker 会被评分视为半载却仍只能
   接 `maxConcurrency`，导致持续租约冲突。Round Robin 使用 SWRR（每网关局部近似，权重按整数比例），
   Least Loaded 按 `effectiveLoad / effectiveMax` 排序。
2. **冷启动渐进放量**：`READY` 后记录 `readyAtMillis`；`rampFactor = clamp(elapsed / rampDuration, minRamp, 1)`，
   `minRamp` 默认 0.1（避免时间 0 时除以 0）；租约上限与评分都用 `effectiveMax` 的同一值。
3. **请求成本预估**：
   - 入口校验 `promptTokens + maxTokens <= maxModelLen`（未设置 `max_tokens` 时使用模型默认上限，
     而不是把 `maxModelLen` 当作期望输出；超限直接 400）。
   - **最坏情况 KV 预留** 与 **期望输出（路由成本）** 分离：KV 预备用 `max_tokens`（显式值或配置上限）；
     路由成本用 `expectedOutputTokens`（模型/租户 EWMA 的实际完成 Token 数，初始回退 `min(maxTokens, cap)`），
     而非直接用 `max_tokens`（否则客户端常传 2048 会高估 10–30 倍）。
   - `predictedWork = promptTokens × α + expectedOutputTokens`，α（Prefill/Decode 相对成本）必须由目标模型
     压测标定，不是拍脑袋常数；误差只用于相对排序。
4. **共享近期指标（不再是纯本地 EWMA）**：
   - 网关在**流式请求**首帧/完成后记录 TTFT 与 TPOT；非流式请求只有总延迟，记入单独的
     `fullLatencyEWMA`，不混入 TTFT EWMA。
   - 每个 Worker 写入共享 `metrics:ewma:{workerId}`（Hash：`ttftSumMs/ttftCount/tpotSumMs/tpotCount/updatedAt`，
     按秒/批量 `HINCRBY` 上报，低频读取），Leader 用它生成全局一致的候选顺序；网关快速路径可结合本地
     观测（本地只做小幅偏差）但以共享值为准。Redis 不可用时退化到本地 EWMA。
   - **直方图增量**：保留原始 `_sum/_count` 与采样时间；重启（计数回退）时丢弃增量并重建基线；
     `deltaCount=0` 时保持现有 EWMA，不置 0；超过半衰期无样本才向累计值衰减。配置 α、半衰期、
     样本间隙重置。
   - 注意指标语义差异：vLLM V1 `inter_token_latency_seconds` 的 count 是 Token 间隔数（token 加权），
     与网关按请求的 TPOT 不同；二者分开存储/标注，不能直接混用。TTFT 已包含引擎内部排队，不要与
     等待时间项做重复加权（见 18.3.7）。

### 18.3.2 请求优先级

**级别**（数值越小越高）：

| 级别 | 含义 | 典型来源 | 共享池/保留策略 |
| --- | --- | --- | --- |
| P0 | 关键交互 | 租户白名单 + `X-InferMesh-Priority: 0` | 可使用高优保留额度（headroom） |
| P1 | 普通交互（默认） | 租户默认 | 可使用 headroom（按比例） |
| P2 | 批处理 | 租户或 Header `2` | 仅共享池；可被降级/队列优先丢弃 |
| P3 | 尽力而为 | 租户或 Header `3` | 仅共享池；最先丢弃 |

1. **解析与越权**：租户策略来自 API Key 配置：`default-priority`、`allowed-priorities`（如 `[0,1,2,3]`）、
   `max-inflight`、`p0-max-inflight`；Header 只能是租户允许集合内的值，否则按默认级别处理并记录指标。
   支持别名 `critical/high/normal/low/bulk` 映射到 0/1/1/2/3。
2. **全局排序**：优先级在全局队列中排序（18.3.3），不在单网关本地排序。
3. **Aging（防饥饿）**：统一公式（基于 Redis `TIME` 的服务器时间）：
   `effectivePriority = max(0, originalPriority - min(maxAgingSteps, floor(waitMs / agingStepMs)))`；
   排序键 `(effectivePriority, originalEnqueueTime)`，同有效优先级按原入队时间 FIFO。
   **Aging 只改变共享池的出队顺序，不赋予使用 P0/P1 headroom 的资格**（headroom 检查使用原始优先级，
   或把老化上限限制为 P1）。默认 `aging-step-ms=6000`、`max-aging-steps=2`，避免几秒内抹平等级差。
4. **Headroom 与租户上限**：
   - 每 Worker 预留 `max(1, ceil(headroomRatio × effectiveMax))`（仅当 `effectiveMax >= 2`；1 槽 Worker
     的低优可正常使用该槽，定义无保留），只能被原始 P0/P1 使用；P2/P3 可用上限为
     `effectiveMax - reserve`。建议拆分 `p0-reserve` 与 `p1-reserve` 比例，至少保证 P0 有独立余量。
   - 模型层/租户层也为 P0 提供豁免或保留，防止 P2/P3 先打满模型上限导致 P0 被模型层拒绝。
   - 每租户 P0 在途/排队上限（`p0-max-inflight`、队列 `p0-max-depth`），避免单租户占满高优。
5. **执行阶段**：优先级影响准入与出队顺序，不抢占已在 vLLM 内运行的请求。若 Worker 声明
   `supportsPriority`（注册时协商、目标 vLLM 版本支持 `--scheduling-policy priority`），可选透传
   `priority` 字段；默认不依赖，需压测验证引擎内部确实按优先级调度。
6. **可观测**：按 `model/priority/tenant` 记录入队、准入、拒绝、等待时间与到达—准入延迟。

### 18.3.3 动态请求队列

#### 关键前提

- **协调键统一使用可配置前缀**（`infermesh.redis.key-prefix`，控制面 `control-plane.registry.key-prefix`
  必须一致），下表以 `{p}` 表示前缀，默认 `infermesh:`。
- **V2.0 使用单主 Redis**；`queue/meta/lease/limit` 多键 Lua 不允许跨 Cluster slot。
- **现有 Worker 租约键保持不变**：`{p}worker:{workerId}:leases`（ZSET，member=`requestId`）。这样
  `InflightInspector` 与 Reconciler 摘流继续有效；V2 新增的租户/模型层使用独立键，Worker 层仍写入
  原键或兼容别名（见 18.3.4）。
- **Payload 留在 Owner Gateway 内存**，Redis 只存元数据（不存 Prompt/输出正文）。

#### 键与数据模型

| 键 | 类型 | 说明 |
| --- | --- | --- |
| `{p}queue:{model}:p{0..3}` | ZSET | 优先级队列；member=requestId，score=`enqueueServerMs` |
| `{p}queue:tenant:{model}:{priority}:{tenant}` | ZSET | 租户优先级子队列（`ZREMRANGEBYSCORE` 清理后 `ZCARD` 精确计数；用于配额、租户 DRR/轮转与入队排序） |
| `{p}queue:expiry:{model}` | ZSET | 过期索引；member=requestId，score=`deadlineServerMs`，用于有界清理 |
| `{p}queue:meta:{requestId}` | HASH | `model, tenant, priority, originalPriority, enqueuedAt, deadlineAt, ownerId, state, attempts, promptTokensEst, maxTokens, cost, queuedBytes, workerId, admittedAt, updatedAt`；TTL ≥ `maxWait + totalTimeout + 60s` |
| `{p}queue:result:{requestId}` | HASH | `workerId, strategy, admittedAt, attempt`；仅作通知提示，**meta 为状态权威**；TTL ≥ 队列等待 + 总超时 |
| `{p}gateway:alive:{ownerId}` | STRING | Owner 存活，TTL 15s，每 5s 续期；**ownerId = 进程唯一 ID**（`instanceId-uuid` 或 K8s Pod UID/主机名，不能仅用可重复的 `instanceId`） |
| `{p}dispatch:leader` | STRING | Leader `ownerId:epoch`；TTL 1s，续期用 CAS Lua（GET 相等才 PEXPIRE） |
| `{p}queue:dirty:{model}` | STRING | 合并 wakeup 的脏标记；有排队时才置位，Leader 每轮消费一次 |
| `{p}metrics:ewma:{workerId}` | HASH | 共享 EWMA 观测（18.3.1） |
| `{p}limit:tenant:{tenant}:inflight` | ZSET | 租户在途租约，member=requestId，score=expireAt |
| `{p}limit:model:{model}:inflight` | ZSET | 模型在途租约，member=requestId，score=expireAt |
| `{p}worker:{workerId}:leases` | ZSET | **沿用 V1**，Worker 层租约 |

> **Redis Cluster 说明**：以上多键 Lua 在 V2.0 要求单主 Redis。未来 Cluster 适配需引入统一 hash tag
> （例如所有模型相关键 `{m:<model>}:...` 并把跨模型租户计数改为按模型维度或两阶段补偿），并做
> 版本化双写/全量切换，不能直接改动现有 `worker:{id}:leases` 键（会使 `InflightInspector` 读到 0）。

#### 请求状态机与幂等

```text
QUEUED ──认领──> ADMITTED ──owner确认──> PROXYING ──> DONE
   │                 │                       │
   ├──超时/取消──> EXPIRED / CANCELLED        └──> FAILED（首 Token 前可重试/重绑）
   └──队列满/降级──> REJECTED（不写 meta 或立即删除）
```

- **入队 Lua 幂等**：先读 `meta`。若 `QUEUED` 且参数一致 → 返回幂等成功与原位置；若已 `ADMITTED`
  /`CANCELLED`/`EXPIRED`/`DONE` → 返回 `duplicate_admitted`/`duplicate_state`，**绝不重新 ZADD**；
  同一 requestId 不同参数（model/priority）→ 冲突错误。幂等窗口覆盖客户端重试窗口。
- **状态权威**：`meta.state` 是唯一权威；`result` 可能过期，owner 以 meta 为准并回查/订阅。
- **取消/确认 CAS Lua**：`QUEUED` → 移除队列/租户队列/过期索引 + `CANCELLED`；`ADMITTED`/`PROXYING`
  → 置 `CANCELLED` 并返回 `workerId` 供 owner 释放分层租约；重复取消幂等。
- **requestId 唯一性**：协调键使用服务端 ULID `requestId`；客户端 `X-InferMesh-Request-Id` 存为
  `clientRequestId` 仅用于追踪与响应头。若未来提供幂等提交，按 `(tenant, clientRequestId)` 命名空间化。

#### 入队（Owner Gateway）

Lua 入队脚本原子执行（使用 Redis `TIME` 作为唯一时钟）：

1. 读取/校准服务器时间；检查 meta 状态与幂等；
2. 检查 `deadlineAt` 已过 → 拒绝；检查模型队列上限、租户队列上限、租户 P0 上限、**排队字节预算**
   （per-gateway / per-tenant，估算 `queuedBytes`）→ 超限拒绝；
3. `ZADD` 优先级队列、租户队列、过期索引；写 meta（含 `state=QUEUED`）；
4. 设置 `dirty` 标记；返回 `serverNow`（owner 用于校准本地计时器，本地仅做容差计时）。

**队列满与保留名额**：队列满时不能因为 P2/P3 填满而拒绝 P0/P1——P0/P1 有保留队列名额
（`queue.reserved-high-ratio`），或队列满时优先淘汰/拒绝最低优先级请求，返回拒绝码（见下表）。

**队列内存背压**：Prompt 正文留在 owner 内存，入队仅按条数不够；必须同时限制每网关/每租户的排队字节
（`queue.max-queued-bytes-per-gateway`、`per-tenant`），L1/L2 降级也将排队内存高水位纳入触发条件；
压测覆盖大 Prompt 混合场景。

#### 出队（Leader Dispatcher）

**选主与 fencing**：

- 任一网关通过 `SET {p}dispatch:leader {ownerId}:{epoch} NX PX 1000` 竞争；每 300ms 以 CAS Lua 续期
  （GET 等于自己的值才 PEXPIRE）；续期失败立即停止本轮调度、自降级，并通过所有权检查避免旧 Leader
  写 result/降级状态（状态写入带 epoch 校验或依赖原子 ZREM 防重复准入）。
- 单 Leader 每 10–25ms 运行；合并 wakeup：租约释放仅当模型存在排队（dirty 标记）时触发；Leader
  维护活跃模型集合，不扫描空模型。若单 Leader 吞吐不足（理论上限 `batch/dispatch-interval`，如
  32/25ms≈1280/s；实际受 Redis 延迟约束），按模型哈希分片多 Leader（后续阶段）。
- Owner 端等待结果：订阅自己的 `{p}admit:{ownerId}` 频道 + **批量回查**（每 50–100ms 用 pipeline/MGET
  查自己名下所有等待请求的 meta/result，避免每请求一个 GET 放大到数万 QPS）；收到结果后按
  requestId 幂等处理。

**候选与公平出队（避免队头阻塞）**：

1. Leader 为本轮涉及的模型刷新共享状态（健康/剔除/EWMA/KV 池/降级等级），计算合格候选 Worker
   顺序（最多前 `lookahead-candidates` 个，如 4 个；不在 Lua 内遍历全量 Worker）。
2. 每优先级类内支持**租户轮转/DRR**：维护每个模型每个优先级下的活跃租户集合与游标（Redis Hash，
   带 maxBurst，跨 Leader 切换持久），避免单租户/单网关灌满 FIFO 让其他租户等满 maxWait。
3. **受控 lookahead（K 个候选，默认 8）**：按 `(effectivePriority, originalEnqueueTime)` 顺序检查队头
   并跳过以下请求（不阻塞后续）：
   - 已过期 → 清理并计 `queue_expired_total`；
   - Owner 心跳 `SUSPECT`（见下）→ 跳过但不删除；
   - 请求 KV 需求（最坏情况 `prompt+max` × `kvBytesPerToken`）超过当前所有 Worker 的最大 KV 池
     → 归入 `oversized` 通道并最终返回 400/413 `context_length_exceeded`，不阻塞队列；
   - 租户/模型限额已满 → 跳过该租户请求（租户限额不终止模型），继续 next；只有模型限额满才终止该模型本轮。
4. 对选中请求执行**认领 Lua**（`claim`），入参：`requestId`、候选 Worker 列表、每个候选的
   `effectiveMax`/headroom 参数、leader epoch、允许的优先级（降级等级）；脚本原子执行：
   - 校验 meta 状态为 `QUEUED`、未过期、owner 存活（两阶段判断见下）、降级等级允许该优先级；
   - 清理/检查各层租约计数（租户/模型/Worker；Worker 层沿用 V1 键）；失败返回明确错误码：
     `TENANT_LIMIT`（换下一个请求/租户，不终止模型）、`MODEL_LIMIT`（终止该模型本轮）、
     `WORKER_FULL`（换下一个候选 Worker）、`STALE`（已取消/过期，清理后继续 lookahead）；
   - 全部成功：`ZREM` 队列/租户队列/过期索引并原子更新租户计数 → 写入 meta（`state=ADMITTED`、
     `workerId`、`attempt`、`admittedAt`）→ 写入分层租约（**认领阶段短 TTL**，见 18.3.4）→
     写 result（提示）→ `PUBLISH {p}admit:{ownerId}`。
   - 脚本不在内部循环大量元素；单次 lookahead ≤ K，时间预算监控 Redis slowlog 与 Lua P99。
5. **Owner 复核与 NACK**：Owner 收到准入后按本地视角复核降级等级/Worker 熔断/剔除；如判定不应代理，
   调用统一 NACK Lua（释放本次各层租约并保持 meta 为 QUEUED、保留原 `originalPriority/enqueuedAt`，
   `attempt+1`，超过 `max-admission-attempts` 则失败），Leader 下一轮重选；防止 Leader 与 Owner
   视图短暂不一致导致打到已摘除节点或占租约不放。
6. **通知与回查**：Pub/Sub 低延迟提示 + owner 批量回查；结果 TTL ≥ 队列等待 + 总超时；owner 长时间
   GC 后仍能从 meta 获知状态；重复通知幂等。

**Owner 存活两阶段**：

- `alive` TTL 15s（每 5s 续期）。心跳缺失首次仅标记 `SUSPECT`，Leader **跳过**其请求但不删除，
  超过宽限期（如 3 个 TTL = 45s 或配置 30s）才 `DEAD` 并清理（移除队列/计数/过期索引并计
  `owner_expired_total`）；避免一次 Redis 抖动误删存活网关的请求。
- Owner 发现自己的 meta 被删或已终态时立即结束本地等待返回 503，不等到 maxWait。

**队列过期与配额维护**：

- 过期索引 `queue:expiry:{model}` 提供有界清理：入队时可按 `ZRANGEBYSCORE -inf now LIMIT 0 100` 清理
  过期项；Leader 每轮也做有界清理；不依赖恰好扫到队头。
- 租户队列计数用 `ZREMRANGEBYSCORE` 后 `ZCARD`（精确），不用无 TTL 的 Hash 计数器（任一释放路径
  漏减会永久泄漏）；深度与降级判断用清理后的活跃计数。

**队列满/超时/降级拒绝契约（统一）**：

| 场景 | HTTP | `error.type` | `error.code` | 额外 |
| --- | --- | --- | --- | --- |
| 租户 RPM 限流（现有） | 429 | `rate_limit_exceeded` | `rate_limit_exceeded` | `Retry-After: 1` |
| 队列容量满（含保留名额耗尽） | 503 | `service_unavailable` | `queue_full` | `Retry-After`（按 ETA 估算，1–5s） |
| 队列等待超时/截止 | 503 | `service_unavailable` | `queue_timeout` | `Retry-After: 1` |
| 无合格 Worker | 503 | `service_unavailable` | `no_available_worker` | 可选 `Retry-After: 1` |
| 熔断全部打开 | 503 | `service_unavailable` | `circuit_open` | 可选 `Retry-After` |
| 降级策略拒绝 | 503 | `service_unavailable` | `degraded_l1` / `degraded_l2` / `degraded_l3` | `Retry-After` |
| 上下文超限/显存池无法容纳 | 400 | `invalid_request_error` | `context_length_exceeded` | — |

**截止时间语义**：以网关收到请求的服务器时间 `t0` 为基准，`hardDeadline = t0 + min(queue.maxWaitMs, clientTimeoutMs)`；
客户端超时用相对毫秒 Header（如 `X-InferMesh-Queue-Timeout-Ms`，可选），不使用客户端绝对时间；
排队等待从首 Token/总超时预算中扣除，`firstTokenTimeout` 与 `totalTimeout` 按剩余预算计算，剩余不足
最小预填充预算直接失败；meta 存服务器 `deadlineAt`；owner 本地计时器以 `serverNow` 校准并加容差。

**取消、崩溃与竞态**：全部通过 18.3.3 状态 CAS Lua 与 meta 权威解决；关键不变量：
①每个请求最多一个有效准入；②各层 in-flight ≤ 上限；③queue + inflight + rejected/expired 守恒；
④每个 admitted 终态可达（DONE/CANCELLED/FAILED/EXPIRED）。

### 18.3.4 并发限制

| 层级 | 作用 | 上限来源 | 超限行为 |
| --- | --- | --- | --- |
| 租户 in-flight | 保护 GPU 免受单租户长请求占满 | API Key 配置 `max-inflight`（默认应 ≤ 总容量，给出标定公式） | 队列等待（若无队列则 429/503） |
| 租户 P0 in-flight | 防单一租户占满高优 | `p0-max-inflight` | 高优排队/429 |
| 模型 in-flight | 防模型池整体过载 | 模型/部署配置 `model-max-inflight` | 入队等待 / 降级 |
| Worker 租约 | 每副本真实并发上限 | `effectiveMax = max(1, round(maxConcurrency × weight × ramp))` | 选下一个 Worker / 入队 |
| 高优保留（headroom） | P0/P1 不被批处理饿死 | `p0-reserve` / `p1-reserve`（或 `headroomRatio`，当 `effectiveMax>=2` 时 `max(1, ceil(...))`） | 低优用 `effectiveMax - reserve` |
| 入口 RPM | 控制到达速率 | 现有 Redis 令牌桶 | 429 `rate_limit_exceeded` |

1. **原子获取**：在单主 Redis 下，使用**一个 Lua** 检查并写入租户/模型/Worker 层 ZSET（清理过期 →
   检查计数与 headroom → 全部满足才写入）。失败返回明确码（`TENANT_LIMIT`、`MODEL_LIMIT`、`WORKER_FULL`），
   绝不允许“部分占用”。回滚/释放脚本按 `requestId` 各层 `ZREM`，幂等。
2. **租约生命周期（修复 TTL 与长流式冲突）**：
   - **认领预占**：Leader 认领时写短 TTL（如 `claim-ttl-ms=15000`），meta 记 `ADMITTED`；
     owner 开始代理时调用 `confirm` Lua 将租约延长为运行 TTL（如 `lease-ttl-ms=60000`）。
   - **运行续租**：owner 在流式/长请求期间每 `lease-ttl/3`（20s）调用 `renew` Lua（仅当请求仍是
     PROXYING 且 owner 匹配）续期；请求结束/取消调用 `release` 释放全部层。
   - 崩溃时：owner 在 `claim-ttl` 或 `lease-ttl` 内自动过期回收；默认 `lease-ttl-ms=60000` 替代 V1 120s，
     兼顾崩溃回收速度与续租开销。`renew` 与流式空闲/总超时配合；`lease_expired_total{phase}` 指标。
   - 多网关/本地降级模式下租约不在 Redis 时，控制面 `InflightInspector` 无法感知；V2 将
     `InflightInspector` 的“Redis 不可用”与“确实为 0”区分（返回 `UNKNOWN`），Reconciler 对
     `UNKNOWN` 视为仍有在途直到 `drainMaxWaitMs` 并告警；网关降级期间应在本地记录并暴露活跃数。
3. **权重/headroom 与并发一致**：见 18.3.1/18.3.2；模型层/租户层也为 P0 提供保留或豁免，避免 P2/P3
   先打满模型/租户上限而拒绝 P0。默认值必须与容量挂钩（示例：2×8 容量时 tenant 默认 16、model 默认 16），
   不能给 64/256 这类无意义的“无限制”默认值。
4. **租约重绑（重试专用）**：首 Token 前需从 Worker A 换 B 时，使用 `rebind` Lua：保持租户/模型层成员
   与 requestId 不变，仅移除 A 的 Worker 层并尝试 B；失败则保持队列等待或按原优先级/原 enqueueAt
   重新入队（attempt+1），释放回滚；避免双占或丢优先级。

### 18.3.5 故障节点剔除

**权威状态与优先级（避免控制面与网关两套状态冲突）**：

| 层 | 状态 | 权威方 | 说明 |
| --- | --- | --- | --- |
| 生命周期/就绪 | `STARTING → READY ↔ UNHEALTHY → DRAINING → TERMINATED`（现有） | 控制面 Reconciler | 现有 `/health` 轮询与发布；V2 将连续失败阈值与去抖对齐（例如连续 2 次失败标 UNHEALTHY，或先 SUSPECT 再 UNHEALTHY，避免单次抖动） |
| 质量/传输叠加态 | `READY` 上叠加 `SUSPECT` / `EJECTED`（本地 + Redis 共享） | 网关 | 控制面状态仍为 READY 时不改写生命周期；仅影响调度 |

**统一资格判定（单一函数，优先级明确）**：
`eligible = 生命周期==READY && !draining && !ejected && !circuitOpen && metricsState==OK && !localSuspect`
其中 hard failure（生命周期 UNHEALTHY/DRAINING、连接拒绝、fatal XID、连续主动探测失败）永远排除；
SUSPECT/EJECTED 是自动临时叠加，不改控制面期望副本。现有 V1 把 `snapshot.available=false`（单次
health 失败）当不可用、缺失快照当可用：V2 统一为 `MetricState = OK/MISSING/STALE/PARSE_ERROR`，
**MISSING/STALE 不再当空闲**（视为 unknown，按虚拟并发降级且禁止打分偏好）。

**共享剔除与指数退避**：

- `{p}ejection:{workerId}` 存 Hash/JSON：`count, until, reason, reporter, nextProbeAt, updatedAt`，
  TTL ≥ `maxEjectionTime + successWindow`（保证过期不丢计数）；写入用单条 Lua（基于 Redis `TIME`）
  原子递增退避 `min(max, base × 2^(count-1))`（默认 10s → 20s → 40s → … → 300s），成功窗口
  （成功探测/成功服务 30s）后由重置者清零。
- **多网关共识**：单个网关的传输错误先本地 `SUSPECT`（不立即全局剔除）；达到阈值或多网关确认
  （Redis 计数）再 `EJECTED` 共享。半开探测用共享锁 `SET NX PX`（最多 2 个探测名额）+ 抖动，避免惊群；
  探测成功只重置一次。熔断器从共享剔除/健康读取，不再维护互相冲突的两套独立状态（本地保留快速路径缓存）。
- **Panic 阈值修正**：硬失败（连接拒绝/探测失败/致命 XID/DRAINING）永远排除，不受 panic 影响；
  panic 仅限制“质量类/被动熔断”的继续剔除并触发 L1/L2 降级告警。采用池大小感知规则：
  `min-healthy-workers`（默认 1），“可剔除到只剩 1 个健康 Worker”；`maxEjectionPercent` 仅对
  大池生效，2–3 副本池按 minHealthy 规则处理。共享 GPU 致命 XID 同时影响同卡多个 Worker 时，
  应全部排除并升级降级/告警。
- **心跳/注册陈旧**：`WorkerRegistration` 新增 `heartbeatAtMillis`、`readyAtMillis`（现有 `updatedAtMillis`
  与实际 `lastHeartbeat` 语义不清，Reconciler 仅 >10s 才刷新）；发布时使用 `lastHeartbeat`；网关 TTL
  需大于“10s 心跳刷新 + 1.5s 对账周期”并留余量（建议 20–30s）；**静态配置 Worker 豁免 TTL** 或由本地
  刷新心跳，避免永久过期。WebSocket/长轮询？不需要，周期性注册表刷新足够（当前 2s）。
- 控制面 `Reconciler` 的 health 去抖、告警与恢复纳入 18.8。

### 18.3.6 熔断和降级

#### 错误分类表（重试、熔断、指标语义分离）

| 上游情况 | 客户端可重试？ | 熔断器记账 | 备注 |
| --- | --- | --- | --- |
| 连接失败 / 连接超时 / 响应超时 / 首 Token 超时 | 是（首 Token 前，受重试预算） | 失败 | 仅首 Token 前可换 Worker |
| 上游 5xx（500/502/503/504） | 是（首 Token 前，受预算） | 失败 | 释放并重绑 Worker 租约 |
| 上游 408 | 是（受预算） | 失败 | 超时语义 |
| 上游 429 | 是（首 Token 前，受预算，最多一次） | 失败（tag `upstream_429`） | 与现有 V1 一致：429 当前可重试且计失败；单独 reason 便于告警 |
| 上游其他 4xx（400/401/403/404/422 等） | 否（直接透传） | **中性**（不记成功也不记失败） | V2 新增中性结果；V1 目前记成功 |
| 客户端取消 / 断开 | 否 | 中性 | 释放租约，不惩罚 Worker |
| 已输出 Token 后流中断 | 否（SSE `stream_interrupted`） | 失败 | 不透明重试 |

- 熔断器增强：按模型覆盖阈值（`circuit-breaker.overrides.<model>`）；慢调用阈值可按模型或相对该
  Worker EWMA 倍数（>3× 且 > 绝对值）；`minimum-successes-to-close` 与半开窗口；记录失败原因 tag。
- **重试预算**：本地每网关令牌桶（保守上限 `retry-budget-ratio=0.05` 入口请求数）与 Redis 全局预算
  （按模型，1s 窗口，best-effort）取小；Redis 不可用时回退本地并标记降级。预算耗尽返回初始错误并计
  `retry_budget_exhausted_total`；不把预算消耗计入客户端可见重试。
- **重试执行**：使用 18.3.4 的 `rebind` Lua 替换 Worker 层租约；无可用 Worker 时按原优先级/原
  `enqueuedAt` 回队（attempt+1，超过 `max-admission-attempts` 失败），不重新从头排队。

#### 分级降级阶梯（Leader 唯一写者）

| 级别 | 进入条件（连续 enterWindows 个评估窗口，窗口 5s；或手动） | 准入策略（按**原始**优先级） |
| --- | --- | --- |
| L0 正常 | — | 全部允许 |
| L1 轻度 | 队列深度 > 阈值 或 p95 TTFT > SLO 或 可用 Worker/期望副本 < 80% | P3 拒绝；P2 仅入队/限制队列配额；P0/P1 正常 |
| L2 严重 | L1 持续（`l2-sustain-window`，如 30s）或 可用 Worker/期望 < 60% 或 队列 > 2× 阈值 或 KV 池广泛紧张 | P2/P3 拒绝（含清理已在队低优）；P1 允许但队列配额收缩；P0 正常并使用保留额度 |
| L3 紧急 | 可用 Worker = 0 或 手动/严重故障 | 仅 P0 可尝试；其余拒绝；无任何合格 Worker 时全部 503 |

- 说明：L2 保留 P1（默认级别），避免默认流量在 L2 被全部拒绝；L3 仅 P0（原提案 L2 拒绝 P1 的冲突已修正）。
- **唯一写者与状态**：由 Leader（按 epoch/fencing）计算并写 `{p}degradation` Hash
  （`level, since, reason, enterStreak, exitStreak, epoch, ownerId, updatedAt`）；其他网关只读，
  避免多网关各自覆盖。Redis 不可用时各网关本地按相同规则评估并冻结等级，标记 `coordination-degraded`
  （这是独立状态，不等于 L3）。手动覆盖通过 `POST /internal/degradation/override` 设置带 TTL 的强制级别。
- **迟滞**：进入/退出均需连续窗口（进入默认 2 个窗口，退出默认 4 个窗口）；状态转换表唯一化，
  删除“L1 持续 30s”与通用窗口的冲突表述（`l2-sustain-window` 为 L1→L2 的独立条件）。
- **准入策略联动**：claim Lua 与 owner 在代理前都检查允许优先级（防降级升级后已排队/已认领的 P2/P3
  继续放行）；升级时 Leader 清理队列中不允许优先级的请求并返回 `degraded_l*`。
- **Redis / Prometheus 依赖**：
  - Redis 不可用：`coordination-degraded` 模式使用**保守静态容量**（每网关配置
    `fallback-max-concurrency`，默认按总容量 / 期望网关数 / 2 留余量；不使用不可靠的 activeGateway 动态值），
    本地有界优先队列 + 本地租约；检测到恢复后进入 drain 门：有本地 in-flight 的网关暂停接受共享准入，
    待本地请求清零（或回填 Redis 预留租约）后再开放，避免“半分区”两套账本双放量。
  - Prometheus 不可用/指标陈旧：调度使用共享 EWMA + 虚拟并发；KV 池可行性只用 vLLM `/metrics`
    上次有效值；GPU 健康信号未知时不升级剔除（不误杀），记录 unknown 指标。
- **与 Autoscaler 联动**：L1/L2 期间若 GPU 可用可加速扩容；L3/无 GPU 时告警并停止无效扩缩容；
  “可用 Worker 下降”基线取控制面期望副本（排除计划 DRAINING）。

### 18.3.7 基于 GPU 显存和队列长度的路由

#### 正确使用显存：vLLM KV 池而非 DCGM 设备空闲显存

V1/初稿的 `gpuFreeBytes` 请求级过滤是错误的：vLLM 启动时按 `--gpu-memory-utilization` **预分配**
KV Cache 池（本仓库同一 8GB GPU 上两副本分别为 0.55/0.30），此后设备 free 基本恒定且很小，与
请求级 KV 可用量无关；同卡多 Worker 共享设备 free 也无法区分。

**正确模型**：

1. **注册/模型配置**（`WorkerRegistration`/`WorkerEntity`/schema/API 扩展）：
   `kvPoolBytes`（vLLM 启动日志 “GPU KV cache size” 或由 `gpu_memory_utilization` 减权重/激活估算，
   允许显式覆盖）、`kvBytesPerToken`（由实际模型配置计算：`2 × layers × kvHeads × headDim × kvDtypeBytes`，
   覆盖 MLA/sliding-window 等特殊模型需配置 override；**按服务模型配置而非名字**，仓库 `qwen-7b`
   实际是 Qwen2.5-0.5B：24/2/64/fp16 ≈ 12 KiB/token）、`blockSize`、`tpSize`、`prefixCachingEnabled`、
   `gpuUuids`/`node`/`pod`。
2. **请求级 KV 可行性**：
   `requiredTokens = promptTokens + maxTokens`（显式或模型默认上限，未设置不得当作 maxModelLen 期望输出）；
   按 block 取整 `requiredBlocks = ceil(requiredTokens / blockSize)`；
   `kvFreeBytes = kvPoolBytes × (1 - kv_cache_usage_perc) `（若引擎提供 free blocks 优先使用；
   **prefix caching 开启时 `kv_cache_usage` 含可驱逐块**，高使用率不代表无法接纳，因此该检查是保守/软条件，
   阈值可配 `kv-safety-margin=0.1`，不能把 `kv_cache_usage>0.95` 当无条件硬过滤；记录
   `prefixCachingEnabled` 并在压测中验证）。
   TP 场景按每 GPU 的 KV 分片取最小值；同卡多 Worker 各自有独立预分配池，按 Worker 分别计算，不合并设备 free。
   若请求 `required > 任一候选 worker 的 kvPoolBytes × (1-margin)` 则拒绝 `context_length_exceeded`，
   不进入队列；超过当前所有空闲池则按 lookahead 跳过/回队，避免队头阻塞。
3. **DCGM 的定位（不是请求级显存准入）**：仅用于设备/节点健康与异常检测（同卡共租、显存泄漏、
   启动 OOM、致命 XID、ECC、MIG 边界）与容量规划/告警。具体契约：
   - 指标：`DCGM_FI_DEV_FB_FREE`/`DCGM_FI_DEV_FB_USED` 单位为 **MiB**（转换为字节）；`DCGM_FI_DEV_GPU_UTIL`
     是粗粒度采样百分比；`DCGM_FI_DEV_XID_ERRORS` 是“最近一次 XID”gauge（0=无，驱动重载重置），
     不能非零即判故障——仅对配置的致命码集合（如 48/63/64/74/79/94/95/119/120）触发，并锁存直到
     ack/重启；良性码（13/31 等）不触发。
   - Worker→GPU 映射通过 `gpuUuids`/Pod UID/namespace/container 标签（DCGM exporter 提供的
     pod/namespace/container 标签或 PodResource），**不依赖 nvidia.com/gpu 的设备序号**；MIG 在 V2 不支持，
     显式排除/标记；同卡多 Worker 聚合为 min-free/max-util/any-XID。
   - 采集：Prometheus 查询必须检查样本时间戳与 `up`（默认 5m lookback 会把已死 exporter 的旧值当新值），
     或用短 scrape interval（1–3s）的 DCGM job + 一次性批量查询所有 Worker GPU 并缓存；stale 则视为
     unknown，不触发剔除/降级。本地 Docker 无 DCGM 时 `memorySource=vllm-kv`，不启用设备级信号。
   - 评分中若使用设备显存/利用率，使用相对 READY 基线的增量（排除固定预分配/桌面占用）并默认低权重，
     需真实压测验证；不作为硬过滤。

#### 队列长度与等待时间（谨慎估计，默认权重为 0）

- 必须区分 **网关排队等待**（可由网关精确观测）与 **Worker 引擎排队**。V1 的
  `waiting × avgTTFT` 在 Continuous Batching 下不成立：`num_requests_waiting` 不是串行队列，
  chunked prefill 会把正在 prefill 的请求计入 running，`avgTTFT` 已含引擎排队；KV 池耗尽时的等待
  取决于 running 序列的 decode 完成，不是队头 prefill。
- V2 优先使用 vLLM 实际暴露的队列时间指标（如 `vllm:request_queue_time_seconds` 直方图增量；
  必须按目标 vLLM 版本做契约测试确认存在），否则使用经压测标定的吞吐模型：
  `waitEstimate ≈ f(max_num_seqs, max_num_batched_tokens, freeKvBlocks, measured prefill/decode token rates)`，
  不作为精确预测，只做相对排序；新评分项 `L`、`M` 默认权重 **0**，先在离线数据上计算预测等待与真实
  admission delay 的 MAE/秩相关，通过后再开启。
- 网关侧有全局队列时，**不要把网关队列长度喂给 Worker 评分**；Worker 评分只反映 Worker 侧状态。

#### 评分与 EWMA

```text
Score_i = w_q·Q_i + w_r·R_i + w_k·K_i + w_t·T_i + w_l·L_i(默认0) + w_m·M_i(默认0)
```

- `Q` 等待队列压力（`Q_i = min(1, waiting_i / max_num_seqs 或 queueCapacity)`；对 prefix cache
  可驱逐块敏感时软处理）、`R` 运行/虚拟并发压力（含成本与 `effectiveMax`）、`K` KV 池使用率（软）、
  `T` 近期 TTFT（共享 EWMA）、`L` Worker 等待估计、`M` 设备显存相对增量（默认 0）。
- **Filter 顺序**：生命周期 READY/非 DRAINING → 非 EJECTED/CIRCUIT OPEN → 指标状态 OK（MISSING/STALE
  不能当空闲）→ KV 池可行性（软/保守）→ 上下文上限校验；评分只在合格候选中排序。
- **近期延迟实现**：网关流式请求记 TTFT/TPOT；共享 EWMA Hash；vLLM 直方图增量按 18.3.1 语义处理
  （重启回退、零计数保持、V1/V0 指标名称兼容矩阵）；`PrometheusMetricsParser` 改为逐标签解析
  （按 `model_name`/engine 选当前 Worker 的 series，不跨标签求和；缺失必需指标标记 MISSING 而非 0；
  去掉宽松的 `>1.5 / 100` 启发式并做边界测试）。
- **Prefix 复用**：V2 不做前缀路由；`prefixCachingEnabled` 仅用于解释 KV 使用率与后续 V3。

## 18.4 技术选型与理由

| 领域 | 选型 | 为什么 | 备选与不选原因 |
| --- | --- | --- | --- |
| 协调存储 | **单主 Redis（必要时 Sentinel 高可用）** + Lua + ZSET | 已在栈内、毫秒级延迟、O(log N)、可把出队+分层租约合并为原子操作；Lua 精确控制状态机 | Redis Cluster：多键 Lua 跨 slot 复杂，V2.0 明确不支持（V2.x 做 hash-tag/版本切换）；Kafka/RabbitMQ：延迟/运维更重，无原子租约，HTTP 请求不需要持久化重放 |
| 调度器形态 | 内嵌 Gateway + Redis CAS 选主 Dispatcher（fencing epoch） | 无额外网络跳数；保留快速路径；单 Leader 简化全局顺序 | 独立 Scheduler 微服务：多一跳、SPOF/HA 复杂度；多 Leader 分片只在容量不足时后续引入 |
| 队列排序 | 优先级类 ZSET + 租户/网关 DRR/轮转子队列 + 受控 lookahead + 老化 | 防队头阻塞/单租户洪泛，同时保证高优与不饿死；O(K log N) | 单一全局 FIFO：无优先级/公平；严格优先级：批任务饿死；Redis Streams：适合审计，不解决多优先级/租约原子性 |
| 通知 | Pub/Sub 提示 + owner 批量回查 + meta 权威 | 低延迟且容忍丢通知；不依赖消息持久化 | 仅 Pub/Sub：丢消息/重连风险；每请求轮询 GET：QPS 放大 |
| 优先级协议 | 租户 API Key 策略 + `X-InferMesh-Priority` Header（别名/数字，越权降级）+ 默认 P1 | 保持 OpenAI 兼容；租户可治理 | 独立端点：破坏兼容；模型名前缀：语义污染 |
| 防饥饿 | 服务器时间 Aging（上限到 P1/不授予 headroom） | 简单可解释；避免老化绕过保留额度 | 严格优先级：饿死；WFQ/随机：实现复杂或尾延迟不可控（未来可叠加多租户 DRR） |
| 并发控制 | 分层 ZSET 租约单 Lua（租户/模型/Worker）+ 短预占+续租+重绑 | 跨网关一致、无死锁、TTL 回收、长流不断租；与现有 Worker 租约键兼容 | 本地 Semaphore：不能全局；单纯计数器无 TTL：泄漏；Redisson 锁：阻塞/粒度粗 |
| 故障剔除 | 控制面生命周期权威 + 网关 SUSPECT/EJECTED 叠加 + 共享退避 Hash + 共享探测锁 + Panic 规则 | 权限清晰、多网关收敛、避免误删/惊群；硬故障永远排除 | 仅 K8s Readiness：无质量信号；仅本地熔断：不共享；Envoy outlier：需 Sidecar/重构数据面（后续可选） |
| 熔断 | 延续自研 `WorkerCircuitBreakerService` + 错误分类/中性结果/按模型阈值 | 流式 TTFT 语义、与共享剔除联动；V1 已验证 | Resilience4j：进程内、流式/共享状态需二次适配；Sentinel：组件偏重 |
| 降级 | Leader 唯一写者 L0–L3 + 迟滞 + 手动 TTL + coordination-degraded 独立模式 | 有序牺牲、行为一致、可运维；避免 Redis 故障与业务过载混淆 | 仅 KEDA：无 GPU 时无法有序拒绝；仅熔断：无分级；多网关各自评估：互相覆盖 |
| 显存数据 | vLLM KV 池容量/使用率（请求级可行性）+ DCGM（设备健康/异常，非准入） | 符合 vLLM 预分配模型；DCGM 官方生态、低开销，补设备异常与共租 | DCGM 设备 free 做准入：模型错误（会误杀/失效）；nvidia-smi 每请求：开销/权限；自写 NVML：重复造轮子 |
| 近期延迟 | 网关观测（流式 TTFT/TPOT）+ 共享 EWMA Hash + 直方图增量（处理重启/零样本） | 低延迟响应负载；跨网关一致；不依赖 Prometheus 可用性 | 仅累计平均：V1 已实测偏差粘性；仅 Prometheus：强依赖且 lookback 陈旧 |
| 队列等待估计 | vLLM 实际 queue_time 指标优先；否则标定模型；新权重默认 0，先验证再启用 | 避免错误公式导致误路由；可度量（MAE/秩相关） | `waiting×avgTTFT`：Continuous Batching 下不成立 |
| 可观测 | Micrometer → Prometheus + 结构化日志 + 管理端点 + 一致性指标（Leader 任期、dispatch lag、重复/丢失准入、租约异常过期、owner 过期等） | 与现有栈一致，能验证不变量与告警 | 额外 APM 依后续需要再加 |
| 压测 | 扩展 `loadtest.py`（priority、多网关、队列、剔除、降级）+ `verify_platform.py` + 真实 Redis/Lua 单测 + 故障注入（Toxiproxy/Redis 延迟/主从切换） | 可复现 A/B + 确定性状态机测试 | 仅场景压测：无法覆盖崩溃窗口/竞态/时钟偏移 |

## 18.5 配置与接口草案

> 保留 V1 现有**扁平**调度器属性名（`infermesh.scheduler.waiting-weight` 等），不改成嵌套 `weights.*`，
> 以免破坏已有配置与 `GatewayController.schedulerStatus`；新增能力独立分组。

```yaml
infermesh:
  auth:
    api-keys:
      - key: ${INFERMESH_API_KEY}
        tenant: demo
        rpm: 600
        max-inflight: 16            # 租户在途并发上限（按总容量标定）
        p0-max-inflight: 4
        default-priority: 1
        allowed-priorities: [0, 1]  # 不允许该租户提交 P2/P3 或提升 P0
  priority:
    enabled: true
    aging-step-ms: 6000
    max-aging-steps: 2
    headroom-reserved-for: [0, 1]   # 仅原始优先级 0/1 可用保留额度
  scheduler:
    strategy: llm-aware
    waiting-weight: 0.20
    running-weight: 0.15
    kv-cache-weight: 0.20
    ttft-weight: 0.45
    queue-wait-weight: 0.0          # V2 新项，标定前默认 0
    gpu-memory-weight: 0.0
    tie-break-epsilon: 0.01
    max-pick-attempts: 3            # 注：V2 先修复候选耗尽语义（遍历全部合格候选或显式区分）
  queue:
    enabled: true
    model-max-depth: 1000
    tenant-max-depth: 200
    p0-max-depth: 64
    reserved-high-ratio: 0.2
    max-wait-ms: 30000
    max-queued-bytes-per-gateway: 134217728   # 128MiB
    max-queued-bytes-per-tenant: 33554432    # 32MiB
    dispatch-interval-ms: 25
    dispatch-batch-size: 32
    lookahead: 8
    leader-ttl-ms: 1000
    owner-heartbeat-ttl-ms: 15000
    owner-suspect-grace-ms: 30000
    tenant-max-burst: 8
  limits:
    enabled: true
    model:
      default-max-inflight: 16      # 应按容量标定，不设远超容量的默认值
    worker:
      headroom-ratio: 0.10          # effectiveMax>=2 时 max(1, ceil(max*ratio))
  reservation:
    enabled: true
    claim-ttl-ms: 15000
    lease-ttl-ms: 60000             # 运行期每 TTL/3 续租
    local-fallback-enabled: true
    fallback-max-concurrency: 4     # 协调降级时每网关保守容量
  ejection:
    enabled: true
    base-ms: 10000
    max-ms: 300000
    min-healthy-workers: 1
    max-ejection-percent: 50       # 仅对大池的质量类剔除生效
  degradation:
    enabled: true
    evaluation-interval-ms: 5000
    enter-windows: 2
    exit-windows: 4
    l2-sustain-window-ms: 30000
    queue-depth-threshold: 500
    ttft-slo-ms: 1500
  metrics:
    gpu:
      source: dcgm                 # dcgm | prometheus | none
      scrape-interval-ms: 3000
      stale-after-ms: 15000
      fatal-xids: [48, 63, 64, 74, 79, 94, 95, 119, 120]
  model:
    kv:
      safety-factor: 1.2
      reserve-headroom-ratio: 0.1
      expected-output-cap: 512
```

### 管理 API / 诊断（建议，需同时补齐 Gateway 与 Control-Plane 代理路由）

| 接口（Gateway `/internal`，经控制面 `/admin/gateway/*` 代理） | 说明 |
| --- | --- |
| `GET /internal/queue/status?model=...` | 各优先级/租户队列深度、最老等待、字节数、Dispatcher 身份/epoch、last dispatch lag |
| `GET /internal/degradation` | 当前级别、原因、窗口计数、epoch、最近变更 |
| `POST /internal/degradation/override` | 手动设置级别/解除（Admin Key，`ttlMs` 自动过期，写 epoch） |
| `POST /internal/workers/{id}/eject` | 手动剔除（原因/时长，用于演练） |
| `GET /internal/workers` | 扩展字段：生命周期 + SUSPECT/EJECTED、剔除原因/到期、MetricState、EWMA TTFT/TPOT、KV 池 free/total、`waitEstimate`、GPU 健康、降级/队列视角 |
| 请求头 | `X-InferMesh-Priority`；`X-InferMesh-Queue-Timeout-Ms`（可选相对值）；响应头加 `X-InferMesh-Queued-Ms`（需 `ProxyResponse`/`writeResult` 支持） |

> 当前控制面 `AdminController` 只有 3 个网关代理端点；V2 需新增 queue/degradation/ejection 代理或统一的
> 受控转发端点，并在 Dashboard 展示。

### 新增指标（建议）

- 队列与公平：`infermesh_queue_depth{model,priority}`、`infermesh_queue_bytes{model,gateway}`、
  `infermesh_queue_wait_seconds{model,priority}`（Histogram）、`infermesh_queue_admitted_total{model,priority,tenant}`、
  `infermesh_queue_rejected_total{model,priority,reason}`、`infermesh_queue_expired_total{model}`、
  `infermesh_owner_expired_total`、`infermesh_dispatch_lag_seconds`、`infermesh_dispatch_loop_seconds`、
  `infermesh_leader_epoch`、`infermesh_leader_changes_total`。
- 并发：`infermesh_limit_rejected_total{scope,tenant/model}`、`infermesh_headroom_used{worker}`、
  `infermesh_lease_expired_total{phase}`、`infermesh_lease_renew_failures_total`。
- 健康/容错：`infermesh_worker_state{worker,state}`、`infermesh_worker_ejections_total{worker,reason}`、
  `infermesh_circuit_state{worker}`、`infermesh_retry_budget_exhausted_total`、
  `infermesh_degradation_level`、`infermesh_degradation_transitions_total{from,to}`、
  `infermesh_metrics_unknown_workers{model}`。
- 调度/GPU：`infermesh_gpu_kv_free_bytes{worker}`、`infermesh_gpu_kv_usage_ratio{worker}`、
  `infermesh_gpu_xid_fatal{node,gpu}`、`infermesh_worker_ttft_ewma_seconds`、`infermesh_worker_tpot_ewma_seconds`、
  `infermesh_queue_wait_predicted_seconds`（与实测对比误差）。
- 一致性不变量测试用指标：每请求有效准入唯一、各层 in-flight ≤ 上限、queue/inflight/rejected 守恒。

## 18.6 分阶段实施与验收

| 阶段 | 内容 | 验收 / 测试（含确定性测试） |
| --- | --- | --- |
| **V2.0 调度内核修复** | 修复候选耗尽语义（遍历全部合格候选 / 显式原因）；MetricState（OK/MISSING/STALE/PARSE_ERROR，缺失不当空闲）；标签感知解析器与原始 `_sum/_count`；共享 EWMA Hash（流式 TTFT/TPOT；非流式单独）；调度权重扩展位（L/M 默认 0）；控制面健康去抖与 heartbeat 字段 | 单测：陈旧/缺失指标不再优于新鲜空闲 Worker；多 Worker(>maxPickAttempts) 仍能选中空闲者；直方图增量/重启/零样本；`verify_platform.py` 68 项回归 |
| **V2.1 并发限制** | 分层租约单 Lua（租户/模型/Worker，保留 V1 Worker 键）；短预占+确认+续租+重绑；headroom 取整与 P0/P1 保留；租户 in-flight/P0 上限；InflightInspector UNKNOWN 语义与 Reconciler 摘流 | 并发一致性/超卖=0 的 Lua 测试与多网关压测；长流（>lease TTL）不断租；owner 崩溃 60s 内回收；硬故障才终止 worker；P0 在 P2/P3 饱和下的延迟改善 |
| **V2.2 优先级与队列** | 优先级解析/校验/Aging（不授 headroom）；全局队列（键/状态机/幂等/过期索引/字节预算）；Leader CAS+fencing；lookahead+租户 DRR；owner 两阶段存活/NACK；统一拒绝契约与错误码；并发队列指标 | 确定性 Lua 状态机测试（认领后 owner 死、取消竞态、重放、meta 过期、租户满但其他租户被消费）；±5s 时钟偏移测试（Redis TIME）；多网关混合优先级：P0 明显优于 P3、P3 在 maxWait 内完成；单网关洪泛不影响另一网关 P1；大 Prompt 队列不 OOM；Pub/Sub 丢失仍能准入 |
| **V2.3 熔断降级与剔除** | 错误分类表与中性结果；按模型熔断阈值；重试预算（本地/Redis）与 rebind；共享剔除 Hash（count/backoff/probe 锁）；Panic 规则修正；L0–L3 状态机（Leader 唯一写者、迟滞、手动 TTL、coordination-degraded）；Autoscaler 联动 | 状态转换表测试与故障演练：Worker 500/超时/进程退出/共享 GPU 致命 XID；多网关剔除收敛时间；L1/L2/L3 进入退出无抖动；降级期间队列低优被清理；Redis 断连/恢复 drain 门与半分区双放量测试；手动 override TTL |
| **V2.4 KV 池与队列路由** | 注册 KV 池/每 token KV/block/TP/prefix flag/GPU UUID；请求最坏 KV 可行性（pool-free 而非 DCGM free）；期望输出成本 EWMA；vLLM queue_time 指标或标定等待模型；DCGM 设备健康信号（单位/标签/致命 XID/时间戳校验）；权重标定开关 | 真实 vLLM 强制 KV 压力（低 `gpu_memory_utilization`、长上下文、高并发）下：长请求被导向有足够 KV 池的 Worker，无错误过滤空闲 Worker；预分配模型下空闲 Worker 不被误杀；预测等待与实测 admission delay 的 MAE/秩相关报告；真实两副本异构负载（注入慢/不同内存配置）下的路由收益；OOM/预抢占/上下文拒绝率改善 |

**压测场景（扩展 `loadtest.py`）**：优先级混合、多网关公平、队列满/超时、过载降级阶梯、故障剔除、
KV 池紧张、长上下文、Redis 故障/延迟（Toxiproxy 或可控代理）、时钟偏移；所有实验保留 JSON 与
配置记录，沿用文档 9.10 的方法。

## 18.7 风险、取舍与迁移

| 风险 / 取舍 | 应对 |
| --- | --- |
| 单主 Redis 成为协调单点/容量瓶颈 | V2.0 明确单主前提；生产用主从/Sentinel 或托管高可用；Lua 有界（lookahead≤K、候选≤4、单轮批处理），监控 slowlog 与 P99；容量不足时按模型分片多 Leader（V2.x），不直接上 Cluster |
| Redis Cluster 兼容性 | V2.0 不支持；未来版本化键格式 + hash tag 统一 + 新旧双写/切换开关；迁移现有 `worker:{id}:leases` 需同步 `InflightInspector` 与 `key-prefix` 配置并做回滚方案 |
| Leader 分区/脑裂 | CAS 续期 + epoch fencing；写 result/降级做 epoch 校验；ZREM 原子性防重复准入；监控 `leader_changes_total` |
| Owner 误判死亡 | 两阶段 SUSPECT→DEAD（宽限 30–45s）；SUSPECT 只跳过不删除；owner 可检测 meta 缺失快速失败 |
| 队列内存过大 | Prompt 正文不存 Redis，但 owner 内存需字节预算 + 降级高水位 + 大 Prompt 压测 |
| 优先级无法抢占引擎内已运行请求 | 只影响准入/出队；校准 `maxConcurrency` 与 vLLM `max_num_seqs`/KV 池；高优 headroom 只保证准入，不保证运行中 TTFT 隔离（可选透传 vLLM priority） |
| KV 池估算/prefix cache 误差 | 注册/日志/配置多来源；最坏情况 + safety margin；`prefixCachingEnabled` 下 KV 使用为软信号；影子模式观察后再启用硬过滤 |
| DCGM 无数据/陈旧/共享 GPU | 不用于请求准入；校验样本时间戳/`up`；MIG 排除；同卡多 Worker 按 UUID 聚合；无 DCGM 时 `memorySource=vllm-kv` |
| 共享 GPU 两副本（本机环境） | 各自预分配 KV 池按 Worker 独立计算；DCGM 仅观测共享健康；压测需构造异构负载/真实 KV 压力，不能仅用合成指标 |
| 权重/阈值变化回归 | 全部开关灰度；默认新评分项 0；每次调优保留实测 JSON 与 A/B；压测用固定输出长度（`ignore_eos`）降低噪声 |
| 错误码/状态语义变化影响客户端 | 保留现有 429/503 码；新增 `queue_full`/`queue_timeout`/`degraded_l*` 仅在文档与测试中明确；`context_length_exceeded` 400 在入队前返回 |

## 18.8 与 V1 代码的对接点（含需要修改的签名/记录/路由）

| V2 模块 | 现有代码位置 | 需要的变化 |
| --- | --- | --- |
| AdmissionContext 与优先级 | `gateway/.../web/GatewayController.java`、`auth/ApiKeyAuthWebFilter.java`、`auth/RequestAttributes.java`、`common/InferMeshHeaders.java`、`config/GatewayProperties.java` | 新增 `AdmissionContext(tenant, priority, originalPriority, clientRequestId, internalRequestId, estimatedPromptTokens, expectedOutputTokens, maxTokens, bodyBytes, queueBudgetMs, t0)`；`GatewayProperties.ApiKey` 增加 `maxInflight/p0MaxInflight/defaultPriority/allowedPriorities`；新增 `InferMeshHeaders.PRIORITY`、`QUEUE_TIMEOUT`、`QUEUED_MS`；`GatewayController.proxy` 构造上下文并传入；`resolveRequestId` 生成服务端 ULID、客户端头仅作追踪 |
| 代理与错误契约 | `gateway/.../proxy/InferenceProxyService.java`、`proxy/ProxyResponse.java`、`support/ErrorResponses.java`、`web/GatewayExceptionHandler.java` | `execute(...)` 接收 `AdmissionContext`；`RequestContext` 扩展；`AttemptState` 释放使用上下文（分层租约、重绑）；容量等待路径升级为队列；`ProxyResponse` 增加响应头字段；统一拒绝码表；错误分类与中性结果 |
| 调度器 | `gateway/.../scheduler/SchedulerService.java`、`WorkerScore.java`、`NoAvailableWorkerException.java` | `schedule(AdmissionContext, excluded)`；修复候选耗尽语义；`WorkerScore` 增加 cost/EWMA/KV free/waitEstimate/gpu 字段；`Filter` 顺序与 MetricState；权重扩展 |
| 指标与快照 | `gateway/.../metrics/WorkerMetricsService.java`、`common/PrometheusMetricsParser.java`、`common/WorkerMetricsSnapshot.java`、`WorkerRegistration.java` | 标签感知解析 + 原始 `_sum/_count` + `MetricState`；共享 EWMA 读写；GPU 指标源；新增 `WorkerRegistration` 字段 `weight,readyAtMillis,heartbeatAtMillis,kvPoolBytes,kvBytesPerToken,blockSize,tpSize,prefixCachingEnabled,gpuUuids,supportsPriority`；`WorkerRegistryService` 静态 Worker 心跳/TTL 豁免 |
| 租约/并发 | `gateway/.../reservation/ReservationService.java`、`control-plane/.../orchestrator/InflightInspector.java`、`reconcile/Reconciler.java` | 分层租约 Lua（保留 `{p}worker:{id}:leases` 键）；claim/confirm/renew/rebind/release；`InflightInspector` 返回 UNKNOWN 与 Reconciler 摘流语义；`key-prefix` 单主前提与文档 |
| 队列/优先级/降级/剔除 | 新增 `gateway/.../queue/*`、`.../dispatch/*`、`.../degradation/*`、`.../health/*`；`circuit/WorkerCircuitBreakerService.java` | 全局队列与状态机 Lua、Leader 选主、DRR/lookahead、NACK；降级状态机与手动覆盖；共享剔除与探测锁；breaker 中性结果/模型阈值/错误分类；`Autoscaler` 与降级联动 |
| 控制面与注册 | `gateway/.../registry/WorkerRegistryService.java`、`control-plane/.../registry/WorkerEntity.java`、`RegistryRepository.java`、`schema.sql`、`WorkerRegistryPublisher.java`、`Reconciler.java`、`ModelManagementService.java`、`api/RegisterWorkerRequest.java`、`api/DeployRequest.java`、`control-plane/.../config/ControlPlaneProperties.java` | schema/API 增加 weight、KV 池/每 token KV/block/TP、prefix flag、GPU UUID、heartbeat/readyAt、supportsPriority；发布 `lastHeartbeat`；Reconciler 健康去抖/心跳节流对齐；`AdminController` 增加 queue/degradation/ejection/gateway 代理端点（当前仅 3 个代理端点）；Dashboard 同步字段；K8s 清单为每个网关设置唯一 `GATEWAY_INSTANCE_ID`（或自动生成 ownerId） |
| 压测与回归 | `scripts/loadtest.py`、`scripts/verify_platform.py`、`scripts/benchmark.py`、`scripts/v2_scenarios.py` | 增加优先级 Header/队列/降级场景；Mock 做算法/负载测试，KV/EWMA 路径在真实 vLLM 上回归；V2 压测数据见 09.11 |

## 18.9 V2 实现状态（2026-12-23）

### 已实现并通过测试

| 能力 | 实现位置 | 验证 |
| --- | --- | --- |
| 标签感知指标解析、MetricState、原始直方图 `_sum/_count` | `PrometheusMetricsParser`、`WorkerMetricsSnapshot`、`WorkerMetricsService` | common 6 项单测；解析跨 model 不再求和；缺失/损坏指标不再当空闲 |
| 直方图增量 EWMA（TTFT/TPOT，处理重启/零样本） | `WorkerEwmaTracker`、`WorkerMetricsService`，共享 Hash 尽力写入 `metrics:ewma:{workerId}` | gateway 3 项 EWMA 单测；真实 vLLM EWMA 约 58ms |
| 陈旧/缺失指标惩罚 | `SchedulerService` + `metrics.stale-penalty` | 单测：新鲜空闲优先于陈旧/缺失；`METRIC_STATE` 字段暴露 |
| 候选耗尽语义修复（`max-pick-attempts<=0` 遍历全部候选） | `SchedulerService` | 4 Worker 测试：前 3 满时仍选中第 4 个 |
| 分层租约（租户→模型→Worker）+ P0/P1 headroom + 租约续租 | `ReservationService`（本地回退 + Redis Lua） | gateway 4 项单测；真实/mock 压测后 Redis 无残留 |
| 请求优先级、租户策略、Header 校验 | `GatewayProperties`、`ApiKeyRegistry`、`GatewayController`、`AdmissionContext` | E2E：L2 拒绝 P2、允许 P1；优先级队列 P0 先于 P3 |
| 全局优先等待队列（ZSET 类队列 + 租户 ZSET + expiry + meta；Leader CAS 选主；Aging；租户轮转；取消/超时/过期；队列深度/拒绝码） | `WaitQueueService`、`InferenceProxyService` | E2E 12b/12d；`v2_scenarios.py` 优先级隔离；`loadtest.py` c=8/16/32 全成功 |
| L0–L3 降级阶梯、迟滞、手动覆盖 TTL、`degraded_l*` | `DegradationService`、`GatewayController` | 2 项单测；E2E 12c；手动 L2 验证 |
| 4xx 熔断中性结果 | `WorkerCircuitBreakerService.recordNeutral`、`InferenceProxyService` | 代码路径与现有熔断测试 |
| 真实 vLLM 两副本回归 | — | 轻量 c=1/4/8 全成功（09.11.4） |

### 与 18.0–18.8 设计的差异 / 后续项

- **队列通知**：当前 Owner 通过 50ms 轮询 meta 获取准入结果（无 Pub/Sub 提示），换取了实现简单与丢通知容忍；后续可加 Pub/Sub 低延迟提示。
- **降级/剔除共享状态**：降级为单网关本地评估（支持手动覆盖）；共享 Redis 降级租约与多网关统一剔除 Hash 尚未实现，多网关下依赖各自评估与共享健康状态。
- **队列内存字节预算**：当前仅限制队列条数（模型/租户）；字节级预算在 `AdmissionContext` 预留后待接入。
- **重试预算**：保留 V1 每请求 `max-retries`，未加全局/模型级重试令牌桶。
- **DCGM / KV 池绝对显存**：当前用 vLLM `kv_cache_usage_perc` + `waiting` + EWMA 路由；DCGM 设备健康和显式 `kvPoolBytes`/`kvBytesPerToken` 字段留待后续。
- **Owner 两阶段存活 / NACK**：当前 Leader 跳过心跳缺失 Owner 的队列项（不删除，等待过期清理）；准入后 Owner 仍有本地熔断检查与回退重试。

这些差异已在 09.11 压测与 13 实现说明中如实记录；V2 的核心调度能力（负载均衡、优先级、动态队列、并发限制、故障剔除、熔断降级、GPU 显存/队列路由）已可运行并通过 37 项单测与 68 项端到端检查。

