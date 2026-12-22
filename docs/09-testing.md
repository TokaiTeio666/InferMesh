# 09 · 测试与性能实验

不要只做功能测试。AI Infra 项目很看重性能测试和实验数据。

## 9.1 测试策略总览

| 层次 | 目标 | 工具 / 方式 |
| --- | --- | --- |
| 单元测试 | 调度算法、状态机、Lua 脚本逻辑、认证限流 | JUnit 5、Mockito、Testcontainers（Redis） |
| 集成测试 | Gateway ↔ Scheduler ↔ Redis ↔ Mock Worker 链路 | Spring Boot Test、Docker Compose、Mock Worker |
| 端到端测试 | 真实 vLLM 推理与 SSE 流式返回 | 真实 GPU 环境、OpenAI SDK / curl |
| 性能测试 | 吞吐、延迟、调度策略对比、高并发 | k6 / Locust、`vllm bench serve`、Prometheus |
| 故障注入 | 节点、Pod、Redis、超时、NotReady | kubectl、Mock Worker 故障模式、网络故障注入工具 |

## 9.2 指标定义

| 指标 | 定义 | 统计方式 |
| --- | --- | --- |
| TTFT | 请求提交到收到第一个 Token 的时间 | P50 / P95 / P99 |
| TPOT | 首 Token 之后，平均每个输出 Token 的耗时：`(末 Token 时间 - 首 Token 时间) / (输出 Token 数 - 1)` | P50 / P95 |
| Token Throughput | 每秒生成的 Token 数（可区分输出 Token 与总 Token） | 平均值 / 时间序列 |
| Request Throughput | 每秒完成请求数 | 平均值 |
| 请求成功率 | 完整成功返回的请求数 / 总请求数 | 百分比，区分错误类别 |
| 负载均衡程度 | 各 Worker 分配请求数 / Token 数的分布：最大占比、最大/平均比、变异系数 `CV = std / mean` | 每轮实验统计 |
| 恢复时间 | 从注入故障到流量恢复正常 / 健康副本数恢复的时间 | 秒 |
| 调度开销 | 调度决策耗时（Filter + Score + Pick + 预占） | P50 / P95 / P99 |

说明：

- **端到端指标**以客户端观测为准（包含网关与调度开销）；**服务端指标**可从 vLLM `/metrics` 与 Prometheus 获取（便于定位瓶颈）。
- 所有指标都要记录测试环境、模型、vLLM 版本、并发数、Prompt / 输出长度分布、调度策略与配置。

## 9.3 实验一：调度算法对比

比较三种算法：

| 调度算法 | 实验目的 |
| --- | --- |
| Round Robin | 基础基准 |
| Least Loaded | 验证负载感知 |
| LLM-aware Scheduler | 验证智能调度 |

关注这些数据：

- TTFT P50 / P95 / P99。
- TPOT P50 / P95。
- 请求成功率。
- 总 Token 吞吐量。
- Worker 负载均衡程度。

### 实验设计

1. **控制变量**：相同模型与 Worker 数量、相同 Prompt / 输出长度分布、相同到达率与并发、相同硬件与 vLLM 配置、相同预热流程。
2. **负载设计**：至少包含两类请求（短 Prompt / 短输出、长 Prompt / 长输出），避免只测单一均匀负载掩盖调度差异。
3. **重复实验**：每种策略重复多轮（如 3～5 轮），报告均值与波动范围，避免单次偶然结果。
4. **指标采集**：客户端记录 TTFT / TPOT / 成功率 / 吞吐；服务端采集每个 Worker 的请求分布与队列指标。
5. **结论表述**：只陈述实测差异，并说明置信范围、环境限制与未覆盖场景。

### 结果记录（本机 Mock 实测，详见 9.9.1）

| 指标 | Round Robin | Least Loaded | LLM-aware |
| --- | --- | --- | --- |
| TTFT P50 | 108.67 ms | 108.56 ms | 95.30 ms |
| TTFT P95 | 922.25 ms | 910.03 ms | 903.15 ms |
| TTFT P99 | 925.37 ms | 916.60 ms | 909.22 ms |
| TPOT P50 | 17.12 ms | 17.15 ms | 17.10 ms |
| TPOT P95 | 17.38 ms | 17.44 ms | 17.48 ms |
| 请求成功率 | 48/48 | 48/48 | 48/48 |
| 输出块吞吐（chunks/s） | 248.14 | 275.96 | 310.44 |
| 负载均衡程度（CV） | 0.000 | 0.135 | 0.436 |

> 负载：3 个 Mock Worker（其中 1 个注入 `SLOW +800ms`），48 请求、8 并发、32 max_tokens；JSON 结果见
> `benchmarks/results/benchmark-20261222-013940.json`。该结果仅说明 Mock 合成场景下的调度差异，不代表真实 GPU 性能；
> 真实 vLLM 结果见 9.9.2，逐项说明见 9.9。

## 9.4 实验二：高并发压力测试

使用 k6 或 Locust。建议测试：

| 测试场景 | 虚拟用户数 |
| --- | --- |
| 低并发 | 50 |
| 中等并发 | 200 |
| 高并发 | 500 |
| 压力测试 | 1000 |

### 必须区分三个概念

> **1000 个虚拟用户、1000 个 HTTP 连接和 1000 个同时执行 GPU 推理的请求不是同一回事。**

- 虚拟用户（VU）是压测工具中的并发客户端；一个 VU 可能间歇发送请求。
- HTTP 连接数取决于长连接、连接池与请求持续时间。
- 同时执行 GPU 推理的请求数受 Worker 数量、并发上限、vLLM 调度与 GPU 算力约束。

单张显卡不可能因为增加了 1000 个虚拟用户就获得相应的推理算力。

### 分层压测策略

1. **先用 Mock Worker 测试网关和调度层的并发处理能力**（连接管理、SSE 代理、调度开销、限流）。
2. **再用真实 vLLM 测试 GPU 推理性能**（TTFT、TPOT、吞吐、排队）。
3. vLLM 也提供 `vllm bench serve`，可用于真实模型的服务端性能测量。
4. 压测脚本应支持 ramp-up、持续压测、ramp-down，并记录客户端与服务端指标。

### 压测注意

- 区分稳态吞吐与过载后的排队崩溃点。
- 记录 Prompt / 输出长度分布，而不是只记录平均长度。
- 开启流式后，客户端消费速度也会影响背压与连接占用。
- 监控 GPU 利用率、KV Cache、Waiting / Running 请求，解释瓶颈来源。

## 9.5 实验三：故障与恢复测试

主动制造故障：

| 场景 | 注入方式 | 预期行为 | 观察指标 |
| --- | --- | --- | --- |
| 场景 1：关闭 Worker A | 停止进程 / 删除 Pod | 调度器摘除 A，新请求转向 B / C | 错误率、重路由时间、A 上在途流的中断情况 |
| 场景 2：让 Worker B 响应超时 | Mock Worker 超时模式 / 网络延迟 / 停止响应 | 熔断 B，Filter 排除，请求转向其他实例 | 熔断状态、TTFT、错误率、重试次数 |
| 场景 3：让一个 Pod 进入 NotReady | 修改探针 / 注入故障 | Pod 从调度池移除；K8s 尝试恢复或重建 | NotReady 持续时间、副本恢复时间 |
| 场景 4：关闭一个 Gateway | 停止 Gateway 副本 | 负载均衡转发到其他副本，服务不中断 | 客户端错误率、连接重连情况 |
| 场景 5：模拟 Redis 不可用 | 停止 Redis / 阻断连接 | 触发降级策略（如本地限流）；不出现无限放行或整体雪崩 | 降级指标、超卖情况、恢复后计数一致性 |

观察：

- 新请求是否自动避开故障 Worker？
- 是否能够自动恢复模型副本？
- 是否存在请求丢失？
- 调度状态是否能够恢复？
- 流式请求中断时是否能够正确处理？

同时记录：

- 故障期间与恢复后的成功率、错误分类。
- 重路由时间、熔断打开 / 关闭时间、副本恢复时间。
- 流式请求在"已返回部分 Token 后中断"的数量与客户端表现。

## 9.6 测试工具与环境

| 工具 / 组件 | 用途 |
| --- | --- |
| k6 / Locust | 并发压测、流式请求、场景脚本 |
| Mock Worker | 无 GPU 环境模拟推理延迟、指标、错误、超时、故障 |
| vLLM + `vllm bench serve` | 真实模型服务端性能测量 |
| Prometheus + Grafana | 采集与展示 Worker / 平台指标 |
| OpenTelemetry | 请求链路追踪 |
| kubectl / 集群工具 | Pod 删除、NotReady 注入、扩缩容观察 |
| 网络故障注入工具（可选） | 模拟超时、断连、延迟 |

### 环境记录清单

每次实验至少记录：

- 硬件：GPU 型号与数量、CPU、内存。
- 模型：名称、参数规模、量化方式、`max_model_len`。
- vLLM 版本与关键启动参数（如 `max_num_seqs`、`gpu_memory_utilization`）。
- 调度策略与配置（权重、阈值、并发上限、超时）。
- 负载模型：请求数、并发、到达率、Prompt / 输出长度分布、流式开关。
- 预热时间与每轮持续时间。

## 9.7 实验报告模板

```markdown
# 实验名称

## 目的
...

## 环境
- GPU / CPU / 内存：
- 模型与版本：
- vLLM 版本与参数：
- 调度策略与配置：

## 负载模型
- 并发 / 到达率：
- Prompt / 输出长度分布：
- 流式：是 / 否

## 结果
| 指标 | 基线 | 实验组 | 说明 |
| --- | --- | --- | --- |
| ... | ... | ... | ... |

## 结论
- 观察到什么：
- 可能原因：
- 局限与未覆盖场景：
- 后续实验：
```

## 9.8 注意事项与数据诚信

- **不要预先编造性能提升 30%、吞吐量提升 50% 这样的数据。** 先测试，再把真实的实验数据写进文档与简历。
- 明确区分"示意性数据"（用于解释算法）与"实测数据"（用于结论）。
- 负面结果同样有价值：如果智能调度在某类负载下没有优势，应如实记录并分析原因。
- 多次重复实验，报告波动范围；避免选择性展示最好的一次。
- 注意缓存效应（Prefix Cache、操作系统缓存）与预热状态对结果的影响。
- 单卡环境下 GPU 算力是硬上限，高并发主要体现排队与延迟恶化，不应期待线性吞吐提升。

## 9.9 首轮实验结果（2026-12-22 本机环境，优化前）

> 以下为仓库中 `scripts/benchmark.py` 实际运行得到的原始结果，JSON 保存在 `benchmarks/results/`。
> 两组实验的负载与环境不同，不能直接横向比较。

### 9.9.1 实验 A：调度策略对比（Mock Worker，3 副本，其中 1 个慢 Worker）

**目的**：在受控的同构环境中验证负载感知与 TTFT 感知是否真的改变调度结果。为了制造真实的
TTFT 压力差异，对 3 个 Mock Worker 中的第 3 个注入 `SLOW +800ms` 延迟（实际运行的
`infermesh-mock-worker` 在 TTFT 上增加 800ms）。其余配置：TTFT 80ms、60 tokens/s、
`maxConcurrency=8`、`requests=48`、`concurrency=8`、`max_tokens=32`、流式请求。

复现命令：

```powershell
python scripts/benchmark.py --prepare --model bench-qwen-7b --replicas 3 `
  --requests 48 --concurrency 8 --max-tokens 32 `
  --slow-worker-index 2 --slow-delay-ms 800 --label mock-3-workers-slow-ttft
```

**结果**（48/48 成功，无重试；结果文件 `benchmarks/results/benchmark-20261222-013940.json`）：

| 指标 | Round Robin | Least Loaded | LLM-aware |
| --- | --- | --- | --- |
| 成功请求 | 48/48 | 48/48 | 48/48 |
| TTFT P50 | 108.67 ms | 108.56 ms | **95.30 ms** |
| TTFT P95 | 922.25 ms | 910.03 ms | **903.15 ms** |
| TTFT P99 | 925.37 ms | 916.60 ms | **909.22 ms** |
| TTFT 平均 | 370.65 ms | 317.77 ms | **232.71 ms** |
| TPOT P50 | 17.12 ms | 17.15 ms | 17.10 ms |
| 请求吞吐 | 7.754 req/s | 8.624 req/s | **9.701 req/s** |
| 输出块吞吐 | 248.14 chunks/s | 275.96 chunks/s | **310.44 chunks/s** |
| Worker 请求分布 | w0=16, w1=16, w2=16 | w0=17, w1=18, w2=13 | w0=25, w1=15, w2=8 |
| 负载变异系数 CV | 0.000 | 0.135 | 0.436 |
| 墙钟时间 | 6.190 s | 5.566 s | 4.948 s |

**观察与解释（仅针对本 Mock 实验环境）**：

- 在合成慢 Worker 场景下，LLM-aware 的平均 TTFT 比 Round Robin 低约 37.2%，请求吞吐高约 25.1%；
  它把更少请求分给慢 Worker（8/48 vs RR 的 16/48）。
- 因为 Benchmark 并发数（8）接近总预占额度（3×8），P95 仍由少量落在慢 Worker 上的请求决定，
  三种策略的 P95 差异较小（约 903–922 ms）；这是并发与负载模型导致的，不应外推为普遍结论。
- Least Loaded 在此负载下与 Round Robin 接近，因为它只看运行/预占并发，看不到慢 Worker 的 TTFT 差异；
  当 Worker 同构时这通常已足够。
- 以上是 Mock Worker 上的真实测量值，不代表真实 GPU 推理性能。

### 9.9.2 实验 B：真实 vLLM 单 Worker 推理（RTX 4070 Laptop 8GB）

**环境**：`vllm/vllm-openai:latest`（vLLM 0.35.0）、`Qwen/Qwen2.5-0.5B-Instruct`、
`--max-model-len 2048 --gpu-memory-utilization 0.55 --enforce-eager`，通过控制面注册为外部
Worker `vllm-real-1`，由 InferMesh 网关调度并流式代理。
负载：16 个流式请求、并发 4、`max_tokens=48`、`temperature=0.2`，策略 `llm-aware`。

复现命令：

```powershell
python scripts/benchmark.py --model qwen-real --strategies llm-aware `
  --requests 16 --concurrency 4 --max-tokens 48 --label real-vllm-qwen2.5-0.5b-rtx4070
```

**结果**（结果文件 `benchmarks/results/benchmark-20261222-014024.json`）：

| 指标 | 实测值 |
| --- | --- |
| 成功请求 | 16/16 (100%) |
| TTFT P50 / P95 / P99 | 66.37 ms / 83.76 ms / 87.03 ms |
| TTFT 平均 | 66.98 ms |
| TPOT P50 / P95 | 19.03 ms / 19.99 ms |
| 请求吞吐 | 4.099 req/s |
| 输出块吞吐 | 196.47 chunks/s（流式 chunk 计数） |
| 重试请求数 | 0 |
| 墙钟时间 | 3.904 s |

**说明**：

- 该实验验证了真实 vLLM 的 OpenAI 兼容 SSE、指标采集（`vllm:*`）、网关流式代理与端到端延迟。
- **双真实副本补充验证**：随后以 `--gpu-memory-utilization 0.3` 在同一块 8GB GPU 上启动第二个真实 vLLM 副本（端口 18011）并注册为 `vllm-real-2`。相同负载下网关把 16 个请求分布到 `vllm-real-1=10 / vllm-real-2=6`，16/16 成功，TTFT P50 62.95ms / P95 79.30ms，请求吞吐 4.145 req/s，输出块吞吐 198.98 chunks/s（结果文件 `benchmarks/results/benchmark-20261222-014758.json`）。两副本间分布不存在扎堆；由于 4 并发下单卡算力仍是瓶颈，吞吐与单副本接近，需更高并发或更多 GPU 才能观察副本扩展的线性收益。
- 输出块吞吐以流式 chunk 计数，不是严格的 tokenizer token 计数；不同模型/版本的分块方式可能不同。

### 9.9.3 端到端功能验证

`python scripts/verify_platform.py` 对运行中的平台执行了端到端检查并全部通过（首轮 56 项，第二轮新增 2 项容量等待检查后为 **58 项**，详见 9.10），覆盖认证、限流、
模型注册/部署/扩容/缩容/删除、Redis 租约释放、三种调度策略、故障重试、熔断打开与过滤、
首 Token 前故障转移、流式中断语义、期望状态对账与 Worker 自动恢复。该脚本可作为每次改动后的回归验证入口。

另进行了两项补充实测：

1. **多 Gateway 并发租约**：启动 `gateway-2`（端口 18082）与主网关（18080）共享 Redis，对 2 个 `maxConcurrency=8` 的 Mock Worker 同时发送 16 个并发流式请求（每个网关 8 个）。结果 16/16 成功，两个 Worker 各承接 8 个请求，结束后 Redis 中所有 `infermesh:worker:*` 租约键清空，验证了跨网关 Lua 原子预占不会超卖。
2. **Docker Compose 核心栈**：`deploy/docker-compose.yml` 启动 Redis、PostgreSQL、控制面容器（内含 mock-worker jar，由本地编排器拉起子进程）与网关后，通过管理 API 部署 2 个副本并经网关完成流式请求与 Dashboard 代理查询，验证容器网络内的完整链路。

## 9.10 第二轮：真实压测与迭代改进（2026-12-22）

本轮目标是基于真实压测数据发现调度与过载处理问题，实施改进并做同条件 A/B 对比。

### 9.10.1 压测方法

新增 `scripts/loadtest.py`，相比首轮的 `benchmark.py` 更贴近真实客户端：

- 每个虚拟用户（VU）复用一条 HTTP/1.1 keep-alive 连接（非每次新建连接）。
- 支持一次实验跑多个并发档位（`--concurrencies 1,4,8,16,24`），每档位固定请求数。
- 支持流式 SSE / 非流式；流式通过 `stream_options.include_usage=true` 从 vLLM 读取真实 `completion_tokens`。
- 使用 `ignore_eos=true` 固定每个响应为 `max_tokens` 个 Token，降低输出长度波动对对比的干扰。
- 每档位先发 2–4 个预热请求（不计入结果）；客户端采集 TTFT（发出请求→首个内容 chunk）、TPOT（首末内容 chunk 间隔 / (chunk 数-1)）、端到端延迟、状态码、错误码、重试次数（`X-InferMesh-Attempt`）与 Worker 分布。
- A/B 基线使用独立网关口 `18082`（`gateway-baseline`）：旧权重 `0.35/0.25/0.25/0.15`、`tie-break-epsilon=0`、`capacity-wait-ms=0`；改进网关 `18080` 使用新默认配置。两者共享同一组真实 Worker 与 Redis/注册表，逐次运行并保证策略一致。

真实环境：RTX 4070 Laptop 8GB，vLLM 0.35.0，`Qwen/Qwen2.5-0.5B-Instruct`，两个真实副本（`18010`/`18011`，`--gpu-memory-utilization 0.55/0.3`，`--max-model-len 2048 --enforce-eager`），在控制面注册为外部 Worker `vllm-real-1`/`vllm-real-2`（`maxConcurrency=8`，`queueCapacity=8`）。

Mock 环境：3 个 `infermesh-mock-worker`（TTFT 80ms、60 tokens/s、`maxConcurrency=8`），其中第 3 个注入 `SLOW +800ms`；48 请求、8 并发、32 max_tokens。

### 9.10.2 基线发现的问题

| 问题 | 基线证据 | 根因 |
| --- | --- | --- |
| 低并发/顺序流量的 Worker 选择偏斜 | 初始基线 n=20：LLM-aware 分布 6/14（CV 0.40，`loadtest-20261222-022051.json`），Least Loaded 13/7（CV 0.30，`loadtest-20261222-022048.json`）；清理历史后 40 请求 A/B 中 Least Loaded 为 17/23（CV 0.15） | 指标为累计平均 TTFT，空闲时微小历史差异造成评分确定性偏向；同负载/同队列候选总是按 workerId 选第一个，没有轮转公平性 |
| 过载时直接拒绝，而非短暂排队 | 2 Worker × 8 并发上限下，c=24 时基线 16/24 成功（8 个 `503 no_available_worker`）；24 VU × 96 持续突发时仅 16/96（16.7%）成功 | 网关在所有合格 Worker 的 Redis 租约满时立即抛出 `no_available_worker`；被拒绝的客户端立即重试会继续抢不到槽位 |
| 异构 TTFT 下慢 Worker 仍被分配较多请求 | 默认权重（TTFT 0.15）在 Mock 慢 Worker 场景：LLM-aware 平均 TTFT 214.82ms，P95 898.17ms，慢 Worker 承接 7/48 | TTFT 压力权重偏低（0.15），而运行请求权重 0.25 相对更高；此外 Mock Worker 流式请求把"整请求耗时"误记为 TTFT 指标，放大了所有 Worker 的 TTFT 压力 |
| 缺少稳定的多档位真实负载数据 | 首轮仅单档位基准 | 缺少持久连接、固定输出长度和多并发档位的压测工具 |

### 9.10.3 实施的改进

1. **近等分公平轮转（`SchedulerService`）**
   - 新增配置 `infermesh.scheduler.tie-break-epsilon`（默认 `0.01`）。
   - LLM-aware：排序后，把分数落在 `[best, best + epsilon]` 内的候选组成"近等分集合"，使用按模型的计数器轮转；明显更优的候选仍排在最前（集合大小为 1 时不轮转）。
   - Least Loaded：对 `effectiveLoad` 与 `waitingRequests` 相同的候选轮转，顺序低并发下不再固定落到第一个 Worker。
   - 新增 2 个单元测试：`llmAwareRotatesNearTiedWorkersForFairness`、`leastLoadedRotatesWorkersWithEqualLoadAndQueue`。
2. **有界容量等待（`InferenceProxyService` + `NoAvailableWorkerException`）**
   - 调度器区分 `capacityExhausted=true`（存在合格 Worker，但所有候选都达到并发租约上限）与无合格 Worker（健康/就绪/熔断/过滤）。
   - 网关对 `capacityExhausted` 情况不立即 503，而是每 `capacity-retry-interval-ms`（默认 50ms）重新调度，直到 `capacity-wait-ms`（默认 3000ms）耗尽才返回 503；等待期间不持有租约，客户端断开会取消 `Mono.delay`。
   - 新增指标 `infermesh_capacity_wait_total`、`infermesh_capacity_wait_exhausted_total`。
   - `verify_platform.py` 新增 2 项检查：单 Worker（`maxConcurrency=8`）下 12 个并发流式请求全部成功且以 `[DONE]` 结束。
3. **修正 Mock Worker 流式 TTFT 指标**
   - `MockWorkerController` 在流式完成时登记 `ttftMs`，而不是从请求开始到流结束的总耗时；`vllm:time_to_first_token_seconds_*` 与真实 vLLM 语义一致，慢 Worker 实验的 T 压力不再被放大或混淆。
4. **LLM-aware 默认权重调优**
   - 默认权重由 `waiting 0.35 / running 0.25 / kv 0.25 / ttft 0.15` 调整为 `0.20 / 0.15 / 0.20 / 0.45`。
   - 依据：慢 Worker 实验中 TTFT 权重 0.45 将慢 Worker 使用次数从 7/48 降至 1–2/48，P95 TTFT 从 ~898ms 降至 ~110ms，同时真实 vLLM 2 副本基线 A/B 未观察到吞吐/延迟回归（c16 新权重 583.29 tok/s、TTFT P95 85.49ms vs 旧权重 547.45 tok/s、92.27ms，处于同机波动范围内；`loadtest-20261222-023440.json` vs `loadtest-20261222-023354.json`）。
5. **压测与回归工具**
   - 新增 `scripts/loadtest.py`；`verify_platform.py` 检查总数由 56 增至 **58**；单元测试由 21 增至 **24**（common 4、gateway 16、control-plane 4）。

### 9.10.4 改进效果（A/B 与最终实测）

#### (1) Mock 慢 Worker 调度对比（48 请求、8 并发、32 tokens、慢 Worker +800ms）

| 配置 | LLM-aware 平均 TTFT | TTFT P95 | 请求吞吐 | 慢 Worker 请求数 | 结果文件 |
| --- | --- | --- | --- | --- | --- |
| 默认权重（Mock TTFT 修正后） | 214.82 ms | 898.17 ms | 9.101 req/s | 7/48 | `benchmark-20261222-023008.json` |
| 0.30 / 0.20 / 0.20 / 0.30 | 164.24 ms | 892.15 ms | 10.655 req/s | 4/48 | `benchmark-20261222-023058.json` |
| 0.25 / 0.20 / 0.20 / 0.35 | 165.61 ms | 896.00 ms | 10.043 req/s | 4/48 | `benchmark-20261222-023148.json` |
| 0.20 / 0.15 / 0.20 / 0.45 | 133.34 ms | 111.47 ms | 10.930 req/s | 2/48 | `benchmark-20261222-023242.json` |
| **最终默认（新权重重跑）** | **117.53 ms** | **109.75 ms** | **10.857 req/s** | **1/48** | `benchmark-20261222-023714.json` |

同轮最终默认配置下：Round Robin 平均 TTFT 370.90ms、P95 921.87ms、7.732 req/s；Least Loaded 平均 335.64ms、P95 907.66ms、7.763 req/s；LLM-aware 分布为快 Worker 24/23、慢 Worker 1（P99 529.40ms）。**LLM-aware 相对 Round Robin：平均 TTFT -68.3%，P95 -88.1%，请求吞吐 +40.4%**（Mock 合成环境，仅用于说明调度差异）。

#### (2) 低并发公平性（真实 vLLM，c=1，40 请求，8 tokens）

| 策略 | 基线网关（旧权重/tie=0） | 改进网关（新权重/tie=0.01） |
| --- | --- | --- |
| Least Loaded | 17 / 23，CV 0.15，TTFT P50 42.42ms | **20 / 20，CV 0.00**，TTFT P50 40.51ms |
| LLM-aware | 23 / 17，CV 0.15，TTFT P50 42.70ms | 23 / 17，CV 0.15，TTFT P50 40.11ms |

结果文件：`loadtest-20261222-024059/024053.json`（Least Loaded）、`024112/024105.json`（LLM-aware）。Least Loaded 在等价负载下达到完全均衡；LLM-aware 在历史 TTFT 已收敛时两网关均衡度相当（初始偏差样本 6/14 已不再复现），P50 小幅改善。

#### (3) 过载容量等待（真实 vLLM 2×8=16 容量，c=24，固定 64 tokens）

**短突发（24 请求）**

| 指标 | 基线（capacity-wait=0） | 改进（capacity-wait=3000ms） |
| --- | --- | --- |
| 成功 | 16/24（66.7%） | **24/24（100%）** |
| 错误 | 8 × `503 no_available_worker` | 0 |
| 成功请求 TTFT P50 / P95 | 74.24ms / 75.14ms | 81.44ms / 1533.05ms（含排队等待） |
| 成功请求端到端延迟 P50 / P95 | 1268.69ms / 1274.26ms | 1468.39ms / 2840.57ms |
| 输出 Token 总量 / 墙钟 | 1024 / 1.278s | 1536 / 2.846s |

结果文件：`loadtest-20261222-024127.json`（基线）、`loadtest-20261222-024133.json`（改进）。等待把 8 个原本立即失败的请求排入后续批次，成功率 66.7% → 100%，代价是排队请求的 TTFT 增加约 1.4s。

**持续突发（24 VU × 96 请求）**

| 指标 | 基线 | 改进 |
| --- | --- | --- |
| 成功 | 16/96（16.7%） | **82/96（85.4%）** |
| 错误 | 80 × `503 no_available_worker` | 14 × `503 no_available_worker`（等待 3s 超时） |
| 输出 Token 总量 | 1024 | 5248 |
| 成功请求 TTFT P50 / P95 / P99 | 98.66ms / 105.43ms / 105.67ms | 74.63ms / 79.56ms / 2594.52ms |
| 成功请求端到端延迟 P50 / P95 | 1266.9ms / 1276.41ms | 1397.8ms / 1585.37ms |
| Worker 分布 | 8 / 8 | 40 / 42（CV 0.024） |

结果文件：`loadtest-20261222-024145.json`（基线）、`loadtest-20261222-024154.json`（改进）。注意：这是固定 96 请求的突发负载，基线中被拒绝的 VU 会立即读取下一条请求反复失败，因此基线成功率极低；在持续到达的真实负载下，容量等待可将拒绝率显著降低，但等待超时仍需结合 `capacity-wait-ms` 与业务 SLO 调整（例如设为 5000ms 可接受更高尾延迟换取更高成功率）。

#### (4) 真实 vLLM 最终多档位负载（改进后默认配置，2 副本）

`requests=24/档`、`max_tokens=64`、`ignore_eos=true`、流式；结果文件 `loadtest-20261222-023814.json`。

| 并发 | 成功 | 请求吞吐 | Token 吞吐 | TTFT P50 | TTFT P95 | 端到端 P50 | 端到端 P95 | TPOT P50 | Worker 分布 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 24/24 | 0.908 req/s | 58.13 tok/s | 41.75ms | 45.60ms | 1093.38ms | 1149.15ms | 17.48ms | 11 / 13 |
| 4 | 24/24 | 2.980 req/s | 190.73 tok/s | 58.58ms | 71.80ms | 1321.98ms | 1521.35ms | 20.91ms | 12 / 12 |
| 8 | 24/24 | 5.935 req/s | 379.82 tok/s | 69.18ms | 80.28ms | 1328.32ms | 1377.10ms | 21.16ms | 12 / 12 |
| 16 | 24/24 | 8.664 req/s | 554.48 tok/s | 76.54ms | 82.74ms | 1380.55ms | 1388.73ms | 21.58ms | 13 / 11 |
| 24 | 24/24 | 8.463 req/s | 541.62 tok/s | 80.97ms | 1523.97ms | 1453.08ms | 2821.83ms | 21.91ms | 14 / 10 |

#### (5) 持续稳定性（真实 vLLM，c=16，240 请求，64 tokens）

结果文件 `loadtest-20261222-023846.json`：

- 成功 **240/240**，错误 0，重试 0，墙钟 20.381s。
- 请求吞吐 **11.776 req/s**，Token 吞吐 **753.66 tok/s**（240×64=15360 tokens）。
- TTFT P50 **73.82ms** / P95 **98.68ms** / P99 **106.46ms**；端到端 P50 1358.85ms / P95 1517.24ms；TPOT P50 21.28ms。
- Worker 分布严格 **120 / 120**（CV 0.0）。
- 网关进程工作集内存 430.8MB → 434.3MB（增长约 3.5MB，无持续膨胀）；请求结束后 Redis `infermesh:worker:*` 租约键为空，两个 Worker 熔断状态均为 `CLOSED`，`virtualInflight` 回落至 0。

### 9.10.5 结论与后续

- 调度公平性、过载接纳、Mock 指标语义与默认 TTFT 权重均已通过数据驱动改进，并由单元测试与端到端/压测脚本锁定。
- 过载容量等待是一个**可配置的延迟—成功率权衡**：默认 3s 在 24 VU（超容量 50%）持续突发下将成功率从 16.7% 提升至 85.4%，但排队请求 TTFT 尾延迟显著增加；生产应按 SLO 调整 `capacity-wait-ms`，或结合有界队列/拒绝策略。
- 真实 vLLM 两副本共享同一块 8GB GPU，c=16 时吞吐约 550–750 tok/s；多 GPU 线性扩展与 Prefix Cache 感知路由仍是后续工作。

## 9.11 V2 实现后的压测与稳定性数据（2026-12-23）

V2 实现范围：标签感知指标解析 + MetricState、直方图增量 EWMA、陈旧指标惩罚、候选耗尽语义修复、分层租约（租户/模型/Worker）+ P0/P1 headroom、优先级解析与租户策略、Redis 全局等待队列（优先级类 ZSET + 租户 ZSET + 老化 + 租户轮转 + Leader CAS 选主）、租约续租、L0–L3 降级阶梯与手动覆盖、非重试 4xx 熔断中性结果。单元测试 **37** 项、端到端检查 **68** 项全部通过。

### 9.11.1 优先级隔离（Mock，2 Worker × maxConcurrency 4，TTFT 100ms，50 tok/s）

场景：8 个 P3 长请求（max_tokens=60）持续占满容量 12s；每 0.35s 发送一个 P0 短请求（max_tokens=8）。结果文件 `benchmarks/results/v2-priority-20261223-024805.json`。

| 优先级 | 请求数 | 成功 | TTFT P50 | TTFT P95 | TTFT 平均 | 端到端 P50 | Worker 分布 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| P0（高优探测） | 20 | 20/20 | 125.68ms | 142.52ms | 125.07ms | 278.92ms | 11 / 9 |
| P3（后台饱和） | 62 | 62/62 | 123.21ms | 1714.34ms | 574.42ms | 1306.68ms | 30 / 32 |

结论：容量被 P3 占满时，P0 通过全局优先队列插队，平均 TTFT 125ms（不含长队列等待），P3 平均 TTFT 574ms、P95 1714ms；全部请求成功，无饥饿（P3 在 12s 窗口内全部完成）。

### 9.11.2 队列并发扫描（Mock，容量 8）

`scripts/loadtest.py --model v2-bench --concurrencies 8,16,32 --requests 32 --max-tokens 16`，结果文件 `benchmarks/results/loadtest-20261223-024822.json`。

| 并发 | 成功 | 请求吞吐 | Token 吞吐 | TTFT P50 | TTFT P95 | 端到端 P95 | Worker 分布 | 重试 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 8（容量） | 32/32 | 18.909 req/s | 302.55 tok/s | 109.02ms | 130.18ms | 437.86ms | 16 / 16 | 0 |
| 16（2×容量） | 32/32 | 17.794 req/s | 284.71 tok/s | 121.79ms | 1479.91ms | 1786.32ms | 16 / 16 | 0 |
| 32（4×容量） | 32/32 | 16.195 req/s | 259.13 tok/s | 849.64ms | 1643.23ms | 1951.19ms | 16 / 16 | 0 |

所有过容量请求经队列等待后成功，无 503；TTFT 增幅来自排队等待，Worker 分布严格均衡。

### 9.11.3 持续稳定性（Mock，c=32 × 160 请求，超容量 4×）

结果文件 `benchmarks/results/loadtest-20261223-024842.json`：

- 成功 **160/160**，错误 0，重试 0；墙钟 8.674s；18.446 req/s；295.14 tok/s。
- 排队等待随饱和上升：TTFT P50 121.11ms（直接准入的约一半请求）/ P95 7730.37ms / P99 7974.41ms（队列尾）；端到端 P50 428.33ms / P95 8034.99ms。
- Worker 分布 **80 / 80**（CV 0.0）；网关工作集内存 601.9MB → 569.3MB（无增长）。
- 测试结束后 Redis `worker:*:leases` 与 `limit:*:inflight` 无残留；队列深度 0；降级级别 `L0`。

### 9.11.4 真实 vLLM 两副本轻量回归（c=1/4/8，16 请求/档，32 tokens）

结果文件 `benchmarks/results/loadtest-20261223-024910.json`：

| 并发 | 成功 | 请求吞吐 | Token 吞吐 | TTFT P50 | TTFT P95 | Worker 分布 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 16/16 | 1.387 req/s | 44.38 tok/s | 55.21ms | 64.35ms | — |
| 4 | 16/16 | 4.718 req/s | 150.96 tok/s | 76.83ms | 103.38ms | 8 / 8 |
| 8 | 16/16 | 10.489 req/s | 335.65 tok/s | 75.88ms | 78.96ms | 8 / 8 |

V2 的标签感知解析（按 `model_name` 选择 series）、EWMA、分层租约与队列在真实 vLLM 路径上工作正常。

> **环境故障记录**：在 V2 优先级验证时，对同一块 8GB GPU 上两个真实 vLLM 容器同时发起 16 个并发、max_tokens 90–190 的长请求，两个 vLLM 的 EngineCore 均出现 `CUDA error: unknown error` 并退出（GPU 驱动/WSL 层故障，非平台代码异常）。平台侧正常检测到 Worker 变 UNHEALTHY / 指标 MISSING 并触发降级（L2），验证了故障剔除与降级路径；随后重启 Docker/WSL GPU 后轻量回归通过。后续真实 GPU 压测应控制单卡并发/显存预算，并把 XID/CUDA 错误纳入节点健康告警。
