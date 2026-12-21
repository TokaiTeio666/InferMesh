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

## 9.9 实际实验结果（2026-12-22 本机环境）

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

`python scripts/verify_platform.py` 对运行中的平台执行了 56 项检查，全部通过，覆盖认证、限流、
模型注册/部署/扩容/缩容/删除、Redis 租约释放、三种调度策略、故障重试、熔断打开与过滤、
首 Token 前故障转移、流式中断语义、期望状态对账与 Worker 自动恢复。该脚本可作为每次改动后的回归验证入口。

另进行了两项补充实测：

1. **多 Gateway 并发租约**：启动 `gateway-2`（端口 18082）与主网关（18080）共享 Redis，对 2 个 `maxConcurrency=8` 的 Mock Worker 同时发送 16 个并发流式请求（每个网关 8 个）。结果 16/16 成功，两个 Worker 各承接 8 个请求，结束后 Redis 中所有 `infermesh:worker:*` 租约键清空，验证了跨网关 Lua 原子预占不会超卖。
2. **Docker Compose 核心栈**：`deploy/docker-compose.yml` 启动 Redis、PostgreSQL、控制面容器（内含 mock-worker jar，由本地编排器拉起子进程）与网关后，通过管理 API 部署 2 个副本并经网关完成流式请求与 Dashboard 代理查询，验证容器网络内的完整链路。
