# InferMesh — 分布式大模型推理服务平台

> 面向大语言模型推理的轻量级云原生调度平台：把请求分配到合适的 vLLM 推理实例，并在实例过载或故障时维持服务。

**当前状态：可运行、可调用、可验证。**

- 一个真实可启动的分布式推理平台：`infermesh-gateway` + `infermesh-control-plane` + `infermesh-mock-worker`（开发/测试）+ 真实 vLLM Worker。
- 已在 RTX 4070 Laptop 8GB 上用 **vLLM 0.35.0 + Qwen2.5-0.5B-Instruct** 验证真实流式推理通过网关调度。
- 单元测试 **37 项**全部通过；端到端验证脚本 **68 项检查全部通过**。
- **V2 分布式请求调度已落地**：请求优先级（P0–P3 + 租户策略）、Redis 全局优先等待队列（Leader Dispatcher / Aging / 租户轮转）、分层并发限制（租户/模型/Worker + 高优 headroom）、标签感知指标解析 + 实时 EWMA、MetricState 陈旧惩罚、L0–L3 降级阶梯与租约续租。
- 经过多轮真实/模拟压测迭代：加入近等分公平轮转、有界容量等待、Mock TTFT 指标修正、LLM-aware 权重调优与 V2 队列/优先级/降级。
- 内置管理 Dashboard、Redis 原子预占、LLM-aware 调度、故障转移、熔断、优雅下线与自动扩缩容。

## 快速开始

前置条件：Java 21、Maven 3.9+、Docker（用于 Redis / PostgreSQL）、可选 NVIDIA GPU（真实 vLLM）。

```powershell
# 1. 构建（含单元测试；仅打包可加 -SkipTests）
.\scripts\build.ps1

# 2. 启动 Redis(16380) / PostgreSQL(15432)，再启动控制面与网关
.\scripts\start-local.ps1

# 3. 注册模型、部署 2 个副本并发起真实流式调用
.\scripts\demo.ps1

# 4. 完整端到端验证（68 项检查）
python .\scripts\verify_platform.py

# 5. 多并发档位真实压测（持久连接、固定 Token 数、支持流式/非流式）
python .\scripts\loadtest.py --model qwen-real --concurrencies 1,4,8,16,24 `
  --requests 24 --max-tokens 64 --include-usage --ignore-eos --label my-loadtest

# 6. V2 优先级隔离场景（P3 饱和背景 + P0 探测）
python .\scripts\v2_scenarios.py --model v2-bench --background 8 --duration 12
```

启动后：

| 入口 | 地址 | 默认凭据（本地开发） |
| --- | --- | --- |
| 管理后台 | http://localhost:18081 | Admin Key: `infermesh-admin-key` |
| 推理网关 | http://localhost:18080 | API Key: `infermesh-local-key` |
| 限流测试 Key | — | `infermesh-burst-key`（20 rpm） |
| Prometheus / Grafana | http://localhost:19090 / http://localhost:13000 | 仅 Compose 栈；Grafana admin/admin |

```bash
curl -N http://localhost:18080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer infermesh-local-key" \
  -d '{"model":"qwen-7b","stream":true,"max_tokens":32,
       "messages":[{"role":"user","content":"介绍一下分布式系统"}]}'
```

响应头包含 `X-InferMesh-Worker`（选中的实例）、`X-InferMesh-Strategy`、`X-InferMesh-Attempt`、`X-InferMesh-Request-Id`。

### Docker Compose 方式

```powershell
.\scripts\build.ps1 -SkipTests
docker compose -f deploy/docker-compose.yml up -d --build
```

Compose 包含 Redis、PostgreSQL、控制面（容器内使用本地编排器管理 Mock Worker）、网关、Prometheus、Grafana。控制面：`http://localhost:18081`，网关：`http://localhost:18080`。详见 [实现说明](docs/13-implementation.md)。

停止与清理：

```powershell
.\scripts\stop-local.ps1            # 停止 Java 进程并移除本地 Redis/Postgres 容器
.\scripts\stop-local.ps1 -AppsOnly  # 只停止应用，保留基础设施容器
```

## 已实现能力

| 能力 | 状态 | 说明 |
| --- | --- | --- |
| OpenAI 兼容网关 | ✅ | `/v1/chat/completions`、`/v1/completions`、`/v1/models`；WebFlux 非阻塞 SSE 透传 |
| 认证与多租户限流 | ✅ | API Key / Admin Key；Redis Lua 令牌桶 + 本地降级 |
| 多实例负载均衡 | ✅ | Round Robin、Least Loaded、LLM-aware（Filter–Score–Pick）；标签感知指标 + 实时 EWMA；陈旧/缺失指标惩罚；近等分轮转；可运行时热切换 |
| 请求优先级 | ✅ V2 | P0–P3；租户 API Key 策略 + `X-InferMesh-Priority`（越权降级）；队列全局有效优先级 + Aging；P0/P1 headroom |
| 动态请求队列 | ✅ V2 | Redis 每模型优先级 ZSET + 租户 ZSET + 过期索引；Leader CAS 选主 Dispatcher；lookahead + 租户轮转；取消/超时/过期清理 |
| 分层并发限制 | ✅ V2 | 租户 → 模型 → Worker 租约单 Lua 原子获取；P0/P1 headroom；租约自动续租；Redis 不可用本地分层降级 |
| 过载准入控制 | ✅ | 容量满时进入全局优先队列等待（默认 `queue.max-wait-ms=30s`）；队列满/超时返回 `queue_full` / `queue_timeout` |
| 熔断与降级 | ✅ | 三态熔断器 + 4xx 中性结果；L0–L3 降级阶梯（L1 拒 P3，L2 拒 P2/P3，L3 仅 P0）+ 迟滞 + 手动覆盖 TTL |
| GPU 显存/队列路由 | ✅ | vLLM `kv_cache_usage_perc`（GPU KV 显存压力）+ `num_requests_waiting`（队列长度）+ EWMA TTFT/TPOT 评分；DCGM 绝对显存可行性列为后续 |
| LLM 感知指标 | ✅ | 直接抓取 vLLM/mock 的 `/metrics`：运行/等待请求、KV Cache、TTFT、TPOT |
| Redis 原子并发预占 | ✅ | ZSET 租约 + requestId 幂等 + 逐请求 TTL + pending 计数 + 同网关选择锁 |
| 熔断与健康隔离 | ✅ | CLOSED / OPEN / HALF_OPEN；按失败率与慢调用率统计 |
| 流式故障语义 | ✅ | 首个 Token 前自动换实例重试；已输出 Token 后返回 SSE `stream_interrupted` 事件 |
| 模型注册与部署 | ✅ | PostgreSQL Model Registry；`POST /admin/models`、`/deploy`、`/scale`、`DELETE` |
| 期望状态对账 | ✅ | 周期 + 事件对账；拉起/重启/清理 Worker；状态机 `DEPLOYING → RUNNING ↔ DEGRADED` |
| 优雅下线 | ✅ | `DRAINING` 摘流 → 等待 Redis 租约清空/超时 → 终止进程 |
| 自动扩缩容 | ✅ | 内置控制器：等待队列/KV Cache 阈值 + 冷却 + min/max；支持手动触发评估 |
| 真实 vLLM 接入 | ✅ | 外部 Worker 注册；已实测真实 Qwen2.5-0.5B 流式推理与指标解析 |
| 管理 Dashboard | ✅ | 实时 Worker 分数、KV 使用率、熔断状态、策略切换、扩缩容操作 |
| Mock Worker | ✅ | OpenAI 兼容 SSE、Prometheus 指标、并发排队模拟、故障/延迟注入 |
| Kubernetes / KEDA 集成 | 🚧 | 已提供 K8s 清单与 RBAC；Fabric8 原生编排与 KEDA ScaledObject 为下一步 |
| Prefix Cache 感知 / 多租户公平调度 / P-D 分离 | 🚧 | 阶段六进阶方向，设计保留在文档中 |

## 架构概览

```mermaid
flowchart LR
    C["Clients / OpenAI SDK"] --> G["infermesh-gateway<br/>WebFlux · Auth · Rate Limit · Scheduler · SSE Proxy"]
    G <--> R[("Redis<br/>registry · leases · rate limits")]
    G --> W1["Mock Worker / vLLM"]
    G --> W2["Mock Worker / vLLM"]
    G --> W3["vLLM Real Worker"]
    CP["infermesh-control-plane<br/>Registry · Reconciler · Autoscaler · Dashboard"] --> PG[("PostgreSQL")]
    CP <--> R
    CP --> KP["Local process orchestrator / K8s workers"]
    KP --> W1
    KP --> W2
    W1 --> P["Prometheus"]
    W2 --> P
    W3 --> P
```

**核心设计选择**：

- **不重复造推理引擎**：vLLM 负责模型加载、Continuous Batching、KV Cache 与 GPU 推理；InferMesh 负责调度、管理、路由、弹性伸缩与容错。
- **第一版优先副本扩展（Replica Scaling）**：不自研 Tensor Parallel，超大模型可复用 vLLM 原生分布式推理。
- **控制面与数据面分离**：控制面管理模型与部署；网关只负责请求路径，不调用 Kubernetes API。
- **状态可恢复**：模型与部署元数据在 PostgreSQL；Worker 注册表、限流桶与并发租约在 Redis。
- **实验数据真实**：不预设性能数字；压测结果与复现命令见 [测试与性能实验](docs/09-testing.md)。

## 实测结果摘要（2026-12-22，本机，含第二轮迭代）

完整方法、A/B 对比与 JSON 路径见 [09 · 测试与性能实验](docs/09-testing.md) 9.10 节。

### 调度策略对比（Mock Worker，3 副本，其中 1 个注入 SLOW +800ms）

`requests=48, concurrency=8, max_tokens=32`，最终默认配置（权重 0.20/0.15/0.20/0.45，近等分轮转）：结果文件 `benchmarks/results/benchmark-20261222-023714.json`。

| 策略 | 成功 | TTFT 平均 | TTFT P50 | TTFT P95 | 请求吞吐 | Worker 分布 |
| --- | --- | --- | --- | --- | --- | --- |
| Round Robin | 48/48 | 370.90 ms | 108.85 ms | 921.87 ms | 7.732 req/s | 16 / 16 / 16 |
| Least Loaded | 48/48 | 335.64 ms | 108.82 ms | 907.66 ms | 7.763 req/s | 20 / 14 / 14 |
| **LLM-aware** | **48/48** | **117.53 ms** | **107.01 ms** | **109.75 ms** | **10.857 req/s** | 24 / 23 / 1（慢） |

- 与调优前的默认配置（LLM-aware 平均 214.82ms / P95 898.17ms）相比，平均 TTFT **-45.3%**、P95 **-87.8%**；与 Round Robin 相比平均 TTFT **-68.3%**、P95 **-88.1%**、吞吐 **+40.4%**。
- 公平性 A/B（真实 vLLM，顺序 40 请求）：Least Loaded 分布由 17/23（CV 0.15）改善为 20/20（CV 0.00）。
- （Mock 合成环境数据，不代表真实 GPU 性能。）

### 真实 vLLM 两副本推理与稳定性

vLLM 0.35.0 + Qwen2.5-0.5B-Instruct，RTX 4070 Laptop 8GB，两个真实副本（`18010`/`18011`），固定输出 64 Token（`ignore_eos=true`），每档 24 请求：

| 并发 | 成功 | Token 吞吐 | TTFT P50 | TTFT P95 | 端到端 P95 | 说明 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 24/24 | 58.13 tok/s | 41.75 ms | 45.60 ms | 1149 ms | 基线 |
| 4 | 24/24 | 190.73 tok/s | 58.58 ms | 71.80 ms | 1521 ms | |
| 8 | 24/24 | 379.82 tok/s | 69.18 ms | 80.28 ms | 1377 ms | |
| 16 | 24/24 | 554.48 tok/s | 76.54 ms | 82.74 ms | 1389 ms | 容量上限（2×8） |
| 24 | 24/24 | 541.62 tok/s | 80.97 ms | 1523.97 ms | 2822 ms | 超容量，经有界等待全部成功 |

- **容量等待 A/B（c=24）**：成功率 16/24（66.7%）→ **24/24（100%）**；持续 24 VU × 96 请求成功率 16/96（16.7%）→ **82/96（85.4%）**；代价是排队请求的 TTFT 尾延迟增加（可配置 `capacity-wait-ms` 权衡）。
- **持续稳定性（c=16，240 请求）**：240/240 成功，11.776 req/s，753.66 tok/s，TTFT P50 73.82ms / P95 98.68ms / P99 106.46ms，Worker 分布 120/120，重试 0；网关内存 430.8MB → 434.3MB，结束后 Redis 租约清空、熔断均为 `CLOSED`。结果文件 `benchmarks/results/loadtest-20261222-023846.json`。

### V2 分布式调度压测（2026-12-23）

- **优先级隔离**（Mock，2×4 容量，P3 饱和 + P0 探测）：P0 20/20，TTFT 平均 125.07ms / P95 142.52ms；P3 62/62，TTFT 平均 574.42ms / P95 1714.34ms；队列按优先级正确插队。
- **队列并发扫描**（容量 8）：c=8/16/32 均 32/32 成功；c=32 时请求吞吐 16.195 req/s、Worker 分布 16/16、0 重试；TTFT 随排队上升（P50 849.64ms）。
- **持续稳定性**（c=32 超容量 4×，160 请求）：160/160 成功，18.446 req/s，295.14 tok/s，P50 TTFT 121.11ms/P95 7730.37ms（排队）；Worker 分布 80/80；网关内存 601.9MB → 569.3MB；结束后 Redis 租约/限制键清空、队列深度 0、降级 L0。
- **真实 vLLM 轻量回归**（2 副本，c=1/4/8，32 tokens）：c=1/4/8 各档 16/16 成功，c=8 吞吐 335.65 tok/s、TTFT P50 75.88ms、Worker 分布 8/8。
- 完整数据与 V2 故障记录见 [09 · 测试与性能实验](docs/09-testing.md) 9.11。

## 技术文档导航

| 文档 | 内容 |
| --- | --- |
| [01 · 项目概述与核心概念](docs/01-overview.md) | 项目定位、问题定义、副本扩展 vs 模型并行、请求生命周期 |
| [02 · 系统架构](docs/02-architecture.md) | 分层架构、组件职责、运行单元、架构原则 |
| [03 · 请求调度器设计](docs/03-scheduler.md) | Round Robin、Least Loaded、Filter–Score–Pick、Redis 原子预占、降级 |
| [04 · 模型实例管理](docs/04-instance-management.md) | Model Registry、管理 API、数据库、期望状态对账 |
| [05 · 自动扩缩容](docs/05-autoscaling.md) | 推理指标、扩缩容策略、KEDA 设计、GPU 资源约束 |
| [06 · 故障处理与高可用](docs/06-fault-tolerance.md) | 故障矩阵、熔断、流式中断语义、优雅下线、降级 |
| [07 · 技术选型](docs/07-tech-stack.md) | 技术栈与选型理由、WebFlux 流式代理要点 |
| [08 · 实施路线图](docs/08-roadmap.md) | 六个里程碑、验收标准与演进方向 |
| [09 · 测试与性能实验](docs/09-testing.md) | 测试策略、指标定义、**实际实验结果**与复现命令 |
| [10 · 开源生态对照](docs/10-ecosystem.md) | KServe / llm-d / vLLM 对照与学习策略 |
| [11 · 交付物与简历模板](docs/11-deliverables-and-resume.md) | 交付物清单、演示脚本、简历模板与面试要点 |
| [12 · 优先级与工程原则](docs/12-priorities-and-principles.md) | 能力优先级、常见误区、工程习惯 |
| [13 · 实现说明与运行指南](docs/13-implementation.md) | **当前代码结构、启动方式、验证结果、与设计文档的差异、已知限制** |
| [14 · API 参考](docs/14-api-reference.md) | 网关/控制面/Mock Worker 全部接口、错误码、Redis 键约定 |
| [15 · 配置参考](docs/15-configuration.md) | 所有配置项、默认值、环境变量、端口与凭据 |
| [16 · 运维手册](docs/16-operations.md) | 部署形态、真实 vLLM 接入、监控指标/PromQL、故障排查、安全与升级 |
| [17 · 架构决策记录（ADR）](docs/17-adr.md) | 关键技术取舍（WebFlux 网关、Redis ZSET 租约、本地编排、熔断/Autoscaler 等） |
| [18 · V2 技术方案：分布式请求调度](docs/18-v2-distributed-scheduling.md) | 多实例负载均衡、请求优先级、动态队列、并发限制、故障剔除、熔断降级、GPU 显存/队列路由的技术方案与选型（实现状态见 18.9） |
| [术语表](docs/glossary.md) | TTFT、TPOT、KV Cache、EPP 等术语 |

## 项目结构

```text
InferMesh/
├── infermesh-common/          # 指标解析、注册 DTO、共享常量
├── infermesh-gateway/         # 网关、调度、Redis 租约、熔断、SSE 代理
├── infermesh-control-plane/   # 管理 API、对账、扩缩容、Redis 发布、Dashboard
├── infermesh-mock-worker/     # vLLM 兼容 Mock Worker（开发/测试/故障注入）
├── scripts/                   # build / start / stop / demo / verify / benchmark
├── deploy/                    # Docker Compose、Dockerfile、Prometheus、Grafana、K8s
├── benchmarks/results/        # 实测压测 JSON
└── docs/                      # 技术文档
```

## 三个核心问题

1. **如何设计一个真正懂大模型负载的分布式调度器？**
2. **如何用 Kubernetes 管理 GPU 推理服务的生命周期？**
3. **如何通过性能指标驱动自动扩缩容，并保证系统在故障下仍然可用？**

前两个问题的调度算法、实例管理与对账已在本地可运行实现中落地；Kubernetes 原生驱动（Fabric8）与 KEDA 是接下来从本地编排走向生产环境的演进方向。

## 参考与生态

- [vLLM](https://docs.vllm.ai/) — 推理引擎、Continuous Batching、KV Cache、Prometheus 指标
- [llm-d](https://github.com/llm-d/llm-d) — LLM 感知路由、Endpoint Picker、KV Cache 感知
- [KServe](https://kserve.github.io/website/) — 模型生命周期管理控制平面
- [KEDA](https://keda.sh/) — 基于外部指标的自动扩缩容
- [Red Hat：Combining KServe and llm-d](https://developers.redhat.com/articles/2026/04/21/kserve-llm-d-optimized-gen-ai-inference) — 参考架构

设计与实现的详细对照见 [13 · 实现说明与运行指南](docs/13-implementation.md)。

## 参与开发

- [CONTRIBUTING.md](CONTRIBUTING.md) — 开发环境、代码约定、新增调度策略/接口/部署的检查清单与提交前验证。
- [CHANGELOG.md](CHANGELOG.md) — 版本变更与已实现能力记录。
- 文档入口：[README 文档导航](#技术文档导航) · [API 参考](docs/14-api-reference.md) · [配置参考](docs/15-configuration.md) · [运维手册](docs/16-operations.md) · [架构决策记录](docs/17-adr.md)。

