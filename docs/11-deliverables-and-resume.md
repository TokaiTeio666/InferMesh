# 11 · 交付物与简历模板

## 11.1 最终交付物

希望这个项目最后不只是一个能够运行的 Demo，而是一套完整的系统工程作品。建议最终交付：

| 交付物 | 内容 |
| --- | --- |
| 核心代码 | Gateway、Scheduler、Control Plane |
| 模型服务 | vLLM Workers |
| 部署配置 | Docker Compose、Kubernetes YAML |
| 管理后台 | 模型部署、实例状态、监控 |
| 调度算法 | 轮询、最小负载、LLM-aware |
| 测试报告 | 吞吐、延迟、调度算法对比 |
| 系统文档 | 架构图、模块设计、故障处理 |
| 演示视频 | 部署模型、并发请求、自动扩容和故障恢复 |

## 11.2 各交付物的建议内容

### 核心代码

- `infermesh-gateway`：OpenAI 兼容入口、认证、限流、SSE 流式代理、Router、三种调度策略、熔断、Redis 原子预占与降级。
- `infermesh-control-plane`：模型注册、部署、Worker 状态同步、Reconciler、扩缩容控制。
- Mock Worker 与测试代码：单元测试、集成测试、压测脚本、故障注入脚本。

### 部署配置

- `docker-compose.yml`：Gateway、Control Plane、Mock Worker / vLLM Worker、Redis、PostgreSQL、Prometheus、Grafana。
- Kubernetes YAML：Namespace、Deployment、Service、Probe、RBAC、KEDA ScaledObject、PDB 等。
- 环境配置模板与运行说明（不含真实密钥）。

### 管理后台（简化）

不要求复杂前端，可以是：

- Swagger / OpenAPI 管理 API 页面，或
- 一个简单的模型列表、部署状态、Worker 列表与扩缩容事件页面，或
- Grafana 看板（Worker 状态、延迟、吞吐、队列、扩缩容事件）。

### 测试报告

包含 [09 · 测试与性能实验](09-testing.md) 中的三组实验：

- 实验一：调度算法对比。
- 实验二：高并发压测。
- 实验三：故障与恢复测试。

报告必须基于真实测试结果，记录环境、负载模型、原始数据与结论。

### 系统文档

即本目录下的技术文档，并在项目推进过程中持续更新：

- 架构图与模块设计。
- 调度算法与配置。
- 故障处理与降级策略。
- 已知限制与后续演进。

### 演示视频（建议 5～10 分钟）

| 时间 | 演示内容 |
| --- | --- |
| 0:00～1:00 | 项目定位与架构介绍 |
| 1:00～2:30 | 通过管理 API 部署模型，Pod 启动、加载、就绪并注册 Worker |
| 2:30～4:00 | 客户端通过 InferMesh 发起流式请求，观察 SSE 输出与调度日志 |
| 4:00～5:30 | 并发请求分布到多个 Worker，展示调度决策（Round Robin vs LLM-aware） |
| 5:30～7:00 | 高并发流量下自动扩容，流量下降后缩容（含优雅下线） |
| 7:00～8:30 | 故障演练：关闭 Worker、超时熔断、Pod NotReady、流式中断处理 |
| 8:30～10:00 | 实验结果与总结 |

## 11.3 简历表达模板

> 项目完成并取得真实测试数据后，可以采用下面的表达方式。**实验结果部分必须在实际测试后填写，不预设、不编造结果。**

**InferMesh — Distributed LLM Serving Platform**

主项目

Java · Spring Boot · Redis · vLLM · Kubernetes · Prometheus · KEDA

**项目介绍**

面向大语言模型高并发推理场景，设计并实现分布式模型推理服务平台，支持多模型实例管理、LLM 感知请求调度、动态扩缩容、流式响应及故障恢复。

**核心工作**

1. 基于 Spring Cloud Gateway 实现 OpenAI 兼容推理网关，支持 SSE 流式代理、请求鉴权与多租户限流。
2. 设计 Filter–Score–Pick 请求调度算法，结合请求队列、运行负载、KV Cache 使用率和 TTFT 等指标实现模型实例动态选择。
3. 基于 Redis Lua 实现 Worker 并发额度原子预占与释放，解决多调度节点同时分配请求造成的负载竞争问题。
4. 基于 Kubernetes 实现模型实例生命周期管理、健康检查和异常实例自动恢复。
5. 基于 Prometheus 和 KEDA 实现指标驱动的模型副本自动扩缩容。
6. 通过自研持久连接压测脚本（`loadtest.py` / `benchmark.py`）和真实模型压测，对比不同调度策略与过载策略下的吞吐量、TTFT、P95/P99 延迟与成功率。

**实验结果**

> 以下为 2026-12-22 在本机环境（RTX 4070 Laptop 8GB，vLLM 0.35.0，Qwen2.5-0.5B-Instruct）
> 实测；Mock 调度实验仅用于说明调度差异，不应当作真实 GPU 性能。完整数据与 A/B 见 [09 · 测试与性能实验](09-testing.md) 9.10。

- **真实 vLLM 两副本、多并发档位**（每个响应固定 64 Token，`ignore_eos=true`，每档 24 请求）：c=16 时 24/24 成功、Token 吞吐 554.48 tok/s、TTFT P50 76.54ms / P95 82.74ms、端到端 P95 1388.73ms；c=24（超 2×8 容量）经有界容量等待 24/24 成功、吞吐 541.62 tok/s、TTFT P95 1523.97ms（含排队等待）。
- **持续稳定性**（c=16，240 请求）：240/240 成功、11.776 req/s、753.66 tok/s、TTFT P50 73.82ms / P95 98.68ms / P99 106.46ms；Worker 分布 120/120、0 重试；网关工作集内存 430.8MB → 434.3MB，结束后 Redis 租约清空。
- **Mock 调度对比**（3 副本、其中 1 个注入 +800ms 慢延迟，48 请求、8 并发、32 max_tokens）：调优后 LLM-aware 平均 TTFT 117.53ms、P95 109.75ms、10.857 req/s；Round Robin 平均 370.90ms、P95 921.87ms、7.732 req/s（平均 TTFT -68.3%、P95 -88.1%、吞吐 +40.4%）；相较调优前默认权重（平均 214.82ms / P95 898.17ms）平均 -45.3%、P95 -87.8%。
- **过载容量等待 A/B**（真实 vLLM，c=24）：短突发成功 16/24 → 24/24（66.7% → 100%）；24 VU × 96 请求持续突发 16/96 → 82/96（16.7% → 85.4%），代价是排队请求的 TTFT 尾延迟增加（3s 等待预算可配置）。
- **公平性 A/B**（真实 vLLM，顺序 40 请求）：Least Loaded 分布 17/23（CV 0.15）→ 20/20（CV 0.00）。
- 更长时（小时级）压测与多 GPU 副本扩展基线：后续补充。
- Worker 故障恢复时间：端到端已通过故障重试、熔断隔离与缩容摘流验证；精确恢复时延基线待按统一实验脚本补充。

## 11.4 简历写作原则

| 原则 | 说明 |
| --- | --- |
| 真实数据 | 只写实际测得的数字，并注明测试环境、模型与负载条件 |
| 区分贡献 | 写清楚自己实现了什么（调度、预占、对账、扩缩容），而 vLLM / Kubernetes 提供的是什么 |
| 突出难点 | 重点表达并发竞争、流式中断语义、期望状态对账、优雅下线等真实工程问题 |
| 避免堆砌 | 不罗列技术名词；每条工作都说明"做了什么 → 解决什么问题 → 有什么效果" |
| 注明规模 | 如 "在 2 张 / 4 张 GPU、3 个 Worker 副本、N 并发下测得 …" |
| 诚实表达局限 | 若某优化在单卡环境下未体现明显收益，可如实说明实验条件 |

## 11.5 面试讲述要点

1. **架构分层**：为什么控制面与数据面分离？为什么 Java 负责调度代理而不是推理？
2. **调度器**：为什么轮询不够？Least Loaded 的缺陷是什么？Filter–Score–Pick 每步解决什么问题？权重怎么定？
3. **并发竞争**：多个 Gateway 同时调度会出现什么问题？Redis Lua 预占如何解决？TTL、幂等释放、降级怎么处理？
4. **实例管理**：容器 Running 和模型 Ready 的区别？为什么需要 Startup Probe？期望状态对账解决什么漂移？
5. **扩缩容**：为什么不能只看 CPU？为什么扩缩容不对称？如何避免 GPU 不足时无限扩容？
6. **故障处理**：熔断三状态是什么？流式请求已输出部分 Token 后为什么不能透明重试？优雅下线流程？
7. **实验**：你测了什么？基线是什么？结果如何解释？有哪些局限性？

## 11.6 仓库目录约定（建议）

后续进入开发阶段，建议采用如下目录结构：

```text
InferMesh/
├── README.md
├── docs/                          # 技术文档（当前内容）
├── infermesh-parent/              # Maven 父工程
│   ├── infermesh-gateway/         # 网关 + Router + Scheduler 模块
│   ├── infermesh-control-plane/   # 模型注册、部署、对账、扩缩容
│   └── infermesh-common/          # 公共模型、配置、错误定义
├── mock-worker/                   # Mock 推理 Worker（开发 / 测试）
├── deploy/
│   ├── docker-compose/            # 本地开发环境
│   └── kubernetes/                # K8s YAML、KEDA ScaledObject、RBAC
├── benchmarks/
│   ├── k6/                        # 压测脚本
│   └── experiments/               # 实验配置与结果
└── scripts/                       # 构建、启动、故障注入辅助脚本
```
