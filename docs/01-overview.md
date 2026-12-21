# 01 · 项目概述与核心概念

## 1.1 项目定位

**InferMesh** 是一个面向大模型推理的**轻量级云原生调度平台**。

它不是简单地用 Spring Boot 调用一个 vLLM 接口，而是要解决一个完整的基础设施问题：

> 当多个用户同时请求不同模型时，平台如何根据模型类型、实例负载、GPU 显存和请求状态，把请求分配到合适的推理实例，并在实例过载或故障时维持服务？

这个定位把后端开发、分布式系统、容器编排和大模型推理串在一起，适合作为 AI Infra 方向的核心项目。

**一个重要的设计选择：不要从零实现模型推理引擎。**

使用 vLLM 负责模型加载、Batching 和 GPU 推理；InferMesh 主要实现它上面的**调度、管理、路由、弹性伸缩和容错平台**。这才是项目最值得体现的部分。

## 1.2 要解决的问题

平台需要同时处理以下问题：

| 问题域 | 具体挑战 |
| --- | --- |
| 多模型 / 多版本路由 | 不同用户请求不同模型（如 `qwen`、`llama`），需要按模型标识路由到对应服务池 |
| 负载感知调度 | 不同 Worker 的排队、运行请求、KV Cache 使用率、TTFT 差异很大，不能盲目均匀分发 |
| 请求异构性 | 短 Prompt 与超长上下文消耗的计算和显存差异巨大，单纯按请求数调度不够 |
| 并发竞争 | 多个 Gateway 同时读取到相同的旧监控数据，可能把大量请求同时打向同一个"看起来最空闲"的 Worker |
| 实例生命周期 | 模型加载耗时很长，Pod 启动不等于可以接收请求；需要就绪检测、注册与对账 |
| 弹性伸缩 | 大模型推理的瓶颈不是 CPU，需要基于等待队列、KV Cache、TTFT 等指标扩缩容 |
| 故障与流式语义 | Worker 宕机、超时、GPU 显存不足；流式响应已输出部分 Token 后不能透明重试 |
| 多租户治理 | 身份认证、API Key、限流与配额，避免单个租户耗尽平台资源 |

## 1.3 典型场景

假设有 1000 个用户同时访问平台，用户发来请求：

```json
{
  "model": "qwen",
  "messages": [
    {"role": "user", "content": "介绍一下分布式系统"}
  ],
  "stream": true
}
```

平台后面有三个模型实例（Worker A / Worker B / Worker C），每个实例是独立的模型服务，拥有自己的 GPU 资源：

```mermaid
flowchart LR
    C["1000 个客户端<br/>同时提交推理请求"] --> G["InferMesh Gateway<br/>统一入口：认证、校验、限流、流式代理"]
    G --> S["Request Scheduler<br/>1 Filter 过滤不可用实例<br/>2 Score 计算负载分数<br/>3 Pick 选择目标实例"]
    S --> WA["Worker A<br/>低负载 · vLLM · GPU 0"]
    S --> WB["Worker B<br/>中负载 · vLLM · GPU 1"]
    S --> WC["Worker C<br/>高负载 · vLLM · GPU 2"]
    WA --> SSE["Worker 执行推理<br/>通过 SSE 返回 Token"]
    WB --> SSE
    WC --> SSE
    SSE --> R["客户端持续接收生成结果"]
```

平台要做的是：让 1000 个用户的请求合理地分布到这些 Worker 上，而不是让所有请求都挤到同一个实例。

## 1.4 两个容易混淆的核心概念

### 1.4.1 模型副本扩展（Replica Scaling）

一份模型部署多个副本，每个副本都能独立处理请求：

```mermaid
flowchart TB
    M["Qwen Model"] --> A["Pod A<br/>GPU 0"]
    M --> B["Pod B<br/>GPU 1"]
    M --> C["Pod C<br/>GPU 2"]
```

- 每个副本都能独立完成完整推理。
- 主要解决**请求吞吐量**和**可用性**问题。
- InferMesh 第一版优先实现这一模式。

### 1.4.2 模型内部并行（Model Parallelism）

当某个模型太大，一张 GPU 装不下时，需要把模型分布到多张 GPU 上：

```mermaid
flowchart TB
    M["One Large Model"] --> G0["GPU 0<br/>Layers"]
    M --> G1["GPU 1<br/>Layers"]
    G0 <-->|"联合计算"| G1
```

主要涉及：

- **Tensor Parallelism（张量并行）**：把单层内的矩阵计算切分到多张 GPU。
- **Pipeline Parallelism（流水线并行）**：把不同层放到不同 GPU 上，按流水线方式执行。

vLLM 支持这些不同的分布式推理模式。对于能够放进单张 GPU 的模型，不需要为了分布式而强行使用张量并行。

### 1.4.3 两者对比

| 维度 | 模型副本扩展（Replica Scaling） | 模型内部并行（Model Parallelism） |
| --- | --- | --- |
| 解决的问题 | 能同时服务多少请求、可用性 | 一个模型能否跨多张 GPU 执行 |
| 资源形态 | 多个独立副本，每个副本通常 1 张 GPU | 一个副本占用多张 GPU（TP / PP） |
| 扩展收益 | 提升吞吐、降低单点故障影响 | 让超大模型放得下、跑得动 |
| 调度复杂度 | 平台负责副本间路由与负载均衡 | 通常由推理引擎内部通信与切分处理 |
| InferMesh v1 策略 | **优先实现** | 不自行实现；超大模型可复用 vLLM 原生能力 |

## 1.5 请求生命周期

一条推理请求在 InferMesh 中的完整生命周期如下（调度细节见 [03 · 请求调度器设计](03-scheduler.md)）：

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as Gateway
    participant R as Router
    participant S as Scheduler
    participant Q as Redis
    participant W as vLLM Worker

    C->>G: POST /v1/chat/completions (stream=true)
    G->>G: API Key 认证 / 限流 / 请求校验
    G->>R: 解析 model 字段
    R->>S: 获取该模型对应的候选 Worker 池
    S->>S: Filter → Score → Pick
    S->>Q: Lua 脚本原子预占并发额度
    Q-->>S: 预占成功
    S-->>G: 返回目标 Worker
    G->>W: 转发推理请求
    W-->>G: SSE Token 流
    G-->>C: SSE Token 流
    W-->>G: 流结束
    G->>Q: 释放并发额度
```

关键点：

1. **Gateway 只做接入层职责**：认证、限流、校验、流式代理，不直接执行推理。
2. **Router 按模型标识找到服务池**：模型版本、部署状态决定候选 Worker。
3. **Scheduler 负责选实例并预占额度**：先 Filter、再 Score、再 Pick，最后通过 Redis 原子预占。
4. **Worker 执行推理并流式返回 Token**：vLLM 以 OpenAI 兼容 API 和 SSE 输出结果。
5. **无论成功、失败还是客户端取消，都必须释放预占额度**（配合 TTL 兜底）。

## 1.6 项目边界与非目标

明确"不做什么"和"做什么"同样重要：

| 类别 | 内容 |
| --- | --- |
| 不做 | 自研推理引擎、CUDA 算子、模型训练 / 微调、Tokenizer 实现 |
| 不做（v1） | 自研 Tensor Parallel / Pipeline Parallel |
| 不做（v1） | 直接部署完整 KServe + llm-d 替代自己的平台 |
| 不做（v1） | 一开始拆成十几个微服务 |
| 不做（v1） | 多集群、多地域容灾、复杂计费系统 |
| 做 | OpenAI 兼容推理网关、SSE 流式代理、认证与限流 |
| 做 | 多实例注册、健康检查、负载均衡、LLM 感知调度 |
| 做 | Redis 原子并发额度预占与释放 |
| 做 | 基于 Kubernetes 的模型部署、实例生命周期与期望状态对账 |
| 做 | 基于指标驱动的自动扩缩容、熔断、优雅下线与故障恢复 |
| 做 | 可复现的压测与对比实验，形成真实性能报告 |

## 1.7 阶段成功标准

从用户视角，项目逐步达成以下可验证的结果：

- **阶段一**：客户端可以通过 InferMesh 调用模型，而不是直接访问 vLLM；流式输出正常。
- **阶段二**：三个模型实例共同处理请求；关闭一个实例后，请求能转移到其他可用实例。
- **阶段三**：在相同请求负载下，用实测数据证明智能调度相较简单轮询改善了哪些指标。
- **阶段四**：可以通过管理 API 部署和删除模型服务，新 Worker 自动完成注册。
- **阶段五**：模拟高并发流量，观察到扩容、缩容与节点异常恢复；流式请求中断语义正确。
- **阶段六**：对进阶方案进行对比实验，形成性能实验报告。

各阶段详细验收标准见 [08 · 实施路线图](08-roadmap.md)，测试方法见 [09 · 测试与性能实验](09-testing.md)。
