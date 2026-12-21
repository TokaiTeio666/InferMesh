# 10 · 开源生态对照

## 10.1 工业界参考架构：KServe + llm-d + vLLM

相关文章和项目很值得研究，建议把它们作为 InferMesh 的工业界参考架构。

| 组件 | 角色 |
| --- | --- |
| **KServe** | 控制平面：管理模型生命周期、部署、自动伸缩等 |
| **llm-d** | LLM 感知路由：请求调度、Endpoint Picker、KV Cache 感知 |
| **vLLM** | 模型执行：推理计算、Batching、KV Cache 等 |

参考：

- [Red Hat：Combining KServe and llm-d](https://developers.redhat.com/articles/2026/04/21/kserve-llm-d-optimized-gen-ai-inference)
- [llm-d Architecture](https://github.com/llm-d/llm-d/blob/main/docs/architecture/README.md)

## 10.2 InferMesh 模块映射

| 工业界组件 | InferMesh 对应模块 |
| --- | --- |
| KServe | Control Plane |
| llm-d Router / EPP | Request Scheduler |
| InferencePool | Model Worker Pool |
| vLLM | Model Server |
| KEDA | Autoscaling |

```mermaid
flowchart LR
    subgraph Industry["工业界参考"]
        KS["KServe<br/>控制平面"]
        LD["llm-d Router / EPP<br/>LLM 感知路由"]
        IP["InferencePool"]
        VL["vLLM"]
    end

    subgraph IM["InferMesh"]
        CP["Control Plane"]
        SCH["Request Scheduler<br/>Filter–Score–Pick"]
        POOL["Model Worker Pool"]
        SRV["vLLM Workers"]
    end

    KS -.对应.-> CP
    LD -.对应.-> SCH
    IP -.对应.-> POOL
    VL -.对应.-> SRV
```

## 10.3 值得关注的细节

### KServe：LLMInferenceService 与 InferenceService

KServe 的 `LLMInferenceService` 与普通 `InferenceService` 面向的部署需求有所区别，前者更适合高级 LLM Serving 场景，例如**前缀感知路由**和**分离式推理**（Prefill / Decode Disaggregation）。研究控制平面时值得对比两类资源的抽象方式。

### llm-d：Filter–Score–Pick 与 Endpoint Picker

llm-d 的重要设计方向包括：

- **Endpoint Picker（EPP）**：根据实时指标、KV Cache 状态和路由策略选择实例，而不是简单负载均衡。
- **Filter–Score–Pick 调度框架**：先过滤不满足条件的端点，再打分，最后选择。
- **KV Cache 感知 / Prefix Cache-aware Routing**：尽可能把相同前缀的请求路由到已缓存该前缀的实例，减少重复 Prefill。

InferMesh 的调度器参考了这一设计思想，但采用自己实现的加权评分与 Redis 并发额度预占，便于理解底层机制与做实验对比。

### vLLM：推理引擎能力

- Continuous Batching 与 PagedAttention KV Cache 管理。
- OpenAI 兼容 API 与 SSE 流式输出。
- Prometheus 指标（running / waiting 请求、KV Cache、TTFT、TPOT 等）。
- Prefix Caching 能力（为前缀感知路由提供基础）。
- Tensor Parallel / Pipeline Parallel 等模型内部并行能力。

## 10.4 Gateway API Inference Extension（进阶对接）

后续可以尝试把自研 Scheduler 接入 **Gateway API Inference Extension**（Kubernetes 中用于 LLM 推理流量路由的标准扩展点），与 llm-d EPP 在同一层面上对比路由策略与效果。

可能的接入方式：

- 将 InferMesh 的 Worker 池暴露为 InferencePool 等标准资源。
- 实现符合扩展点协议的外部选择器（Extension）或 Endpoint Picker 逻辑。
- 对比自研调度器与 EPP 的指标、配置复杂度与可扩展性。

> 这一项属于阶段六的可选研究方向，需先完成自研核心平台并验证稳定性。

## 10.5 学习策略

建议采用这样的学习策略：

1. **先自己实现** InferMesh 的 Gateway、Scheduler 和 Control Plane。
2. **研究 llm-d 的 Filter–Score–Pick 设计**，比较自己的算法。
3. **研究 KServe 的控制平面** 和 Kubernetes 资源管理。
4. **后续尝试把自己的 Scheduler 接入 Gateway API Inference Extension**。

这样，你不是单纯地部署几个开源软件，而是在真正学习它们背后的系统设计。

## 10.6 参考链接

| 项目 / 文档 | 链接 | 关注点 |
| --- | --- | --- |
| vLLM 文档 | https://docs.vllm.ai/ | OpenAI 兼容 API、分布式推理、指标、`vllm bench serve` |
| llm-d | https://github.com/llm-d/llm-d | EPP、Filter–Score–Pick、KV Cache 感知路由 |
| llm-d Architecture | https://github.com/llm-d/llm-d/blob/main/docs/architecture/README.md | 架构分层 |
| KServe 文档 | https://kserve.github.io/website/ | 模型生命周期、InferenceService / LLMInferenceService |
| KEDA | https://keda.sh/ | Prometheus Scaler、ScaledObject |
| Red Hat 参考文章 | https://developers.redhat.com/articles/2026/04/21/kserve-llm-d-optimized-gen-ai-inference | KServe + llm-d 组合架构 |

> 链接内容可能随时间更新；实现时以对应版本的官方文档为准。
