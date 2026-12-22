# 19 · V3 技术方案：生产化与 Kubernetes 原生编排

> **定位**：V1 是可运行平台，V2 是分布式请求调度。V3 把它变成**能上生产的产品**：
> 模型实例由 Kubernetes 原生管理、状态可迁移可备份、多网关行为一致、可观测可告警、可打包发布，
> 并用真实压测证明稳定性与容量边界。
>
> 本方案经 K8s 可行性、运维安全、交付测试三视角评审修正；实现状态在 19.10 持续更新。

## 19.0 前提、边界与环境事实

1. **本机环境事实**（已核实）：Docker Desktop Kubernetes 处于 `disabled`（kind 模式，1.36.1），
   `kubectl` 无 current-context，kind/minikube/k3d/helm/promtool 均未安装；GPU 直通在 Docker/WSL
   可用，但**不能透传进 Docker Desktop 内置 Kubernetes**。
   因此 V3 的验收分为两类：
   - **本机可执行**：单元测试、Testcontainers(Redis) 集成测试、本地编排模式 E2E、双网关压测、
     队列/降级/租约不变量、长时稳定性（Mock/真实 vLLM 外部注册）；
   - **环境门控（标注未在本机实测）**：kind 集群内 Fabric8 编排、Leader Election、NetworkPolicy 生效、
     Helm 安装；提供 `scripts/k8s-up.ps1` 与清单，验收需在具备 kind/集群的机器上执行。
2. **不引入新的推理引擎**：vLLM 仍负责计算；V3 只改编排、状态、可观测与交付。
3. **向后兼容**：保留 `orchestrator.mode=local` 作为无集群开发模式；新增 `kubernetes`。
4. **渐进交付**：每项可独立开关/发布；先正确性与可回滚，再谈性能。

## 19.1 现状差距（V2 → V3）

| 维度 | V2 现状 | V3 目标 |
| --- | --- | --- |
| 模型编排 | 本地子进程；外部 Worker 注册；Reconciler 内嵌端口分配/槽位逻辑 | `WorkerOrchestrator` 抽象（**部署级**接口）；`KubernetesOrchestrator`（Fabric8，server-side apply）；Reconciler 拆出运行时适配 |
| Leader Election | 无；Reconciler 仅 JVM 内 `AtomicBoolean`；RBAC 无 `leases` | Lease 选主 + epoch fencing；仅 Leader 对账/扩缩/发布；RBAC 补 `coordination.k8s.io/leases`、`deployments/scale` |
| 状态持久化 | `schema.sql` + `spring.sql.init.mode=always`；无版本 | Flyway（关闭 sql.init，`baseline-on-migrate`）；备份脚本与恢复演练；生产用 PVC/托管 DB |
| 多网关一致性 | EWMA 只写不读；降级/剔除本地 | 共享 EWMA 读取（带新鲜度）；Leader 写共享降级；共享剔除 + 探测锁；NACK；重试预算；队列字节预算 |
| 摘流 | Redis 异常时 `Optional.empty()` 被当作 0 在途（fail-open） | 未知视为在途，fail-closed 等待 `drainMaxWait`；未启用租约时拒绝摘流 |
| 可观测 | 部分指标；无告警规则/仪表盘文件 | traceId/MDC + OTel；指标补全；Grafana dashboards as code；Prometheus 告警 + promtool 测试；SLO 口径统一 |
| 安全 | 明文密钥、fail-open 管理鉴权、无 TLS、无审计、明文 API Key | 启动校验（prod 拒绝默认密钥）、fail-closed、Secret/ExternalSecret、TLS/Ingress、NetworkPolicy、DB 哈希 Key、审计、常量时间比较 |
| 交付 | 单阶段 root 镜像；脚本 + Compose + 清单 | 多阶段非 root 镜像（digest 固定）、Helm、PDB/HPA/KEDA 模板、securityContext、GitHub Actions、1.0.0 |
| 测试 | 37 单测（Mockito）；68 E2E（含 3 个恒真断言） | 增加 Testcontainers Redis 集成测试；修正恒真断言与超时处理；kind 集成测试（环境门控）；soak 模式；容量报告 |

## 19.2 总体架构（V3）

```mermaid
flowchart TB
    subgraph K8s["Kubernetes Cluster（生产）"]
        ING["Ingress / Gateway API<br/>TLS · HSTS"]
        GW["infermesh-gateway (2+ replicas, graceful)<br/>Scheduler · Queue · Degradation"]
        CP["infermesh-control-plane (Leader)<br/>Registry · Reconciler · Autoscaler"]
        KAPI["Kubernetes API"]
        WD["vLLM / mock-worker Deployments"]
        KEDA["KEDA / HPA（按部署二选一）"]
    end
    subgraph STATE["State"]
        PG[("PostgreSQL (PVC/托管)<br/>Flyway")]
        RD[("Redis (主从/Sentinel)<br/>registry · leases · queue · shared state")]
    end
    subgraph OBS["Observability"]
        PROM["Prometheus + 告警规则"]
        GRAF["Grafana（dashboards as code）"]
        OTEL["OTel Collector"]
    end
    CL["Clients / OpenAI SDK"] --> ING --> GW
    GW <--> RD
    GW -->|"per-Pod URL"| WD
    CP --> KAPI --> WD
    CP <--> RD
    CP --> PG
    KEDA --> WD
    GW --> PROM
    CP --> PROM
    WD --> PROM
    GW -.traces.-> OTEL
```

**关键约束**：网关按**每个 Pod 的 `podIP:containerPort`** 路由，绝不注册 Service DNS（否则 L4 轮询与
per-worker 租约/指标归属冲突）；Service 仅用于发现与可观测。

## 19.3 逐项设计

### 19.3.1 Kubernetes 原生模型编排

#### 接口：部署级，而非实例级

Kubernetes 无法指定"删除哪个副本"，且 Deployment 会重建被单独删除的 Pod。因此接口以 Deployment 为粒度：

```java
public interface WorkerOrchestrator {
    boolean enabled();
    String runtimeKind();                                   // "process" | "kubernetes"

    /** 幂等收敛：期望副本数、Pod 模板、Service。不得覆盖外部 autoscaler 拥有的 replicas。 */
    void ensure(String deploymentId, int desiredReplicas, WorkerRuntimeSpec spec);

    /** 优雅摘除：标记 DRAINING → 缩副本 N-1 并优先终止该 Pod → 等待租约清零。 */
    void drainAndRemove(String deploymentId, String workerId, WorkerRuntimeSpec spec);

    /** 删除整个部署的运行时资源（模型删除时调用，不再逐 Pod 停止）。 */
    void removeDeployment(String deploymentId);

    boolean isAlive(String workerId);                        // 进程存活 / Pod Running 且 Ready
    Optional<Long> pid(String workerId);                     // 仅 local；K8s 返回 empty
    Optional<WorkerRuntimeStatus> status(String workerId);   // Pod phase/ready/node/ip
}
```

`LocalProcessOrchestrator` 适配该接口（保留端口分配与 `isPortFree` 逻辑，移出 Reconciler）；
`KubernetesOrchestrator` 实现 Deployment/Service/Pod 生命周期。

#### KubernetesOrchestrator 实现要点

1. **资源渲染**：Deployment + Headless Service（仅发现/观测）；Pod 模板必须**字节稳定**
   （不含时间戳/随机注解），避免每 1.5s 对账产生新 ReplicaSet。
2. **收敛方式**：Fabric8 server-side apply（或仅 patch InferMesh 拥有的字段：镜像、args、env、探针、
   资源、标签）；**外部 autoscaler 拥有时绝不 patch `replicas`**。
3. **身份**：`workerId = Pod UID`；mock-worker/vLLM 通过 downward API 注入 `POD_UID`/`POD_NAME`
   （`--infermesh.worker.id=$(POD_UID)`），保证 Worker 自身、注册表、指标一致。
4. **发现与注册**：Informer 监听 `app=infermesh-worker, infermesh.io/deployment=<id>`；
   仅 `Pod Ready` 且 `/health` 通过才注册 `READY`；endpoint 取 `podIP:containerPort`。
5. **槽位语义**：K8s 模式不使用"按索引分配槽位"；仅给**缺少槽位的 Ready Pod** 分配稳定槽位号
   （仅用于展示/对账），多余 Pod 视为**滚动发布中**，不标记 DRAINING。
6. **缩容/摘流**：控制面标记 DRAINING → 网关 Filter 立即过滤 → patch `replicas=N-1` →
   给目标 Pod 打 `controller.kubernetes.io/pod-deletion-cost` 低值（或等 ReplicaSet 观察到缩容后删除）→
   等待 Redis 租约清零（fail-closed）→ 完成。`preStop` 仅做有界 sleep/调用控制面 drain 接口，
   **不在 Worker 内轮询 Redis**（Worker 无 Redis 凭据）。
7. **Leader Election**：`coordination.k8s.io/v1` Lease（Fabric8 `LeaderElector` 或直接 Lease API）；
   Lease 值包含 `identity:epoch`；仅 Leader 运行 Reconciler/Autoscaler/注册表发布。
8. **非 Leader 的写请求**：**允许**任意副本写 DB（管理 API 无需重定向）；但
   `reconciler.triggerAsync()` 在非 Leader 上为空操作，由 Leader 的 1.5s 周期对账收敛。
9. **错误处理**：409 → 重读后重试；403 → 明确告警（RBAC 缺失）；GPU 不足 Pending → 记录原因并停止盲目扩容。

#### Reconciler 重构（共享逻辑 + 运行时适配）

| 逻辑 | 归属 |
| --- | --- |
| 期望副本数、状态机、健康判定、DRAINING 顺序、对账记录 | 共享 `Reconciler` |
| 端口分配、进程启停、`isPortFree`、`isAlive`/`pid` | `LocalProcessOrchestrator` |
| Deployment/Pod/Service、Pod 事件、Pod IP endpoint、槽位补全 | `KubernetesOrchestrator` |

共享逻辑不再持有端口与槽位索引；`WorkerRuntimeSpec` 由运行时适配器构造。

#### 摘流 fail-closed

`InflightInspector` 返回三态：`KNOWN_ZERO` / `KNOWN_NONZERO` / `UNKNOWN`（Redis 异常）。
`Reconciler` 仅在 `KNOWN_ZERO` 或达到 `drainMaxWait` 时终止；`UNKNOWN` 必须等待到上限并计数
`drain_blocked_unknown_total`。未启用租约（`reservation.enabled=false`）时拒绝摘流并告警。

### 19.3.2 状态迁移、备份与恢复

- **Flyway**：新增依赖；`db/migration/V1__baseline.sql` 与现有 schema 等价；**关闭
  `spring.sql.init.mode`**；`spring.flyway.baseline-on-migrate=true`、`baseline-version=1`（兼容已有库）。
  迁移失败会**中止 Spring 上下文（CrashLoopBackOff）**，不是"readiness 失败但旧 Pod 保留"。
  H2 仅 test scope。
- **字段**：复用现有 `node_name/pod_name/pod_ip` 与 `deployment.k8s_namespace/k8s_deployment_name`
  （后者接入实体）；仅新增 `pod_uid`、`runtime_kind`、`ready_at`、`gpu_ids`。
- **备份/恢复**：`scripts/db-backup.ps1`（pg_dump + 时间戳 + 保留策略）与
  `scripts/db-restore.ps1`（恢复后启动控制面，由 Reconciler 重建运行时）；提供恢复演练步骤与预期结果。
- **生产存储**：PostgreSQL 用 PVC/StatefulSet 或托管；Redis 开启 `appendonly` 或主从；Compose/K8s 演示
  清单明确标注 **dev-only**（emptyDir / appendonly no）。
- **Redis 故障语义**：主从异步复制故障切换会丢失租约/队列项，可能短时超卖或丢失排队请求；文档明确。

### 19.3.3 多网关一致性与队列健壮性

| 问题（V2 遗留） | V3 设计 |
| --- | --- |
| 共享 EWMA 只写不读 | 新增读取路径：Redis Hash `metrics:ewma:{workerId}`（`ttftMs/tpotMs/updatedAt`，**TTL 10min**），新鲜度校验；本地观测为短窗口补充；Redis 不可用回退本地 |
| 降级各自计算 | Leader 写 `infermesh:degradation`（level/epoch/reason/enter/exit streak，TTL 30s）；其他网关只读；Leader 失效时本地冻结并标记 `coordination-degraded`；手动覆盖带 TTL + epoch |
| 剔除不共享 | `infermesh:ejection:{workerId}`（count/until/reason/nextProbeAt，**TTL ≥ maxEjection+window**），Lua 原子退避；探测锁 `SET NX PX`；Pod 终止时删除 |
| Owner 一次判死 | 两阶段 SUSPECT（跳过不删）→ DEAD（宽限 30–45s 后清理）；Owner 发现 meta 缺失立即失败 |
| 无 NACK | Owner 准入后本地复核；不通过调用 NACK Lua：释放租约、meta 回 QUEUED、保留原优先级/入队时间、attempt+1 |
| 无重试预算 | 本地令牌桶（入口 5%）+ Redis 按模型预算取小；Redis 不可用回退本地 |
| 队列无字节预算 | `AdmissionContext.queuedBytes`；入队 Lua 检查 per-gateway/per-tenant 上限；L1/L2 纳入高水位 |
| 截止时间未贯穿 | `t0` 服务器时间；`deadlineAt=t0+min(maxWait, clientTimeout)`；排队消耗从首 Token/总超时预算扣除 |
| 无 Pub/Sub | 增加 `PUBLISH infermesh:admit:{ownerId}` 低延迟提示（幂等），保留批量 MGET 兜底 |
| Leader 无 fencing | Lease 值带 `identity:epoch`；每次写结果/降级校验 epoch；批次之间重查 leadership |
| 键前缀不一致 | 新增统一 `infermesh.coordination.key-prefix`（网关与控制面共用），`InflightInspector` 与
`ReservationService` 都读取该属性；旧 `key-prefix` 仅作兼容默认 |

### 19.3.4 可观测性与 SLO

- **traceId**：内部 `requestId` 作为日志 MDC 与 OTel attribute，响应头回传，上游透传。
- **指标补全**：队列（深度/字节/等待分位/拒绝原因/过期/Owner 失效/Leader 任期）、租约（获取/冲突/
  续租失败/异常过期）、降级（级别/迁移/拒绝）、剔除（次数/原因/状态）、调度（耗时/候选数/EWMA 新鲜度）、
  端到端（按模型/租户/优先级的 TTFT/TPOT/耗时/成功率）。
- **可用性 SLO 口径**：在**认证/限流过滤器与代理出口**统一记录 `infermesh_request_outcome_total`
  （`status_class`、`rejection_reason`、`stage`），使 401/429 与 503 过载拒绝可被正确归类；
  SLO 分子 = 非 5xx 且非平台过载拒绝；分母 = 全部已认证请求。
- **仪表盘**：`deploy/grafana/dashboards/*.json` + provisioning provider；4 块（概览、Worker/调度、
  队列/优先级、降级/故障）。
- **告警**：`deploy/prometheus/rules/*.yml` + `promtool test rules`；覆盖无可用 Worker、全熔断、
  队列积压、P0 拒绝率、TTFT P95 超 SLO、扩容后 Pending、租约续租失败、Redis/Prometheus 不可用、L2/L3 持续。
- **口径一致**：仪表盘与压测报告都使用**同一来源**（服务端指标）计算 P95；`loadtest.py` 报告同时记录
  客户端观测值并注明差异。

### 19.3.5 安全与多租户

| 项 | V3 设计 |
| --- | --- |
| 启动校验 | 新增 `StartupSecurityValidator`：`prod` profile 下 admin-key/API key/DB 密码为空或等于已知默认值 → **启动失败**；非 prod 仅 WARN |
| 管理鉴权 | **fail-closed**：启用鉴权且 admin-key 为空 → 拒绝启动；`auth.enabled=false` 必须显式设置 |
| 常量时间比较 | admin key 与 API key 比较使用 `MessageDigest.isEqual` |
| 密钥交付 | 仓库只提交 `Secret.example`；提供 ExternalSecret/SealedSecret 模板；网关与控制面使用**不同** admin key；CI 加 gitleaks |
| API Key 存储 | 控制面持有 DB（`api_key` 表：`key_prefix`、`hmac_sha256(pepper)`、tenant、rpm、max_inflight、priorities、enabled、expires_at）；**控制面把哈希集合同步到 Redis**，网关只读 Redis（网关不接 DB）；`/admin/api-keys` 创建时一次性返回明文 |
| 入口 | Ingress + TLS + HSTS；`/internal/**` 与 `/admin/**` 使用独立端口/路径并在 Ingress 层禁止外网；管理端口独立 |
| NetworkPolicy | 作为纵深防御；**生效需 Calico/Cilium**（kind 默认 kindnet 不生效），验收标注环境门控 |
| RBAC | 控制面 ServiceAccount 最小权限 + `coordination.k8s.io/leases` + `deployments/scale`；网关无 K8s 权限 |
| 审计 | 引入按调用方身份（per-operator admin key 或 OIDC）后才可产生有意义的 `who`；先实现结构化审计日志 + `GET /admin/audit`（含 actor/action/target/result/requestId） |
| Actuator | 生产 `show-details=when-authorized`，management 绑定独立端口/NetworkPolicy |
| 镜像 | 多阶段构建、非 root、digest 固定、securityContext（runAsNonRoot、只读根、drop ALL、seccomp） |

### 19.3.6 交付形态

- **镜像**：多阶段（构建层 + JRE 运行层），非 root UID，基础镜像 digest 固定，`HEALTHCHECK`；
  `infermesh/gateway`、`infermesh/control-plane`、`infermesh/mock-worker`。
- **镜像加载**：kind 用 `kind load docker-image`；其他集群用本地 registry；文档化步骤。
- **Helm Chart**（`deploy/helm/infermesh`）：values 覆盖镜像（digest）、副本、资源、探针、PDB、HPA/KEDA、
  Ingress、NetworkPolicy、ServiceMonitor/PodMonitor、externalSecret、Grafana/告警开关；
  `gpu.enabled` 默认 `false`（无 GPU 的开发集群不会全部 Pending）。
- **自动扩缩容归属**：每个部署标注 `infermesh.io/autoscaler=self|keda`；`keda` 时关闭自研 Autoscaler，
  Reconciler 只读 replicas；默认 `self`。
- **优雅停机**：网关 `server.shutdown=graceful` + `preStop` sleep（> `queue.max-wait-ms`）+
  `terminationGracePeriodSeconds` ≥ 流式总超时；SIGTERM 时取消并释放本网关拥有的队列项。
- **发布**：`1.0.0`；版本清单（4 个 pom、4 个 Dockerfile、`start-local.ps1`、3 个清单、README）；
  Flyway **前向迁移**，回滚策略为"补偿迁移或恢复迁移前 pg_dump"（社区版无 undo）；
  GitHub Actions：单测、镜像构建、Helm lint/template、kubeconform、文档链接检查、gitleaks。

### 19.3.7 测试与容量验证

| 测试 | 内容 | 可执行性 |
| --- | --- | --- |
| 单元测试 | 调度、租约、队列状态机、降级、EWMA、orchestrator 抽象 | 本机 |
| Testcontainers(Redis) IT | 分层租约 Lua、队列 claim/admit/cancel/expiry、并发不变量 | 本机（新增 testcontainers + failsafe） |
| 本地 E2E | 现有 68 项（修正 3 个恒真断言与超时处理） | 本机 |
| 双网关压测 | 无重复准入/租约泄漏、Leader 切换、Owner 崩溃、降级一致 | 本机（新增 `scripts/two-gateways.ps1` + 一致性检查） |
| soak | ≥1h 固定到达率，采样 RSS/租约数/队列深度/错误率 | 本机（`loadtest.py --duration/--rps` + 采样） |
| K8s 集成 | Fabric8 ensure/status/remove、Pod 删除注册、Leader 选举 | **环境门控**（kind + `scripts/k8s-up.ps1`；Fabric8 `KubernetesMockServer` 单测可本机） |
| 故障注入 | Pod 删除/NotReady、Redis 延迟/断连、Leader 切换 | 本机（Toxiproxy 加入 compose）+ 集群门控 |
| 真实 vLLM | 外部注册回归 + 单卡安全并发基线 | 本机 |

**容量报告**：单卡两副本共享 8GB、已记录 CUDA 崩溃上限，数字为**下界**而非生产 sizing；
报告附 GPU/CPU/内存、vLLM 版本与参数、调度配置快照、原始 JSON。

## 19.4 技术选型与理由

| 领域 | 选型 | 为什么 | 备选与不选原因 |
| --- | --- | --- | --- |
| K8s 客户端 | Fabric8 | Informer、server-side apply、LeaderElector、Spring 集成 | client-java 样板多；kubectl 脚本不可控 |
| 编排抽象 | **部署级** `WorkerOrchestrator` + 两实现 | K8s 无法逐 Pod 定向删除；本地与集群共享 Reconciler 语义 | 实例级接口会被 ReplicaSet 重建打败 |
| 实例粒度 | Deployment + Headless Service（发现） | 复用自愈/滚动/PDB/HPA | 逐 Pod 管理需重写 ReplicaSet |
| 身份 | Pod UID | 避免重建复用导致租约/指标串扰；需 TTL 清理 | 槽位名会复用 |
| 收敛 | server-side apply / 字段级 patch | 避免每轮对账触发滚动风暴、覆盖 HPA | `createOrReplace` 不稳定 |
| 迁移 | Flyway | 版本化、可审计、Spring 原生 | 手写 schema 无版本；Liquibase XML 冗长 |
| 共享状态 | Redis 单主 + Lua | 已有基础、原子、低延迟 | 引入 etcd/ZK 增加组件 |
| 追踪 | OTel SDK + Collector | 厂商中立 | 直接绑定 Jaeger |
| 仪表盘/告警 | Grafana JSON + Prometheus rules（promtool 测试） | 可版本化、可测试 | 手工 UI 不可复现 |
| 打包 | Helm | 事实标准、可 lint/template | Kustomize 参数管理弱 |
| API Key 分发 | 控制面 DB → Redis 哈希集合 → 网关读取 | 网关不接 DB，仍可撤销/轮换 | 网关直连 DB 增加凭据与耦合 |
| CI | GitHub Actions | 与托管仓库一致 | Jenkins 需自维护 |

## 19.5 配置与接口草案

```yaml
infermesh:
  coordination:
    key-prefix: infermesh:          # 网关与控制面共用，替代各自独立前缀
  control-plane:
    orchestrator:
      mode: kubernetes              # local | kubernetes
      kubernetes:
        namespace: infermesh
        worker-image: infermesh/mock-worker@sha256:...
        vllm-image: vllm/vllm-openai@sha256:...
        leader-election:
          enabled: true
          lease-name: infermesh-control-plane
        apply: server-side
        drain:
          max-wait-ms: 15000
  gateway:
    server.shutdown: graceful
    tracing:
      enabled: true
      endpoint: http://otel-collector:4318
  api-keys:
    storage: database               # config | database（控制面推送到 Redis）
  autoscaler:
    owner: self                     # self | keda
```

新增/变更接口：

| 接口 | 说明 |
| --- | --- |
| `GET /admin/runtime` | 编排模式、Leader 身份/epoch、K8s 版本/命名空间、Runtime 汇总 |
| `GET /admin/workers/{id}` | Pod UID/Node/Ready 时间/心跳/租约/EWMA |
| `POST/DELETE /admin/api-keys` | Key 管理（仅存哈希；创建时一次性返回明文） |
| `GET /admin/audit` | 审计记录（actor/action/target/result/requestId） |
| `GET /internal/queue/status` | 深度/字节/最老等待/Leader epoch |
| `GET /internal/ejection` | 共享剔除状态 |
| `GET /internal/degradation` | 增加 epoch/shared 来源字段 |

## 19.6 分阶段实施与验收

| 阶段 | 内容 | 验收（标注可执行性） |
| --- | --- | --- |
| **V3.0 基础加固** | 编排抽象（部署级）+ 本地适配；Reconciler 拆分；Flyway + 关闭 sql.init；启动安全校验；管理鉴权 fail-closed；常量时间比较；drain fail-closed；网关 graceful shutdown；EWMA TTL；统一 coordination 前缀；loadtest soak/priority/环境块；E2E 修正恒真断言 | 本机：`mvn test` + Testcontainers IT + `verify_platform.py`；空库/已有库迁移；soak 1h 报告 |
| **V3.1 K8s 编排** | Fabric8 Orchestrator、Deployment/Service、Pod Informer、Ready 注册、DRAINING 摘流、Leader Election + epoch、RBAC 补齐、mock-worker 镜像与清单 | 代码完整 + Fabric8 `KubernetesMockServer` 单测（本机）；kind 集群验收（环境门控，`scripts/k8s-up.ps1`） |
| **V3.2 多网关一致性** | 共享 EWMA 读取、共享降级/剔除、Owner 两阶段、NACK、重试预算、字节预算、Pub/Sub | 本机双网关压测与不变量检查；Leader 切换；Owner 崩溃；Toxiproxy |
| **V3.3 可观测性** | traceId/OTel、指标补全、request outcome 计数器、Grafana 4 块、Prometheus 告警 + promtool | 本机：仪表盘文件可加载；`promtool test rules`；SLO 口径一致 |
| **V3.4 安全** | Secret/ExternalSecret、TLS/Ingress、NetworkPolicy、DB API Key 哈希 + Redis 分发、审计、Actuator 收敛 | 本机：越权/禁用 key 被拒、常量时间比较单测、审计记录；NetworkPolicy 生效环境门控 |
| **V3.5 打包发布** | 多阶段镜像、Helm、PDB/HPA/KEDA、securityContext、CI、`1.0.0`、版本清单、回滚策略 | 本机：`helm lint/template`、`kubeconform`、镜像构建；CI 绿 |
| **V3.6 容量与稳定性** | 多档位并发、优先级、队列饱和、soak ≥1h、故障恢复、真实 vLLM 基线 | 本机报告（单卡下界，附 CUDA 崩溃上限说明） |

**解耦**：V3.2–V3.6 不依赖 V3.1 的集群验收，可并行推进；V3.1 的集群部分标注环境门控。

## 19.7 风险与取舍

| 风险 | 应对 |
| --- | --- |
| 本机无 K8s/GPU 透传 | 集群部分环境门控；mock worker 镜像 + kind 脚本；真实 vLLM 走外部注册 |
| Deployment 无法定向删 Pod | 缩副本 + pod-deletion-cost + drain 等待；必要时 StatefulSet |
| Fabric8/K8s 版本兼容 | 记录 `kubectl version -o json`，固定 Fabric8；Lease API 直接实现作为后备 |
| 控制面脑裂 | Lease + epoch fencing；写操作校验 epoch；非 Leader 只读对账 |
| Flyway 与已有库 | `baseline-on-migrate=true` + `baseline-version=1`；迁移失败 CrashLoop 语义写入文档 |
| Redis 单点/故障切换丢数据 | 文档化租约/队列丢失窗口；本地降级 + 告警；生产主从/Sentinel |
| 告警噪音 | 迟滞 + 持续时间 + 分级；先 shadow |
| 长时压测成本 | 本机 1h 限时；可复现脚本与原始 JSON；不夸大结论 |
| 单卡容量误读 | 报告标注下界、共享 GPU、CUDA 崩溃上限，不作为生产 sizing |

## 19.8 与 V1/V2 代码的对接点

| 模块 | 现有位置 | V3 变更 |
| --- | --- | --- |
| 编排 | `LocalProcessOrchestrator`、`Reconciler` | 部署级接口；端口/槽位下沉到 local 实现；K8s 实现；Leader 门控 |
| 注册/实体 | `WorkerEntity`、`RegistryRepository`、`schema.sql`、`WorkerRegistryPublisher` | `pod_uid/runtime_kind/ready_at/gpu_ids`；接入已有 `k8s_namespace/k8s_deployment_name`；Flyway；Pod 终止清理 Redis |
| 网关共享状态 | `WorkerMetricsService`、`DegradationService`、`WaitQueueService`、`ReservationService`、`InflightInspector` | 共享 EWMA 读、Leader 写降级、共享剔除、NACK、字节预算、Pub/Sub、统一前缀、drain 三态 |
| 鉴权 | `ApiKeyRegistry`、`ApiKeyAuthWebFilter`、`AdminAuthFilter` | fail-closed、常量时间、DB 哈希 + Redis 分发、审计、per-operator key |
| 可观测 | 指标、`application.yml` | traceId/MDC、OTel、outcome 计数器、仪表盘、告警规则 |
| 部署 | `deploy/*`、`scripts/*` | 多阶段镜像、Helm、kind 脚本、双网关脚本、soak 模式、Toxiproxy |
| 文档 | README、docs/13–18 | 新增 19；更新 13/14/15/16/17/08/09/11、README、CHANGELOG |

## 19.9 交付物清单

- 代码：部署级 `WorkerOrchestrator`、`KubernetesOrchestrator`、Reconciler 拆分、Leader Election、
  共享 EWMA/降级/剔除、NACK、重试预算、字节预算、Flyway、启动安全校验、审计、OTel、DB API Key。
- 部署：多阶段 Dockerfile、Helm Chart（values + PDB/HPA/KEDA/Ingress/NetworkPolicy/ServiceMonitor/
  externalSecret）、Grafana dashboards、Prometheus rules、`Secret.example`、kind 脚本。
- 测试：Testcontainers Redis IT、Fabric8 MockServer 单测、修正后的 E2E、双网关/一致性检查、
  soak 脚本、Toxiproxy、容量报告。
- 文档矩阵：
  - `docs/19`（本章，含实现状态）
  - `docs/13`：实现状态、差异、已知限制
  - `docs/14`：新增/变更接口与错误码
  - `docs/15`：新增配置项
  - `docs/16`：生产部署、升级/回滚、备份恢复、K8s 门控说明
  - `docs/17`：新增 ADR（部署级编排、Flyway、Leader Election、API Key 分发）
  - `docs/08`：阶段四/五状态更新
  - `docs/09`：测试方法、计数口径、soak/容量方法
  - `docs/11`：交付物与简历数据更新
  - `README`：生产部署章节、V3 能力与门控说明
  - `CHANGELOG`：V3 段落
- 发布：`1.0.0` 标签、版本清单、升级/回滚说明、GitHub Release。

## 19.10 实现状态（随实施更新）

> 本节在实现过程中持续更新，记录已完成项、与设计的差异、实测数据与已知限制。
