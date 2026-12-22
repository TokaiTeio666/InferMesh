package io.infermesh.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.List;

@ConfigurationProperties(prefix = "infermesh")
public class GatewayProperties {

    private String instanceId = "gateway-1";
    private Auth auth = new Auth();
    private Redis redis = new Redis();
    private List<StaticWorker> workers = new ArrayList<>();
    private Limits limits = new Limits();
    private Queue queue = new Queue();
    private Degradation degradation = new Degradation();
    private Scheduler scheduler = new Scheduler();
    private Metrics metrics = new Metrics();
    private Reservation reservation = new Reservation();
    private Proxy proxy = new Proxy();
    private CircuitBreaker circuitBreaker = new CircuitBreaker();
    private RateLimit rateLimit = new RateLimit();

    public String getInstanceId() {
        return instanceId;
    }

    public void setInstanceId(String instanceId) {
        this.instanceId = instanceId;
    }

    public Auth getAuth() {
        return auth;
    }

    public void setAuth(Auth auth) {
        this.auth = auth;
    }

    public Redis getRedis() {
        return redis;
    }

    public void setRedis(Redis redis) {
        this.redis = redis;
    }

    public List<StaticWorker> getWorkers() {
        return workers;
    }

    public void setWorkers(List<StaticWorker> workers) {
        this.workers = workers;
    }

    public Limits getLimits() {
        return limits;
    }

    public void setLimits(Limits limits) {
        this.limits = limits;
    }

    public Queue getQueue() {
        return queue;
    }

    public void setQueue(Queue queue) {
        this.queue = queue;
    }

    public Degradation getDegradation() {
        return degradation;
    }

    public void setDegradation(Degradation degradation) {
        this.degradation = degradation;
    }

    public Scheduler getScheduler() {
        return scheduler;
    }

    public void setScheduler(Scheduler scheduler) {
        this.scheduler = scheduler;
    }

    public Metrics getMetrics() {
        return metrics;
    }

    public void setMetrics(Metrics metrics) {
        this.metrics = metrics;
    }

    public Reservation getReservation() {
        return reservation;
    }

    public void setReservation(Reservation reservation) {
        this.reservation = reservation;
    }

    public Proxy getProxy() {
        return proxy;
    }

    public void setProxy(Proxy proxy) {
        this.proxy = proxy;
    }

    public CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    public void setCircuitBreaker(CircuitBreaker circuitBreaker) {
        this.circuitBreaker = circuitBreaker;
    }

    public RateLimit getRateLimit() {
        return rateLimit;
    }

    public void setRateLimit(RateLimit rateLimit) {
        this.rateLimit = rateLimit;
    }

    public static class Auth {
        private boolean enabled = true;
        private String adminKey = "infermesh-admin-key";
        private List<ApiKey> apiKeys = new ArrayList<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getAdminKey() {
            return adminKey;
        }

        public void setAdminKey(String adminKey) {
            this.adminKey = adminKey;
        }

        public List<ApiKey> getApiKeys() {
            return apiKeys;
        }

        public void setApiKeys(List<ApiKey> apiKeys) {
            this.apiKeys = apiKeys;
        }
    }

    public static class ApiKey {
        private String key;
        private String tenant;
        private int rpm = 600;
        private int maxInflight = 0;
        private int defaultPriority = 1;
        private List<Integer> allowedPriorities = new ArrayList<>(List.of(0, 1, 2, 3));

        public String getKey() {
            return key;
        }

        public void setKey(String key) {
            this.key = key;
        }

        public String getTenant() {
            return tenant;
        }

        public void setTenant(String tenant) {
            this.tenant = tenant;
        }

        public int getRpm() {
            return rpm;
        }

        public void setRpm(int rpm) {
            this.rpm = rpm;
        }

        public int getMaxInflight() {
            return maxInflight;
        }

        public void setMaxInflight(int maxInflight) {
            this.maxInflight = maxInflight;
        }

        public int getDefaultPriority() {
            return defaultPriority;
        }

        public void setDefaultPriority(int defaultPriority) {
            this.defaultPriority = defaultPriority;
        }

        public List<Integer> getAllowedPriorities() {
            return allowedPriorities;
        }

        public void setAllowedPriorities(List<Integer> allowedPriorities) {
            this.allowedPriorities = allowedPriorities;
        }
    }

    public static class Limits {
        private boolean enabled = true;
        private TenantLimit tenant = new TenantLimit();
        private ModelLimit model = new ModelLimit();
        private WorkerLimit worker = new WorkerLimit();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public TenantLimit getTenant() {
            return tenant;
        }

        public void setTenant(TenantLimit tenant) {
            this.tenant = tenant;
        }

        public ModelLimit getModel() {
            return model;
        }

        public void setModel(ModelLimit model) {
            this.model = model;
        }

        public WorkerLimit getWorker() {
            return worker;
        }

        public void setWorker(WorkerLimit worker) {
            this.worker = worker;
        }
    }

    public static class TenantLimit {
        private int defaultMaxInflight = 16;

        public int getDefaultMaxInflight() {
            return defaultMaxInflight;
        }

        public void setDefaultMaxInflight(int defaultMaxInflight) {
            this.defaultMaxInflight = defaultMaxInflight;
        }
    }

    public static class ModelLimit {
        private int defaultMaxInflight = 32;

        public int getDefaultMaxInflight() {
            return defaultMaxInflight;
        }

        public void setDefaultMaxInflight(int defaultMaxInflight) {
            this.defaultMaxInflight = defaultMaxInflight;
        }
    }

    public static class WorkerLimit {
        private double headroomRatio = 0.10;

        public double getHeadroomRatio() {
            return headroomRatio;
        }

        public void setHeadroomRatio(double headroomRatio) {
            this.headroomRatio = headroomRatio;
        }
    }

    public static class Queue {
        private boolean enabled = true;
        private int modelMaxDepth = 1000;
        private int tenantMaxDepth = 200;
        private long maxWaitMs = 30000;
        private long dispatchIntervalMs = 25;
        private int dispatchBatchSize = 16;
        private int lookahead = 8;
        private long pollIntervalMs = 50;
        private long leaderTtlMs = 1000;
        private long agingStepMs = 6000;
        private int maxAgingSteps = 2;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getModelMaxDepth() {
            return modelMaxDepth;
        }

        public void setModelMaxDepth(int modelMaxDepth) {
            this.modelMaxDepth = modelMaxDepth;
        }

        public int getTenantMaxDepth() {
            return tenantMaxDepth;
        }

        public void setTenantMaxDepth(int tenantMaxDepth) {
            this.tenantMaxDepth = tenantMaxDepth;
        }

        public long getMaxWaitMs() {
            return maxWaitMs;
        }

        public void setMaxWaitMs(long maxWaitMs) {
            this.maxWaitMs = maxWaitMs;
        }

        public long getDispatchIntervalMs() {
            return dispatchIntervalMs;
        }

        public void setDispatchIntervalMs(long dispatchIntervalMs) {
            this.dispatchIntervalMs = dispatchIntervalMs;
        }

        public int getDispatchBatchSize() {
            return dispatchBatchSize;
        }

        public void setDispatchBatchSize(int dispatchBatchSize) {
            this.dispatchBatchSize = dispatchBatchSize;
        }

        public int getLookahead() {
            return lookahead;
        }

        public void setLookahead(int lookahead) {
            this.lookahead = lookahead;
        }

        public long getPollIntervalMs() {
            return pollIntervalMs;
        }

        public void setPollIntervalMs(long pollIntervalMs) {
            this.pollIntervalMs = pollIntervalMs;
        }

        public long getLeaderTtlMs() {
            return leaderTtlMs;
        }

        public void setLeaderTtlMs(long leaderTtlMs) {
            this.leaderTtlMs = leaderTtlMs;
        }

        public long getAgingStepMs() {
            return agingStepMs;
        }

        public void setAgingStepMs(long agingStepMs) {
            this.agingStepMs = agingStepMs;
        }

        public int getMaxAgingSteps() {
            return maxAgingSteps;
        }

        public void setMaxAgingSteps(int maxAgingSteps) {
            this.maxAgingSteps = maxAgingSteps;
        }
    }

    public static class Redis {
        private boolean enabled = true;
        private String keyPrefix = "infermesh:";
        private String registryKey = "infermesh:registry:workers";
        private long registryRefreshMs = 2000;
        private long inflightRefreshMs = 500;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getKeyPrefix() {
            return keyPrefix;
        }

        public void setKeyPrefix(String keyPrefix) {
            this.keyPrefix = keyPrefix;
        }

        public String getRegistryKey() {
            return registryKey;
        }

        public void setRegistryKey(String registryKey) {
            this.registryKey = registryKey;
        }

        public long getRegistryRefreshMs() {
            return registryRefreshMs;
        }

        public void setRegistryRefreshMs(long registryRefreshMs) {
            this.registryRefreshMs = registryRefreshMs;
        }

        public long getInflightRefreshMs() {
            return inflightRefreshMs;
        }

        public void setInflightRefreshMs(long inflightRefreshMs) {
            this.inflightRefreshMs = inflightRefreshMs;
        }
    }

    public static class StaticWorker {
        private String id;
        private String url;
        private String model;
        private String modelVersion = "v1";
        private int maxConcurrency = 8;
        private int queueCapacity = 16;

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public String getUrl() {
            return url;
        }

        public void setUrl(String url) {
            this.url = url;
        }

        public String getModel() {
            return model;
        }

        public void setModel(String model) {
            this.model = model;
        }

        public String getModelVersion() {
            return modelVersion;
        }

        public void setModelVersion(String modelVersion) {
            this.modelVersion = modelVersion;
        }

        public int getMaxConcurrency() {
            return maxConcurrency;
        }

        public void setMaxConcurrency(int maxConcurrency) {
            this.maxConcurrency = maxConcurrency;
        }

        public int getQueueCapacity() {
            return queueCapacity;
        }

        public void setQueueCapacity(int queueCapacity) {
            this.queueCapacity = queueCapacity;
        }
    }

    public static class Degradation {
        private boolean enabled = true;
        private long evaluationIntervalMs = 5000;
        private int enterWindows = 2;
        private int exitWindows = 4;
        private int queueDepthThreshold = 500;
        private long ttftSloMs = 1500;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public long getEvaluationIntervalMs() {
            return evaluationIntervalMs;
        }

        public void setEvaluationIntervalMs(long evaluationIntervalMs) {
            this.evaluationIntervalMs = evaluationIntervalMs;
        }

        public int getEnterWindows() {
            return enterWindows;
        }

        public void setEnterWindows(int enterWindows) {
            this.enterWindows = enterWindows;
        }

        public int getExitWindows() {
            return exitWindows;
        }

        public void setExitWindows(int exitWindows) {
            this.exitWindows = exitWindows;
        }

        public int getQueueDepthThreshold() {
            return queueDepthThreshold;
        }

        public void setQueueDepthThreshold(int queueDepthThreshold) {
            this.queueDepthThreshold = queueDepthThreshold;
        }

        public long getTtftSloMs() {
            return ttftSloMs;
        }

        public void setTtftSloMs(long ttftSloMs) {
            this.ttftSloMs = ttftSloMs;
        }
    }

    public static class Scheduler {
        private String strategy = "llm-aware";
        // Tuned after Mock slow-worker + real vLLM load tests (see docs/09-testing.md):
        // TTFT dominates so a slow replica is avoided while fast capacity is available.
        private double waitingWeight = 0.20;
        private double runningWeight = 0.15;
        private double kvCacheWeight = 0.20;
        private double ttftWeight = 0.45;
        private double maxKvCacheUsage = 0.95;
        private double ttftTargetSeconds = 2.0;
        /** <= 0 means try every eligible candidate (no top-N truncation). */
        private int maxPickAttempts = 0;
        private double tieBreakEpsilon = 0.01;

        public String getStrategy() {
            return strategy;
        }

        public void setStrategy(String strategy) {
            this.strategy = strategy;
        }

        public double getWaitingWeight() {
            return waitingWeight;
        }

        public void setWaitingWeight(double waitingWeight) {
            this.waitingWeight = waitingWeight;
        }

        public double getRunningWeight() {
            return runningWeight;
        }

        public void setRunningWeight(double runningWeight) {
            this.runningWeight = runningWeight;
        }

        public double getKvCacheWeight() {
            return kvCacheWeight;
        }

        public void setKvCacheWeight(double kvCacheWeight) {
            this.kvCacheWeight = kvCacheWeight;
        }

        public double getTtftWeight() {
            return ttftWeight;
        }

        public void setTtftWeight(double ttftWeight) {
            this.ttftWeight = ttftWeight;
        }

        public double getMaxKvCacheUsage() {
            return maxKvCacheUsage;
        }

        public void setMaxKvCacheUsage(double maxKvCacheUsage) {
            this.maxKvCacheUsage = maxKvCacheUsage;
        }

        public double getTtftTargetSeconds() {
            return ttftTargetSeconds;
        }

        public void setTtftTargetSeconds(double ttftTargetSeconds) {
            this.ttftTargetSeconds = ttftTargetSeconds;
        }

        public int getMaxPickAttempts() {
            return maxPickAttempts;
        }

        public void setMaxPickAttempts(int maxPickAttempts) {
            this.maxPickAttempts = maxPickAttempts;
        }

        public double getTieBreakEpsilon() {
            return tieBreakEpsilon;
        }

        public void setTieBreakEpsilon(double tieBreakEpsilon) {
            this.tieBreakEpsilon = tieBreakEpsilon;
        }
    }

    public static class Metrics {
        private long scrapeIntervalMs = 2000;
        private long staleAfterMs = 10000;
        private long scrapeTimeoutMs = 1500;
        private double ewmaAlpha = 0.2;
        private double stalePenalty = 0.5;

        public long getScrapeIntervalMs() {
            return scrapeIntervalMs;
        }

        public void setScrapeIntervalMs(long scrapeIntervalMs) {
            this.scrapeIntervalMs = scrapeIntervalMs;
        }

        public long getStaleAfterMs() {
            return staleAfterMs;
        }

        public void setStaleAfterMs(long staleAfterMs) {
            this.staleAfterMs = staleAfterMs;
        }

        public long getScrapeTimeoutMs() {
            return scrapeTimeoutMs;
        }

        public void setScrapeTimeoutMs(long scrapeTimeoutMs) {
            this.scrapeTimeoutMs = scrapeTimeoutMs;
        }

        public double getEwmaAlpha() {
            return ewmaAlpha;
        }

        public void setEwmaAlpha(double ewmaAlpha) {
            this.ewmaAlpha = ewmaAlpha;
        }

        public double getStalePenalty() {
            return stalePenalty;
        }

        public void setStalePenalty(double stalePenalty) {
            this.stalePenalty = stalePenalty;
        }
    }

    public static class Reservation {
        private boolean enabled = true;
        private int defaultMaxConcurrency = 16;
        private long leaseTtlMs = 120000;
        private boolean localFallbackEnabled = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getDefaultMaxConcurrency() {
            return defaultMaxConcurrency;
        }

        public void setDefaultMaxConcurrency(int defaultMaxConcurrency) {
            this.defaultMaxConcurrency = defaultMaxConcurrency;
        }

        public long getLeaseTtlMs() {
            return leaseTtlMs;
        }

        public void setLeaseTtlMs(long leaseTtlMs) {
            this.leaseTtlMs = leaseTtlMs;
        }

        public boolean isLocalFallbackEnabled() {
            return localFallbackEnabled;
        }

        public void setLocalFallbackEnabled(boolean localFallbackEnabled) {
            this.localFallbackEnabled = localFallbackEnabled;
        }
    }

    public static class Proxy {
        private long connectTimeoutMs = 3000;
        private long responseTimeoutMs = 60000;
        private long firstTokenTimeoutMs = 30000;
        private long streamIdleTimeoutMs = 60000;
        private long totalTimeoutMs = 300000;
        private int maxRetries = 2;
        private long capacityWaitMs = 3000;
        private long capacityRetryIntervalMs = 50;

        public long getConnectTimeoutMs() {
            return connectTimeoutMs;
        }

        public void setConnectTimeoutMs(long connectTimeoutMs) {
            this.connectTimeoutMs = connectTimeoutMs;
        }

        public long getResponseTimeoutMs() {
            return responseTimeoutMs;
        }

        public void setResponseTimeoutMs(long responseTimeoutMs) {
            this.responseTimeoutMs = responseTimeoutMs;
        }

        public long getFirstTokenTimeoutMs() {
            return firstTokenTimeoutMs;
        }

        public void setFirstTokenTimeoutMs(long firstTokenTimeoutMs) {
            this.firstTokenTimeoutMs = firstTokenTimeoutMs;
        }

        public long getStreamIdleTimeoutMs() {
            return streamIdleTimeoutMs;
        }

        public void setStreamIdleTimeoutMs(long streamIdleTimeoutMs) {
            this.streamIdleTimeoutMs = streamIdleTimeoutMs;
        }

        public long getTotalTimeoutMs() {
            return totalTimeoutMs;
        }

        public void setTotalTimeoutMs(long totalTimeoutMs) {
            this.totalTimeoutMs = totalTimeoutMs;
        }

        public int getMaxRetries() {
            return maxRetries;
        }

        public void setMaxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
        }

        public long getCapacityWaitMs() {
            return capacityWaitMs;
        }

        public void setCapacityWaitMs(long capacityWaitMs) {
            this.capacityWaitMs = capacityWaitMs;
        }

        public long getCapacityRetryIntervalMs() {
            return capacityRetryIntervalMs;
        }

        public void setCapacityRetryIntervalMs(long capacityRetryIntervalMs) {
            this.capacityRetryIntervalMs = capacityRetryIntervalMs;
        }
    }

    public static class CircuitBreaker {
        private boolean enabled = true;
        private int windowSize = 10;
        private int minimumCalls = 5;
        private double failureRateThreshold = 0.5;
        private long slowCallThresholdMs = 8000;
        private double slowCallRateThreshold = 0.5;
        private long openDurationMs = 15000;
        private int halfOpenMaxCalls = 2;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getWindowSize() {
            return windowSize;
        }

        public void setWindowSize(int windowSize) {
            this.windowSize = windowSize;
        }

        public int getMinimumCalls() {
            return minimumCalls;
        }

        public void setMinimumCalls(int minimumCalls) {
            this.minimumCalls = minimumCalls;
        }

        public double getFailureRateThreshold() {
            return failureRateThreshold;
        }

        public void setFailureRateThreshold(double failureRateThreshold) {
            this.failureRateThreshold = failureRateThreshold;
        }

        public long getSlowCallThresholdMs() {
            return slowCallThresholdMs;
        }

        public void setSlowCallThresholdMs(long slowCallThresholdMs) {
            this.slowCallThresholdMs = slowCallThresholdMs;
        }

        public double getSlowCallRateThreshold() {
            return slowCallRateThreshold;
        }

        public void setSlowCallRateThreshold(double slowCallRateThreshold) {
            this.slowCallRateThreshold = slowCallRateThreshold;
        }

        public long getOpenDurationMs() {
            return openDurationMs;
        }

        public void setOpenDurationMs(long openDurationMs) {
            this.openDurationMs = openDurationMs;
        }

        public int getHalfOpenMaxCalls() {
            return halfOpenMaxCalls;
        }

        public void setHalfOpenMaxCalls(int halfOpenMaxCalls) {
            this.halfOpenMaxCalls = halfOpenMaxCalls;
        }
    }

    public static class RateLimit {
        private boolean enabled = true;
        private int defaultRpm = 600;
        private boolean localFallbackEnabled = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getDefaultRpm() {
            return defaultRpm;
        }

        public void setDefaultRpm(int defaultRpm) {
            this.defaultRpm = defaultRpm;
        }

        public boolean isLocalFallbackEnabled() {
            return localFallbackEnabled;
        }

        public void setLocalFallbackEnabled(boolean localFallbackEnabled) {
            this.localFallbackEnabled = localFallbackEnabled;
        }
    }
}
