package io.infermesh.control.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "infermesh.control-plane")
public class ControlPlaneProperties {

    private String instanceId = "control-plane-1";
    private String adminKey = "infermesh-admin-key";
    private String gatewayUrl = "http://127.0.0.1:18080";
    private Coordination coordination = new Coordination();
    private Orchestrator orchestrator = new Orchestrator();
    private Reconcile reconcile = new Reconcile();
    private Autoscaling autoscaling = new Autoscaling();
    private Registry registry = new Registry();

    public String getInstanceId() {
        return instanceId;
    }

    public void setInstanceId(String instanceId) {
        this.instanceId = instanceId;
    }

    public String getAdminKey() {
        return adminKey;
    }

    public void setAdminKey(String adminKey) {
        this.adminKey = adminKey;
    }

    public String getGatewayUrl() {
        return gatewayUrl;
    }

    public void setGatewayUrl(String gatewayUrl) {
        this.gatewayUrl = gatewayUrl;
    }

    public Coordination getCoordination() {
        return coordination;
    }

    public void setCoordination(Coordination coordination) {
        this.coordination = coordination;
    }

    /**
     * Coordination namespace shared by gateway and control plane. Both sides must
     * use the same prefix, otherwise draining observes zero leases and terminates
     * busy workers.
     */
    public static class Coordination {
        private String keyPrefix = "infermesh:";

        public String getKeyPrefix() {
            return keyPrefix;
        }

        public void setKeyPrefix(String keyPrefix) {
            this.keyPrefix = keyPrefix;
        }
    }

    public Orchestrator getOrchestrator() {
        return orchestrator;
    }

    public void setOrchestrator(Orchestrator orchestrator) {
        this.orchestrator = orchestrator;
    }

    public Reconcile getReconcile() {
        return reconcile;
    }

    public void setReconcile(Reconcile reconcile) {
        this.reconcile = reconcile;
    }

    public Autoscaling getAutoscaling() {
        return autoscaling;
    }

    public void setAutoscaling(Autoscaling autoscaling) {
        this.autoscaling = autoscaling;
    }

    public Registry getRegistry() {
        return registry;
    }

    public void setRegistry(Registry registry) {
        this.registry = registry;
    }

    public static class Orchestrator {
        /** local = spawn mock-worker JVMs; external = only manage externally registered workers. */
        private String mode = "local";
        private String workerHost = "127.0.0.1";
        private int workerPortMin = 19001;
        private int workerPortMax = 19100;
        private String workerJar = "./infermesh-mock-worker/target/infermesh-mock-worker-0.1.0-SNAPSHOT.jar";
        private String javaExecutable = "";
        private String logDir = "./logs/workers";
        private long startupTimeoutMs = 60000;
        private long stopTimeoutMs = 5000;
        private long defaultTtftMs = 120;
        private double defaultTokensPerSecond = 40;
        private int defaultMaxConcurrency = 8;
        private int defaultQueueCapacity = 16;
        private double defaultKvCacheBase = 0.05;

        public String getMode() {
            return mode;
        }

        public void setMode(String mode) {
            this.mode = mode;
        }

        public String getWorkerHost() {
            return workerHost;
        }

        public void setWorkerHost(String workerHost) {
            this.workerHost = workerHost;
        }

        public int getWorkerPortMin() {
            return workerPortMin;
        }

        public void setWorkerPortMin(int workerPortMin) {
            this.workerPortMin = workerPortMin;
        }

        public int getWorkerPortMax() {
            return workerPortMax;
        }

        public void setWorkerPortMax(int workerPortMax) {
            this.workerPortMax = workerPortMax;
        }

        public String getWorkerJar() {
            return workerJar;
        }

        public void setWorkerJar(String workerJar) {
            this.workerJar = workerJar;
        }

        public String getJavaExecutable() {
            return javaExecutable;
        }

        public void setJavaExecutable(String javaExecutable) {
            this.javaExecutable = javaExecutable;
        }

        public String getLogDir() {
            return logDir;
        }

        public void setLogDir(String logDir) {
            this.logDir = logDir;
        }

        public long getStartupTimeoutMs() {
            return startupTimeoutMs;
        }

        public void setStartupTimeoutMs(long startupTimeoutMs) {
            this.startupTimeoutMs = startupTimeoutMs;
        }

        public long getStopTimeoutMs() {
            return stopTimeoutMs;
        }

        public void setStopTimeoutMs(long stopTimeoutMs) {
            this.stopTimeoutMs = stopTimeoutMs;
        }

        public long getDefaultTtftMs() {
            return defaultTtftMs;
        }

        public void setDefaultTtftMs(long defaultTtftMs) {
            this.defaultTtftMs = defaultTtftMs;
        }

        public double getDefaultTokensPerSecond() {
            return defaultTokensPerSecond;
        }

        public void setDefaultTokensPerSecond(double defaultTokensPerSecond) {
            this.defaultTokensPerSecond = defaultTokensPerSecond;
        }

        public int getDefaultMaxConcurrency() {
            return defaultMaxConcurrency;
        }

        public void setDefaultMaxConcurrency(int defaultMaxConcurrency) {
            this.defaultMaxConcurrency = defaultMaxConcurrency;
        }

        public int getDefaultQueueCapacity() {
            return defaultQueueCapacity;
        }

        public void setDefaultQueueCapacity(int defaultQueueCapacity) {
            this.defaultQueueCapacity = defaultQueueCapacity;
        }

        public double getDefaultKvCacheBase() {
            return defaultKvCacheBase;
        }

        public void setDefaultKvCacheBase(double defaultKvCacheBase) {
            this.defaultKvCacheBase = defaultKvCacheBase;
        }
    }

    public static class Reconcile {
        private long drainTimeoutMs = 3000;
        private long drainMaxWaitMs = 15000;

        public long getDrainTimeoutMs() {
            return drainTimeoutMs;
        }

        public void setDrainTimeoutMs(long drainTimeoutMs) {
            this.drainTimeoutMs = drainTimeoutMs;
        }

        public long getDrainMaxWaitMs() {
            return drainMaxWaitMs;
        }

        public void setDrainMaxWaitMs(long drainMaxWaitMs) {
            this.drainMaxWaitMs = drainMaxWaitMs;
        }
    }

    public static class Autoscaling {
        private boolean enabled = true;
        private int waitingThresholdPerWorker = 5;
        private double kvCacheThreshold = 0.85;
        private double kvCacheLowThreshold = 0.25;
        private long scaleUpCooldownMs = 15000;
        private long scaleDownCooldownMs = 30000;
        private long metricsTimeoutMs = 1500;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getWaitingThresholdPerWorker() {
            return waitingThresholdPerWorker;
        }

        public void setWaitingThresholdPerWorker(int waitingThresholdPerWorker) {
            this.waitingThresholdPerWorker = waitingThresholdPerWorker;
        }

        public double getKvCacheThreshold() {
            return kvCacheThreshold;
        }

        public void setKvCacheThreshold(double kvCacheThreshold) {
            this.kvCacheThreshold = kvCacheThreshold;
        }

        public double getKvCacheLowThreshold() {
            return kvCacheLowThreshold;
        }

        public void setKvCacheLowThreshold(double kvCacheLowThreshold) {
            this.kvCacheLowThreshold = kvCacheLowThreshold;
        }

        public long getScaleUpCooldownMs() {
            return scaleUpCooldownMs;
        }

        public void setScaleUpCooldownMs(long scaleUpCooldownMs) {
            this.scaleUpCooldownMs = scaleUpCooldownMs;
        }

        public long getScaleDownCooldownMs() {
            return scaleDownCooldownMs;
        }

        public void setScaleDownCooldownMs(long scaleDownCooldownMs) {
            this.scaleDownCooldownMs = scaleDownCooldownMs;
        }

        public long getMetricsTimeoutMs() {
            return metricsTimeoutMs;
        }

        public void setMetricsTimeoutMs(long metricsTimeoutMs) {
            this.metricsTimeoutMs = metricsTimeoutMs;
        }
    }

    public static class Registry {
        private String key = "infermesh:registry:workers";
        private String keyPrefix = "infermesh:";

        public String getKey() {
            return key;
        }

        public void setKey(String key) {
            this.key = key;
        }

        public String getKeyPrefix() {
            return keyPrefix;
        }

        public void setKeyPrefix(String keyPrefix) {
            this.keyPrefix = keyPrefix;
        }
    }
}
