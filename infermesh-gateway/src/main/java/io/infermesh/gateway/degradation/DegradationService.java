package io.infermesh.gateway.degradation;

import io.infermesh.common.WorkerRegistration;
import io.infermesh.gateway.config.GatewayProperties;
import io.infermesh.gateway.metrics.WorkerMetricsService;
import io.infermesh.gateway.registry.WorkerRegistryService;
import io.infermesh.gateway.scheduler.CandidateEvaluation;
import io.infermesh.gateway.scheduler.SchedulerService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * V2 degradation ladder L0-L3 with hysteresis and manual override.
 *
 * <p>L0 normal; L1 sheds P3; L2 rejects P2/P3 and keeps P0/P1; L3 allows only
 * P0. Default traffic is P1 so L2 remains usable for interactive traffic. This
 * implementation evaluates locally from the registry/scheduler/EWMA and queue
 * depth; multi-gateway shared state can be layered on later using the same
 * level model.</p>
 */
@Service
public class DegradationService {

    private static final Logger log = LoggerFactory.getLogger(DegradationService.class);

    public enum Level {
        L0(0), L1(1), L2(2), L3(3);

        private final int code;

        Level(int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }

        public boolean allows(int priority) {
            return switch (this) {
                case L0 -> true;
                case L1 -> priority <= 2;
                case L2 -> priority <= 1;
                case L3 -> priority == 0;
            };
        }

        public String rejectCode() {
            return "degraded_" + name().toLowerCase();
        }
    }

    private final GatewayProperties properties;
    private final WorkerRegistryService registryService;
    private final SchedulerService schedulerService;
    private final WorkerMetricsService metricsService;
    private final StringRedisTemplate stringRedis;
    private final MeterRegistry meterRegistry;
    private final AtomicInteger gaugeValue = new AtomicInteger(0);

    private final AtomicReference<Level> currentLevel = new AtomicReference<>(Level.L0);
    private final AtomicInteger upStreak = new AtomicInteger(0);
    private final AtomicInteger downStreak = new AtomicInteger(0);
    private volatile String lastReason = "normal";
    private volatile Integer manualLevel;
    private volatile long manualUntilMillis;

    public DegradationService(GatewayProperties properties,
                              WorkerRegistryService registryService,
                              SchedulerService schedulerService,
                              WorkerMetricsService metricsService,
                              StringRedisTemplate stringRedis,
                              MeterRegistry meterRegistry) {
        this.properties = properties;
        this.registryService = registryService;
        this.schedulerService = schedulerService;
        this.metricsService = metricsService;
        this.stringRedis = stringRedis;
        this.meterRegistry = meterRegistry;
        Gauge.builder("infermesh_degradation_level", gaugeValue, AtomicInteger::get)
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${infermesh.degradation.evaluation-interval-ms:5000}")
    public void evaluate() {
        if (!properties.getDegradation().isEnabled()) {
            return;
        }
        long now = System.currentTimeMillis();
        if (manualLevel != null) {
            if (now < manualUntilMillis) {
                return;
            }
            manualLevel = null;
            manualUntilMillis = 0;
        }
        try {
            Evaluation evaluation = computeDesired();
            Level desired = evaluation.level();
            Level current = currentLevel.get();
            if (desired == current) {
                upStreak.set(0);
                downStreak.set(0);
                lastReason = evaluation.reason();
                gaugeValue.set(level().code());
                return;
            }
            if (desired.code() > current.code()) {
                downStreak.set(0);
                int streak = upStreak.incrementAndGet();
                if (streak >= Math.max(1, properties.getDegradation().getEnterWindows())) {
                    transition(desired, evaluation.reason());
                }
            } else {
                upStreak.set(0);
                int streak = downStreak.incrementAndGet();
                if (streak >= Math.max(1, properties.getDegradation().getExitWindows())) {
                    transition(desired, evaluation.reason());
                }
            }
            gaugeValue.set(level().code());
        } catch (Exception e) {
            log.debug("degradation evaluation failed: {}", e.toString());
        }
    }

    private record Evaluation(Level level, String reason) {
    }

    private Evaluation computeDesired() {
        List<WorkerRegistration> all = registryService.all();
        long active = all.stream()
                .filter(w -> WorkerRegistration.STATE_READY.equalsIgnoreCase(w.state()))
                .count();
        if (active == 0) {
            return new Evaluation(Level.L0, "no_active_workers");
        }
        long eligible = schedulerService.evaluateAll().stream()
                .filter(CandidateEvaluation::eligible)
                .count();
        int queueDepth = queueDepth();
        double ratio = (double) eligible / (double) active;
        GatewayProperties.Degradation cfg = properties.getDegradation();
        if (eligible == 0) {
            return new Evaluation(Level.L3, "no_eligible_workers");
        }
        if (ratio < 0.6 || queueDepth > 2 * cfg.getQueueDepthThreshold()) {
            return new Evaluation(Level.L2, "eligible_ratio=" + String.format("%.2f", ratio)
                    + ",queue=" + queueDepth);
        }
        if (ratio < 0.8 || queueDepth > cfg.getQueueDepthThreshold() || avgEwmaTtftMs() > cfg.getTtftSloMs()) {
            return new Evaluation(Level.L1, "eligible_ratio=" + String.format("%.2f", ratio)
                    + ",queue=" + queueDepth + ",ttftMs=" + Math.round(avgEwmaTtftMs()));
        }
        return new Evaluation(Level.L0, "normal");
    }

    private double avgEwmaTtftMs() {
        double sum = 0;
        int count = 0;
        for (WorkerRegistration worker : registryService.all()) {
            if (metricsService.ewmaTtftSeconds(worker.id()).isPresent()) {
                sum += metricsService.ewmaTtftSeconds(worker.id()).get() * 1000.0;
                count++;
            }
        }
        return count == 0 ? 0.0 : sum / count;
    }

    private int queueDepth() {
        try {
            String prefix = properties.getRedis().getKeyPrefix();
            Set<String> models = stringRedis.opsForSet().members(prefix + "queue:models");
            if (models == null || models.isEmpty()) {
                return 0;
            }
            int depth = 0;
            for (String model : models) {
                for (int p = 0; p < 4; p++) {
                    Long size = stringRedis.opsForZSet().zCard(prefix + "queue:" + model + ":p" + p);
                    depth += size == null ? 0 : size.intValue();
                }
            }
            return depth;
        } catch (Exception e) {
            return 0;
        }
    }

    private void transition(Level next, String reason) {
        Level previous = currentLevel.getAndSet(next);
        upStreak.set(0);
        downStreak.set(0);
        lastReason = reason;
        gaugeValue.set(next.code());
        Counter.builder("infermesh_degradation_transitions_total")
                .tag("from", previous.name())
                .tag("to", next.name())
                .register(meterRegistry)
                .increment();
        log.warn("degradation level {} -> {} ({})", previous, next, reason);
    }

    public Level level() {
        Integer manual = manualLevel;
        if (manual != null && System.currentTimeMillis() < manualUntilMillis) {
            return Level.values()[Math.max(0, Math.min(3, manual))];
        }
        return currentLevel.get();
    }

    public boolean allows(int priority) {
        return level().allows(priority);
    }

    public String rejectCode() {
        return level().rejectCode();
    }

    public void setManual(int level, long ttlMs) {
        int clamped = Math.max(0, Math.min(3, level));
        manualLevel = clamped;
        manualUntilMillis = System.currentTimeMillis() + Math.max(1000, ttlMs);
        lastReason = "manual_override";
        gaugeValue.set(clamped);
        log.warn("manual degradation override: {} for {}ms", Level.values()[clamped], ttlMs);
    }

    public void clearManual() {
        manualLevel = null;
        manualUntilMillis = 0;
        upStreak.set(0);
        downStreak.set(0);
        lastReason = "normal";
        gaugeValue.set(currentLevel.get().code());
    }

    public Map<String, Object> status() {
        Map<String, Object> body = new LinkedHashMap<>();
        Level level = level();
        body.put("level", level.name());
        body.put("code", level.rejectCode());
        body.put("lastReason", lastReason);
        body.put("enterStreak", upStreak.get());
        body.put("exitStreak", downStreak.get());
        body.put("manualOverride", manualLevel != null && System.currentTimeMillis() < manualUntilMillis);
        body.put("manualLevel", manualLevel);
        body.put("manualUntilMillis", manualUntilMillis);
        body.put("queueDepth", queueDepth());
        body.put("avgEwmaTtftMs", Math.round(avgEwmaTtftMs()));
        return body;
    }
}
