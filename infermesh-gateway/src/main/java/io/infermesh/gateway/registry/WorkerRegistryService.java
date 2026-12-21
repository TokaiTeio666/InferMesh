package io.infermesh.gateway.registry;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.infermesh.common.WorkerRegistration;
import io.infermesh.gateway.config.GatewayProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Merges static worker configuration with the live registry published by the
 * control plane in Redis. The gateway never talks to Kubernetes directly.
 */
@Service
public class WorkerRegistryService {

    private static final Logger log = LoggerFactory.getLogger(WorkerRegistryService.class);

    private final GatewayProperties properties;
    private final ReactiveStringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    private final Map<String, WorkerRegistration> staticWorkers = new LinkedHashMap<>();
    private final ConcurrentHashMap<String, WorkerRegistration> redisWorkers = new ConcurrentHashMap<>();
    private final AtomicLong lastRedisRefreshMillis = new AtomicLong(0);
    private final AtomicLong lastRedisWarnMillis = new AtomicLong(0);
    private volatile boolean redisAvailable = false;

    public WorkerRegistryService(GatewayProperties properties,
                                 ReactiveStringRedisTemplate redisTemplate,
                                 ObjectMapper objectMapper) {
        this.properties = properties;
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        long now = System.currentTimeMillis();
        for (GatewayProperties.StaticWorker worker : properties.getWorkers()) {
            if (worker.getId() == null || worker.getUrl() == null || worker.getModel() == null) {
                continue;
            }
            String url = worker.getUrl().endsWith("/")
                    ? worker.getUrl().substring(0, worker.getUrl().length() - 1) : worker.getUrl();
            int maxConcurrency = worker.getMaxConcurrency() > 0
                    ? worker.getMaxConcurrency() : properties.getReservation().getDefaultMaxConcurrency();
            staticWorkers.put(worker.getId(), new WorkerRegistration(
                    worker.getId(), url, worker.getModel(), worker.getModelVersion(),
                    "static-" + worker.getModel(), WorkerRegistration.STATE_READY,
                    maxConcurrency, Math.max(1, worker.getQueueCapacity()),
                    false, "static", now));
        }
        log.info("loaded {} static worker(s)", staticWorkers.size());
    }

    @Scheduled(fixedDelayString = "${infermesh.redis.registry-refresh-ms:2000}")
    public void refreshFromRedis() {
        if (!properties.getRedis().isEnabled()) {
            return;
        }
        try {
            List<Map.Entry<Object, Object>> entries = redisTemplate.opsForHash()
                    .entries(properties.getRedis().getRegistryKey())
                    .collectList()
                    .block(Duration.ofMillis(3000));
            Map<String, WorkerRegistration> fresh = new LinkedHashMap<>();
            if (entries != null) {
                for (Map.Entry<Object, Object> entry : entries) {
                    try {
                        WorkerRegistration reg = objectMapper.readValue(
                                String.valueOf(entry.getValue()), WorkerRegistration.class);
                        if (reg.id() != null && reg.url() != null && reg.model() != null) {
                            fresh.put(reg.id(), reg);
                        }
                    } catch (Exception parseError) {
                        log.warn("ignoring malformed worker registration '{}': {}",
                                entry.getKey(), parseError.getMessage());
                    }
                }
            }
            redisWorkers.clear();
            redisWorkers.putAll(fresh);
            redisAvailable = true;
            lastRedisRefreshMillis.set(System.currentTimeMillis());
        } catch (Exception e) {
            redisAvailable = false;
            long now = System.currentTimeMillis();
            long last = lastRedisWarnMillis.get();
            if (now - last > 15_000 && lastRedisWarnMillis.compareAndSet(last, now)) {
                log.warn("cannot refresh worker registry from Redis: {}", e.toString());
            }
        }
    }

    public List<WorkerRegistration> all() {
        Map<String, WorkerRegistration> merged = new LinkedHashMap<>(staticWorkers);
        merged.putAll(redisWorkers);
        return new ArrayList<>(merged.values());
    }

    public Optional<WorkerRegistration> get(String workerId) {
        WorkerRegistration redis = redisWorkers.get(workerId);
        if (redis != null) {
            return Optional.of(redis);
        }
        return Optional.ofNullable(staticWorkers.get(workerId));
    }

    public List<WorkerRegistration> candidatesForModel(String model) {
        if (model == null) {
            return List.of();
        }
        return all().stream()
                .filter(w -> model.equalsIgnoreCase(w.model()))
                .toList();
    }

    public boolean modelExists(String model) {
        return !candidatesForModel(model).isEmpty();
    }

    public Set<String> models() {
        Set<String> models = new LinkedHashSet<>();
        for (WorkerRegistration worker : all()) {
            models.add(worker.model());
        }
        return models;
    }

    public boolean redisAvailable() {
        return redisAvailable;
    }

    public long lastRedisRefreshMillis() {
        return lastRedisRefreshMillis.get();
    }
}
