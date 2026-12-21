package io.infermesh.control.registry;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.infermesh.common.WorkerRegistration;
import io.infermesh.control.config.ControlPlaneProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Publishes the current worker table to a Redis hash consumed by the gateway.
 * Existing entries are reconciled by diff so the gateway never observes the
 * registry completely empty during a refresh.
 */
@Component
public class WorkerRegistryPublisher {

    private static final Logger log = LoggerFactory.getLogger(WorkerRegistryPublisher.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final ControlPlaneProperties properties;
    private final AtomicLong lastWarnMillis = new AtomicLong(0);
    private final AtomicLong lastPublishMillis = new AtomicLong(0);
    private volatile boolean redisAvailable = false;
    private volatile int publishedWorkers = 0;

    public WorkerRegistryPublisher(StringRedisTemplate redisTemplate,
                                   ObjectMapper objectMapper,
                                   ControlPlaneProperties properties) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    public void publish(List<WorkerEntity> workers) {
        String key = properties.getRegistry().getKey();
        try {
            Map<String, String> desired = new LinkedHashMap<>();
            long now = System.currentTimeMillis();
            for (WorkerEntity worker : workers) {
                if (WorkerRegistration.STATE_TERMINATED.equalsIgnoreCase(worker.state())) {
                    continue;
                }
                WorkerRegistration registration = new WorkerRegistration(
                        worker.workerId(),
                        worker.endpoint(),
                        worker.modelId(),
                        worker.modelVersion(),
                        worker.deploymentId(),
                        worker.state(),
                        worker.maxConcurrency(),
                        worker.queueCapacity(),
                        worker.managed(),
                        worker.nodeName() == null ? "local" : worker.nodeName(),
                        worker.updatedAt() == null ? now : worker.updatedAt().toEpochMilli());
                desired.put(worker.workerId(), objectMapper.writeValueAsString(registration));
            }

            HashOperations<String, Object, Object> hash = redisTemplate.opsForHash();
            Map<Object, Object> existing = hash.entries(key);
            for (Object field : existing.keySet()) {
                if (!desired.containsKey(String.valueOf(field))) {
                    hash.delete(key, field);
                }
            }
            for (Map.Entry<String, String> entry : desired.entrySet()) {
                Object previous = existing.get(entry.getKey());
                if (previous == null || !entry.getValue().equals(String.valueOf(previous))) {
                    hash.put(key, entry.getKey(), entry.getValue());
                }
            }
            redisAvailable = true;
            publishedWorkers = desired.size();
            lastPublishMillis.set(System.currentTimeMillis());
        } catch (Exception e) {
            redisAvailable = false;
            long now = System.currentTimeMillis();
            long last = lastWarnMillis.get();
            if (now - last > 15_000 && lastWarnMillis.compareAndSet(last, now)) {
                log.warn("failed to publish worker registry to Redis: {}", e.toString());
            }
        }
    }

    public boolean redisAvailable() {
        return redisAvailable;
    }

    public long lastPublishMillis() {
        return lastPublishMillis.get();
    }

    public int publishedWorkers() {
        return publishedWorkers;
    }
}
