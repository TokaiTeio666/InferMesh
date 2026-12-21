package io.infermesh.mock;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Tunable behaviour of a simulated vLLM worker. Every field can be overridden
 * with command line arguments such as {@code --infermesh.worker.ttft-ms=200}.
 */
@ConfigurationProperties(prefix = "infermesh.worker")
public record WorkerProperties(
        @DefaultValue("mock-worker") String id,
        @DefaultValue("qwen-7b") String modelName,
        @DefaultValue("0") long startupDelayMs,
        @DefaultValue("120") long ttftMs,
        @DefaultValue("40") double tokensPerSecond,
        @DefaultValue("8") int maxConcurrency,
        @DefaultValue("16") int queueCapacity,
        @DefaultValue("30000") long maxQueueWaitMs,
        @DefaultValue("64") int maxTokensDefault,
        @DefaultValue("512") int maxTokensLimit,
        @DefaultValue("0.05") double kvCacheBase,
        @DefaultValue("0") long tokenJitterMs,
        @DefaultValue("8192") int maxModelLen
) {
}
