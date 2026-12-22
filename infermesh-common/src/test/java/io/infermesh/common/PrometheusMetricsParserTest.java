package io.infermesh.common;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PrometheusMetricsParserTest {

    @Test
    void parsesVllmStyleMetricsWithLabels() {
        String text = """
                # HELP vllm:num_requests_running Number of requests running.
                # TYPE vllm:num_requests_running gauge
                vllm:num_requests_running{model_name="qwen-7b"} 4.0
                vllm:num_requests_waiting{model_name="qwen-7b"} 2.0
                vllm:kv_cache_usage_perc{model_name="qwen-7b"} 0.42
                vllm:time_to_first_token_seconds_bucket{le="0.5"} 3
                vllm:time_to_first_token_seconds_sum{model_name="qwen-7b"} 1.2
                vllm:time_to_first_token_seconds_count{model_name="qwen-7b"} 4
                vllm:inter_token_latency_seconds_sum{model_name="qwen-7b"} 0.8
                vllm:inter_token_latency_seconds_count{model_name="qwen-7b"} 40
                """;

        WorkerMetricsSnapshot snapshot = PrometheusMetricsParser.toWorkerMetrics(text, 1000L);

        assertTrue(snapshot.available());
        assertEquals(MetricState.OK, snapshot.metricState());
        assertEquals(4, snapshot.runningRequests());
        assertEquals(2, snapshot.waitingRequests());
        assertEquals(0.42, snapshot.kvCacheUsage(), 0.0001);
        assertEquals(0.3, snapshot.avgTtftSeconds(), 0.0001);
        assertEquals(0.02, snapshot.avgTpotSeconds(), 0.0001);
        assertEquals(1.2, snapshot.ttftSumSeconds(), 0.0001);
        assertEquals(4L, snapshot.ttftCount());
        assertEquals(0.8, snapshot.tpotSumSeconds(), 0.0001);
        assertEquals(40L, snapshot.tpotCount());
        assertEquals(1000L, snapshot.updatedAtMillis());
    }

    @Test
    void selectsSeriesForRequestedModelInsteadOfSummingOtherModels() {
        String text = """
                vllm:num_requests_running{model_name="a"} 1
                vllm:num_requests_running{model_name="b"} 5
                vllm:num_requests_waiting{model_name="a"} 0
                vllm:num_requests_waiting{model_name="b"} 4
                vllm:kv_cache_usage_perc{model_name="a"} 0.2
                vllm:kv_cache_usage_perc{model_name="b"} 0.9
                """;
        WorkerMetricsSnapshot a = PrometheusMetricsParser.toWorkerMetrics(text, "a", 10L);
        assertEquals(MetricState.OK, a.metricState());
        assertEquals(1, a.runningRequests());
        assertEquals(0, a.waitingRequests());
        assertEquals(0.2, a.kvCacheUsage(), 0.0001);

        WorkerMetricsSnapshot b = PrometheusMetricsParser.toWorkerMetrics(text, "b", 10L);
        assertEquals(5, b.runningRequests());
        assertEquals(4, b.waitingRequests());
        assertEquals(0.9, b.kvCacheUsage(), 0.0001);
    }

    @Test
    void missingRequiredFamiliesAreNotReportedAsHealthyIdle() {
        String text = "vllm:num_requests_running 1\n";
        WorkerMetricsSnapshot snapshot = PrometheusMetricsParser.toWorkerMetrics(text, "m", 10L);
        assertEquals(MetricState.MISSING, snapshot.metricState());
        assertFalse(snapshot.available());

        WorkerMetricsSnapshot empty = PrometheusMetricsParser.toWorkerMetrics("", 10L);
        assertEquals(MetricState.MISSING, empty.metricState());

        WorkerMetricsSnapshot malformed = PrometheusMetricsParser.toWorkerMetrics("not a metric line", 10L);
        assertEquals(MetricState.PARSE_ERROR, malformed.metricState());
    }

    @Test
    void sumsSeriesWithSameMetricNameAndHandlesNan() {
        String text = """
                vllm:num_requests_running{model="a"} 1
                vllm:num_requests_running{model="b"} 2
                vllm:num_requests_waiting NaN
                """;

        WorkerMetricsSnapshot snapshot = PrometheusMetricsParser.toWorkerMetrics(text, 5L);

        assertEquals(3, snapshot.runningRequests());
        assertEquals(0, snapshot.waitingRequests());
        assertFalse(snapshot.stale(5L + 1, 10L));
        assertTrue(snapshot.stale(5L + 100, 10L));
    }

    @Test
    void toleratesPercentageStyleKvCache() {
        String text = "vllm:num_requests_running 0\nvllm:gpu_cache_usage_perc 63.5\n";
        WorkerMetricsSnapshot snapshot = PrometheusMetricsParser.toWorkerMetrics(text, 1L);
        assertEquals(0.635, snapshot.kvCacheUsage(), 0.0001);
    }

    @Test
    void returnsEmptyMapForBlankInput() {
        assertTrue(PrometheusMetricsParser.parse("  \n# comment\n").isEmpty());
    }
}
