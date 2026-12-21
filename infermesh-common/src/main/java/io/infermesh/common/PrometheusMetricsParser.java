package io.infermesh.common;

import java.util.HashMap;
import java.util.Map;

/**
 * Parses the Prometheus text exposition format returned by vLLM's {@code /metrics}
 * endpoint (and by infermesh-mock-worker).
 *
 * <p>Labels are intentionally ignored: values from multiple series with the same
 * metric name are summed. This is sufficient for the small set of model-level
 * gauges and histogram sums/counts that the scheduler consumes.</p>
 */
public final class PrometheusMetricsParser {

    private PrometheusMetricsParser() {
    }

    public static Map<String, Double> parse(String text) {
        Map<String, Double> values = new HashMap<>();
        if (text == null || text.isBlank()) {
            return values;
        }
        for (String rawLine : text.split("\\R")) {
            String line = rawLine.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            int brace = line.indexOf('{');
            String metric;
            int valueStart;
            if (brace >= 0) {
                int close = line.indexOf('}', brace);
                if (close < 0) {
                    continue;
                }
                metric = line.substring(0, brace).trim();
                valueStart = close + 1;
            } else {
                int space = firstWhitespace(line);
                if (space < 0) {
                    continue;
                }
                metric = line.substring(0, space);
                valueStart = space;
            }

            String rest = line.substring(valueStart).trim();
            if (rest.isEmpty()) {
                continue;
            }
            // Optional timestamp follows the value; only the first token is the value.
            int ws = firstWhitespace(rest);
            String valueToken = ws >= 0 ? rest.substring(0, ws) : rest;
            Double parsed = parseDouble(valueToken);
            if (parsed == null) {
                continue;
            }
            values.merge(metric, parsed, Double::sum);
        }
        return values;
    }

    public static WorkerMetricsSnapshot toWorkerMetrics(String prometheusText, long nowMillis) {
        Map<String, Double> m = parse(prometheusText);
        int running = (int) Math.round(first(m, "vllm:num_requests_running", "infermesh:num_requests_running"));
        int waiting = (int) Math.round(first(m, "vllm:num_requests_waiting", "infermesh:num_requests_waiting"));
        double kv = first(m, "vllm:kv_cache_usage_perc", "vllm:gpu_cache_usage_perc", "infermesh:kv_cache_usage_perc");
        if (kv > 1.5) {
            // Tolerate exporters that report percentages instead of fractions.
            kv = kv / 100.0;
        }
        kv = clamp(kv, 0.0, 1.0);

        double avgTtft = ratio(m, "vllm:time_to_first_token_seconds", "infermesh:time_to_first_token_seconds");
        double avgTpot = ratio(m, "vllm:inter_token_latency_seconds", "vllm:time_per_output_token_seconds",
                "infermesh:inter_token_latency_seconds");

        return new WorkerMetricsSnapshot(running, waiting, kv, avgTtft, avgTpot, true, nowMillis);
    }

    private static double first(Map<String, Double> m, String... names) {
        for (String name : names) {
            Double v = m.get(name);
            if (v != null && !v.isNaN()) {
                return v;
            }
        }
        return 0.0;
    }

    private static double ratio(Map<String, Double> m, String... baseNames) {
        for (String base : baseNames) {
            Double count = m.get(base + "_count");
            Double sum = m.get(base + "_sum");
            if (count != null && sum != null && count > 0) {
                return sum / count;
            }
        }
        return 0.0;
    }

    private static int firstWhitespace(String s) {
        for (int i = 0; i < s.length(); i++) {
            if (Character.isWhitespace(s.charAt(i))) {
                return i;
            }
        }
        return -1;
    }

    private static Double parseDouble(String token) {
        try {
            return Double.parseDouble(token);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static double clamp(double v, double min, double max) {
        if (Double.isNaN(v) || Double.isInfinite(v)) {
            return min;
        }
        return Math.max(min, Math.min(max, v));
    }
}
