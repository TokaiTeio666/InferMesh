package io.infermesh.common;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Parses the Prometheus text exposition format returned by vLLM's {@code /metrics}
 * endpoint (and by infermesh-mock-worker).
 *
 * <p>V2 keeps labels: a worker serving one model may expose multiple series
 * (engine/model labels), and blindly summing series made a busy worker look
 * idle (e.g. kv usage 0.8 + 0.8 = 1.6). Use {@link #toWorkerMetrics(String, String, long)}
 * with the worker's model name; gauges are selected within the matching model
 * (counts summed across engines, ratios taken as max), and required families
 * are checked so missing metrics are reported as {@link MetricState#MISSING}
 * rather than healthy zeros.</p>
 */
public final class PrometheusMetricsParser {

    public record Sample(String name, Map<String, String> labels, double value) {
    }

    private PrometheusMetricsParser() {
    }

    /**
     * Label-agnostic map used by legacy callers/tests; values of same-named
     * series are summed.
     */
    public static Map<String, Double> parse(String text) {
        Map<String, Double> values = new HashMap<>();
        for (Sample sample : parseSamples(text)) {
            values.merge(sample.name(), sample.value(), Double::sum);
        }
        return values;
    }

    public static List<Sample> parseSamples(String text) {
        List<Sample> samples = new ArrayList<>();
        if (text == null || text.isBlank()) {
            return samples;
        }
        for (String rawLine : text.split("\\R")) {
            String line = rawLine.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            Sample sample = parseLine(line);
            if (sample != null && !Double.isNaN(sample.value())) {
                samples.add(sample);
            }
        }
        return samples;
    }

    private static Sample parseLine(String line) {
        int brace = line.indexOf('{');
        String name;
        Map<String, String> labels = new LinkedHashMap<>();
        int tailStart;
        if (brace >= 0) {
            int close = findClosingBrace(line, brace);
            if (close < 0) {
                return null;
            }
            name = line.substring(0, brace).trim();
            String labelText = line.substring(brace + 1, close).trim();
            if (!parseLabels(labelText, labels)) {
                return null;
            }
            tailStart = close + 1;
        } else {
            int space = firstWhitespace(line);
            if (space < 0) {
                return null;
            }
            name = line.substring(0, space).trim();
            tailStart = space;
        }
        if (name.isEmpty()) {
            return null;
        }
        String rest = line.substring(tailStart).trim();
        if (rest.isEmpty()) {
            return null;
        }
        int ws = firstWhitespace(rest);
        String valueToken = ws >= 0 ? rest.substring(0, ws) : rest;
        Double value = parseDouble(valueToken);
        if (value == null) {
            return null;
        }
        return new Sample(name, labels, value);
    }

    private static int findClosingBrace(String line, int open) {
        boolean inQuotes = false;
        boolean escaping = false;
        for (int i = open + 1; i < line.length(); i++) {
            char c = line.charAt(i);
            if (escaping) {
                escaping = false;
            } else if (c == '\\') {
                escaping = true;
            } else if (c == '"') {
                inQuotes = !inQuotes;
            } else if (c == '}' && !inQuotes) {
                return i;
            }
        }
        return -1;
    }

    private static boolean parseLabels(String text, Map<String, String> out) {
        if (text.isEmpty()) {
            return true;
        }
        int i = 0;
        int n = text.length();
        while (i < n) {
            while (i < n && (text.charAt(i) == ' ' || text.charAt(i) == ',')) {
                i++;
            }
            int eq = text.indexOf('=', i);
            if (eq < 0) {
                return false;
            }
            String key = text.substring(i, eq).trim();
            i = eq + 1;
            while (i < n && text.charAt(i) == ' ') {
                i++;
            }
            if (i >= n || text.charAt(i) != '"') {
                return false;
            }
            i++;
            StringBuilder value = new StringBuilder();
            boolean closed = false;
            while (i < n) {
                char c = text.charAt(i++);
                if (c == '\\' && i < n) {
                    value.append(text.charAt(i++));
                } else if (c == '"') {
                    closed = true;
                    break;
                } else {
                    value.append(c);
                }
            }
            if (!closed) {
                return false;
            }
            out.put(key, value.toString());
            while (i < n && text.charAt(i) == ' ') {
                i++;
            }
            if (i < n && text.charAt(i) == ',') {
                i++;
            } else if (i < n) {
                return false;
            }
        }
        return true;
    }

    public static WorkerMetricsSnapshot toWorkerMetrics(String prometheusText, long nowMillis) {
        return toWorkerMetrics(prometheusText, null, nowMillis);
    }

    public static WorkerMetricsSnapshot toWorkerMetrics(String prometheusText, String modelName, long nowMillis) {
        List<Sample> allSamples = parseSamples(prometheusText);
        boolean hasContent = prometheusText != null && prometheusText.lines()
                .map(String::trim)
                .anyMatch(l -> !l.isEmpty() && !l.startsWith("#"));
        if (allSamples.isEmpty()) {
            MetricState state = hasContent ? MetricState.PARSE_ERROR : MetricState.MISSING;
            return new WorkerMetricsSnapshot(0, 0, 0.0, 0.0, 0.0, false, nowMillis,
                    state, 0.0, 0L, 0.0, 0L, false);
        }

        List<Sample> samples = filterByModel(allSamples, modelName);

        Double running = sumByName(samples, "vllm:num_requests_running", "infermesh:num_requests_running");
        Double waiting = sumByName(samples, "vllm:num_requests_waiting", "infermesh:num_requests_waiting");
        Double kvRaw = maxByName(samples, "vllm:kv_cache_usage_perc", "vllm:gpu_cache_usage_perc",
                "infermesh:kv_cache_usage_perc");

        double kv = kvRaw == null ? 0.0 : kvRaw;
        if (kv > 1.5 && kv <= 100.0) {
            // Tolerate legacy/percentage-style KV exporters.
            kv = kv / 100.0;
        }
        kv = clamp(kv, 0.0, 1.0);

        Histogram ttft = histogram(samples,
                "vllm:time_to_first_token_seconds", "infermesh:time_to_first_token_seconds");
        Histogram tpot = histogram(samples,
                "vllm:inter_token_latency_seconds", "vllm:time_per_output_token_seconds",
                "infermesh:inter_token_latency_seconds");

        double avgTtft = ttft.count > 0 ? ttft.sum / ttft.count : 0.0;
        double avgTpot = tpot.count > 0 ? tpot.sum / tpot.count : 0.0;

        boolean requiredPresent = running != null && waiting != null && kvRaw != null;
        MetricState state = requiredPresent ? MetricState.OK : MetricState.MISSING;
        boolean prefixCacheEnabled = samples.stream().anyMatch(s ->
                s.name().startsWith("vllm:prefix_cache_") || s.name().startsWith("vllm:gpu_prefix_cache_"));

        return new WorkerMetricsSnapshot(
                running == null ? 0 : (int) Math.round(running),
                waiting == null ? 0 : (int) Math.round(waiting),
                kv,
                avgTtft,
                avgTpot,
                state == MetricState.OK,
                nowMillis,
                state,
                ttft.sum,
                ttft.count,
                tpot.sum,
                tpot.count,
                prefixCacheEnabled);
    }

    private static List<Sample> filterByModel(List<Sample> samples, String modelName) {
        if (modelName == null || modelName.isBlank()) {
            return samples;
        }
        List<Sample> matched = new ArrayList<>();
        for (Sample sample : samples) {
            String labelModel = sample.labels().get("model_name");
            if (labelModel == null) {
                labelModel = sample.labels().get("model");
            }
            if (labelModel == null || labelModel.equalsIgnoreCase(modelName)) {
                matched.add(sample);
            }
        }
        return matched.isEmpty() ? samples : matched;
    }

    private static Double sumByName(List<Sample> samples, String... names) {
        Double sum = null;
        for (String name : names) {
            for (Sample sample : samples) {
                if (sample.name().equals(name)) {
                    sum = (sum == null ? 0.0 : sum) + sample.value();
                }
            }
            if (sum != null) {
                return sum;
            }
        }
        return null;
    }

    private static Double maxByName(List<Sample> samples, String... names) {
        Double max = null;
        for (String name : names) {
            for (Sample sample : samples) {
                if (sample.name().equals(name)) {
                    max = max == null ? sample.value() : Math.max(max, sample.value());
                }
            }
            if (max != null) {
                return max;
            }
        }
        return null;
    }

    private static Histogram histogram(List<Sample> samples, String... baseNames) {
        for (String base : baseNames) {
            Double sum = singleByName(samples, base + "_sum");
            Double count = singleByName(samples, base + "_count");
            if (sum != null && count != null) {
                return new Histogram(sum, Math.max(0L, Math.round(count)));
            }
        }
        return new Histogram(0.0, 0L);
    }

    private static Double singleByName(List<Sample> samples, String name) {
        Double value = null;
        for (Sample sample : samples) {
            if (sample.name().equals(name)) {
                value = value == null ? sample.value() : Math.max(value, sample.value());
            }
        }
        return value;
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

    private static final class Histogram {
        final double sum;
        final long count;

        Histogram(double sum, long count) {
            this.sum = sum;
            this.count = count;
        }
    }
}
