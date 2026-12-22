package io.infermesh.common;

/**
 * Quality of a worker's scraped metrics snapshot. Scheduler must never treat
 * MISSING/PARSE_ERROR as "zero load" — that made unknown workers look idle in V1.
 */
public enum MetricState {
    OK,
    MISSING,
    PARSE_ERROR
}
