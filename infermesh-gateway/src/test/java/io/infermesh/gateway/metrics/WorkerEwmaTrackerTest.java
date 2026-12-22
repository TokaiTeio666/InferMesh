package io.infermesh.gateway.metrics;

import io.infermesh.common.MetricState;
import io.infermesh.common.WorkerMetricsSnapshot;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerEwmaTrackerTest {

    private WorkerMetricsSnapshot snapshot(long ttftCount, double ttftSum, long tpotCount, double tpotSum,
                                           long updatedAt) {
        return new WorkerMetricsSnapshot(0, 0, 0.0,
                ttftCount == 0 ? 0.0 : ttftSum / ttftCount,
                tpotCount == 0 ? 0.0 : tpotSum / tpotCount,
                true, updatedAt, MetricState.OK,
                ttftSum, ttftCount, tpotSum, tpotCount, false);
    }

    @Test
    void computesDeltaEwmaAndKeepsValueOnZeroSampleIntervals() {
        WorkerEwmaTracker tracker = new WorkerEwmaTracker(0.2);

        WorkerEwmaTracker.Observation first = tracker.update("w1", snapshot(10, 1.0, 100, 2.0, 1));
        assertEquals(0.10, first.ttftSeconds().orElseThrow(), 1e-6);
        assertEquals(0.02, first.tpotSeconds().orElseThrow(), 1e-9);

        // 10 new requests with average TTFT 0.20s -> EWMA = 0.2*0.2 + 0.8*0.1 = 0.12
        WorkerEwmaTracker.Observation second = tracker.update("w1", snapshot(20, 3.0, 200, 4.0, 2));
        assertEquals(0.12, second.ttftSeconds().orElseThrow(), 1e-6);

        // No new samples: keep previous EWMA rather than treating as zero.
        WorkerEwmaTracker.Observation third = tracker.update("w1", snapshot(20, 3.0, 200, 4.0, 3));
        assertEquals(0.12, third.ttftSeconds().orElseThrow(), 1e-6);
    }

    @Test
    void handlesWorkerRestartCounterReset() {
        WorkerEwmaTracker tracker = new WorkerEwmaTracker(0.2);
        tracker.update("w1", snapshot(100, 20.0, 1000, 40.0, 1));
        // Restart: counters went backwards; baseline resets to the new lifetime avg.
        WorkerEwmaTracker.Observation restarted = tracker.update("w1", snapshot(5, 0.5, 50, 1.0, 2));
        assertEquals(0.10, restarted.ttftSeconds().orElseThrow(), 1e-6);
        assertEquals(0.02, restarted.tpotSeconds().orElseThrow(), 1e-9);
    }

    @Test
    void ignoresNonOkMetricSnapshots() {
        WorkerEwmaTracker tracker = new WorkerEwmaTracker(0.2);
        tracker.update("w1", snapshot(10, 1.0, 100, 2.0, 1));
        WorkerMetricsSnapshot missing = new WorkerMetricsSnapshot(
                0, 0, 0, 0, 0, false, 2, MetricState.MISSING, 0, 0, 0, 0, false);
        WorkerEwmaTracker.Observation observation = tracker.update("w1", missing);
        assertTrue(observation.ttftSeconds().isPresent());
        assertEquals(0.10, observation.ttftSeconds().orElseThrow(), 1e-6);
    }
}
