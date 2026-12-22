package io.infermesh.control.orchestrator;

import java.util.Optional;

/**
 * Runtime abstraction for model worker instances.
 *
 * <p>V3: the interface is <b>deployment-scoped</b>, not instance-scoped. Kubernetes
 * cannot target which Pod a replica decrement terminates, and deleting a Pod that
 * a Deployment still wants is immediately recreated. Local process mode adapts the
 * same semantics (one process per slot) so the reconciler logic is shared.</p>
 */
public interface WorkerOrchestrator {

    boolean isEnabled();

    /** "process" or "kubernetes". */
    String runtimeKind();

    /**
     * Idempotently converge the runtime to the desired replica count and pod
     * template. Implementations must not overwrite replicas owned by an external
     * autoscaler (HPA/KEDA).
     */
    void ensure(String deploymentId, int desiredReplicas, WorkerRuntimeSpec spec);

    /**
     * Gracefully remove one worker: mark draining upstream, reduce replicas, and
     * prefer terminating this instance. Callers wait for leases to drain.
     */
    void drainAndRemove(String deploymentId, String workerId, WorkerRuntimeSpec spec);

    /** Remove all runtime resources for a deployment (model deletion). */
    void removeDeployment(String deploymentId);

    /** True when the process is alive / the Pod is Running and Ready. */
    boolean isAlive(String workerId);

    /** Process id for local mode; empty for Kubernetes. */
    Optional<Long> pid(String workerId);

    Optional<WorkerRuntimeStatus> status(String workerId);
}
