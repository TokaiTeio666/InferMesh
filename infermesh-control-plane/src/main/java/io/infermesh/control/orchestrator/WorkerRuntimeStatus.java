package io.infermesh.control.orchestrator;

public record WorkerRuntimeStatus(
        String workerId,
        String phase,
        boolean ready,
        String node,
        String ip,
        Integer port,
        Long pid
) {

    public static WorkerRuntimeStatus ofProcess(String workerId, boolean alive, Long pid) {
        return new WorkerRuntimeStatus(workerId, alive ? "RUNNING" : "STOPPED",
                alive, "local", "127.0.0.1", null, pid);
    }
}
