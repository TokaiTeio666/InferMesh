package io.infermesh.gateway.scheduler;

public class NoAvailableWorkerException extends RuntimeException {

    private final String model;
    private final boolean capacityExhausted;

    public NoAvailableWorkerException(String model, String detail) {
        this(model, detail, false);
    }

    public NoAvailableWorkerException(String model, String detail, boolean capacityExhausted) {
        super("No available worker for model '" + model + "': " + detail);
        this.model = model;
        this.capacityExhausted = capacityExhausted;
    }

    public String model() {
        return model;
    }

    /**
     * True when at least one eligible worker exists but every candidate reached
     * its concurrency lease limit (as opposed to no healthy/ready worker at all).
     * The proxy may wait briefly for a lease to be released instead of returning
     * 503 immediately.
     */
    public boolean capacityExhausted() {
        return capacityExhausted;
    }
}
