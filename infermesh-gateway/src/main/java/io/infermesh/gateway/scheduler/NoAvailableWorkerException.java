package io.infermesh.gateway.scheduler;

public class NoAvailableWorkerException extends RuntimeException {

    private final String model;

    public NoAvailableWorkerException(String model, String detail) {
        super("No available worker for model '" + model + "': " + detail);
        this.model = model;
    }

    public String model() {
        return model;
    }
}
