package ru.yandex.practicum.order.exception;

public abstract class DownstreamServiceUnavailableException extends RuntimeException {

    private final String serviceName;

    protected DownstreamServiceUnavailableException(String serviceName, String message, Throwable cause) {
        super(message, cause);
        this.serviceName = serviceName;
    }

    public String getServiceName() {
        return serviceName;
    }
}
