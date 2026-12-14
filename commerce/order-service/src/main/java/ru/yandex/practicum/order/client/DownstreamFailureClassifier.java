package ru.yandex.practicum.order.client;

import feign.FeignException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.springframework.web.client.ResourceAccessException;

import java.io.IOException;
import java.net.ConnectException;
import java.util.concurrent.TimeoutException;

/**
 * Классифицирует сбой обращения к соседнему сервису: бизнес-отказ или техническая
 * недоступность.
 */
public final class DownstreamFailureClassifier {

    private DownstreamFailureClassifier() {
    }

    public static boolean isBusinessRejection(Throwable throwable) {
        Throwable cause = unwrap(throwable);
        return cause instanceof FeignException feignException
                && feignException.status() >= 400
                && feignException.status() < 500;
    }

    public static String describe(Throwable throwable) {
        Throwable cause = unwrap(throwable);
        if (cause instanceof CallNotPermittedException) {
            return "Circuit Breaker открыт";
        }
        if (cause instanceof FeignException feignException) {
            return "сервис ответил ошибкой " + feignException.status();
        }
        if (cause instanceof ResourceAccessException) {
            return cause.getMessage() != null && cause.getMessage().toLowerCase().contains("timed out")
                    ? "превышен таймаут ожидания ответа"
                    : "сервис недоступен";
        }
        if (cause instanceof TimeoutException) {
            return "превышен таймаут ожидания ответа";
        }
        if (cause instanceof ConnectException) {
            return "невозможно установить соединение";
        }
        if (cause instanceof IOException && cause.getMessage() != null
                && cause.getMessage().toLowerCase().contains("timed out")) {
            return "превышен таймаут ожидания ответа";
        }
        return cause.getClass().getSimpleName()
                + (cause.getMessage() != null ? ": " + cause.getMessage() : "");
    }

    private static Throwable unwrap(Throwable throwable) {
        if (isRecognized(throwable) || throwable.getCause() == null || throwable.getCause() == throwable) {
            return throwable;
        }
        return throwable.getCause();
    }

    private static boolean isRecognized(Throwable throwable) {
        return throwable instanceof FeignException
                || throwable instanceof CallNotPermittedException
                || throwable instanceof ResourceAccessException
                || throwable instanceof TimeoutException
                || throwable instanceof IOException;
    }
}
