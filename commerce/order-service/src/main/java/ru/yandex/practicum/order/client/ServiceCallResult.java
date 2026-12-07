package ru.yandex.practicum.order.client;

/**
 * Позволяет оркестрации заказа не смешивать три принципиально разных исхода:
 *   success — сервис ответил успешно
 *   failure — сервис ответил бизнес-отказом, заказ нужно отклонить
 *   degraded — сервис технически недоступен, заказ можно принять на проверку
 */
public sealed interface ServiceCallResult<T> {

    static <T> ServiceCallResult<T> success(T value) {
        return new Success<>(value);
    }

    static <T> ServiceCallResult<T> failure(String reason, Throwable cause) {
        return new Failure<>(reason, cause);
    }

    static <T> ServiceCallResult<T> degraded(String reason, Throwable cause) {
        return new Degraded<>(reason, cause);
    }

    record Success<T>(T value) implements ServiceCallResult<T> {
    }

    record Failure<T>(String reason, Throwable cause) implements ServiceCallResult<T> {
    }

    record Degraded<T>(String reason, Throwable cause) implements ServiceCallResult<T> {
    }
}
