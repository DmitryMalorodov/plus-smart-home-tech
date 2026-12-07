package ru.yandex.practicum.order.exception;

public class ProductServiceUnavailableException extends DownstreamServiceUnavailableException {

    public ProductServiceUnavailableException(Long productId, Throwable cause) {
        super("product-service",
                "Не удалось получить данные товара с id=" + productId
                        + ": product-service технически недоступен",
                cause);
    }
}
