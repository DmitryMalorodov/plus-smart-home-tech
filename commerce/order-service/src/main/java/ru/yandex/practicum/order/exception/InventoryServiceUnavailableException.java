package ru.yandex.practicum.order.exception;

public class InventoryServiceUnavailableException extends DownstreamServiceUnavailableException {

    public InventoryServiceUnavailableException(String operation, Long productId, Throwable cause) {
        super("inventory-service",
                "Не удалось выполнить операцию '" + operation + "' для товара с id=" + productId
                        + ": inventory-service технически недоступен",
                cause);
    }
}
