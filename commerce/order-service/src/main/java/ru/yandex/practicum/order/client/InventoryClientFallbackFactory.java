package ru.yandex.practicum.order.client;

import lombok.extern.slf4j.Slf4j;
import org.springframework.cloud.openfeign.FallbackFactory;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.order.client.dto.InventoryResponse;
import ru.yandex.practicum.order.client.dto.ReleaseRequest;
import ru.yandex.practicum.order.client.dto.ReserveRequest;
import ru.yandex.practicum.order.exception.InventoryServiceUnavailableException;

/**
 * Fallback-фабрика inventory-service.
 */
@Slf4j
@Component
public class InventoryClientFallbackFactory implements FallbackFactory<InventoryClient> {

    @Override
    public InventoryClient create(Throwable cause) {
        return new InventoryClient() {
            @Override
            public InventoryResponse reserve(ReserveRequest request) {
                return failOrDegrade("reserve", request.productId(), cause);
            }

            @Override
            public InventoryResponse release(ReleaseRequest request) {
                return failOrDegrade("release", request.productId(), cause);
            }
        };
    }

    private static InventoryResponse failOrDegrade(String operation, Long productId, Throwable cause) {
        if (DownstreamFailureClassifier.isBusinessRejection(cause)) {
            log.debug("inventory-service: бизнес-отказ на операции '{}' для товара id={}: {}",
                    operation, productId, DownstreamFailureClassifier.describe(cause));
            throw asRuntime(cause);
        }

        log.warn("inventory-service недоступен на операции '{}' для товара id={}: {}",
                operation, productId, DownstreamFailureClassifier.describe(cause));
        throw new InventoryServiceUnavailableException(operation, productId, cause);
    }

    private static RuntimeException asRuntime(Throwable cause) {
        return cause instanceof RuntimeException runtimeException
                ? runtimeException
                : new IllegalStateException(cause);
    }
}
