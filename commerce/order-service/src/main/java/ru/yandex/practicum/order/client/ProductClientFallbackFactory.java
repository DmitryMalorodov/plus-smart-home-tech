package ru.yandex.practicum.order.client;

import lombok.extern.slf4j.Slf4j;
import org.springframework.cloud.openfeign.FallbackFactory;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.order.exception.ProductServiceUnavailableException;

/**
 * Fallback-фабрика product-service.
 */
@Slf4j
@Component
public class ProductClientFallbackFactory implements FallbackFactory<ProductClient> {

    @Override
    public ProductClient create(Throwable cause) {
        return productId -> {
            if (DownstreamFailureClassifier.isBusinessRejection(cause)) {
                log.debug("product-service: бизнес-отказ при получении товара id={}: {}",
                        productId, DownstreamFailureClassifier.describe(cause));
                throw asRuntime(cause);
            }

            log.warn("product-service недоступен при получении товара id={}: {}",
                    productId, DownstreamFailureClassifier.describe(cause));
            throw new ProductServiceUnavailableException(productId, cause);
        };
    }

    private static RuntimeException asRuntime(Throwable cause) {
        return cause instanceof RuntimeException runtimeException
                ? runtimeException
                : new IllegalStateException(cause);
    }
}
