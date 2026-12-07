package ru.yandex.practicum.order.service;

import feign.FeignException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.order.client.DownstreamFailureClassifier;
import ru.yandex.practicum.order.client.InventoryClient;
import ru.yandex.practicum.order.client.ProductClient;
import ru.yandex.practicum.order.client.ServiceCallResult;
import ru.yandex.practicum.order.client.dto.InventoryResponse;
import ru.yandex.practicum.order.client.dto.ProductResponse;
import ru.yandex.practicum.order.client.dto.ReleaseRequest;
import ru.yandex.practicum.order.client.dto.ReserveRequest;
import ru.yandex.practicum.order.dto.CreateOrderRequest;
import ru.yandex.practicum.order.dto.OrderDto;
import ru.yandex.practicum.order.dto.OrderItemRequest;
import ru.yandex.practicum.order.entity.Order;
import ru.yandex.practicum.order.entity.OrderItem;
import ru.yandex.practicum.order.entity.OrderStatus;
import ru.yandex.practicum.order.exception.InventoryServiceUnavailableException;
import ru.yandex.practicum.order.exception.NotFoundException;
import ru.yandex.practicum.order.exception.OrderProcessingException;
import ru.yandex.practicum.order.exception.ProductServiceUnavailableException;
import ru.yandex.practicum.order.mapper.OrderMapper;
import ru.yandex.practicum.order.repository.OrderRepository;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {
    private static final String PENDING_DETAILS_PREFIX = "Заказ требует ручной проверки: ";

    private final OrderRepository orderRepository;
    private final ProductClient productClient;
    private final InventoryClient inventoryClient;

    @Transactional(readOnly = true)
    public List<OrderDto> findAll() {
        return orderRepository.findAllByOrderByCreatedAtDesc().stream()
                .map(OrderMapper::toDto)
                .toList();
    }

    @Transactional(readOnly = true)
    public OrderDto findById(Long id) {
        return OrderMapper.toDto(getOrder(id));
    }

    @Transactional(readOnly = true)
    public List<OrderDto> findByCustomerEmail(String email) {
        return orderRepository.findByCustomerEmailIgnoreCase(email).stream()
                .map(OrderMapper::toDto)
                .toList();
    }

    public OrderDto create(CreateOrderRequest request) {
        List<ReservedPosition> reservations = new ArrayList<>();
        List<String> degradationReasons = new ArrayList<>();

        try {
            // 1. Суммарное количество по каждому товару: для склада — один резерв на productId
            Map<Long, Integer> quantityByProduct = aggregateQuantities(request.items());

            // 2. Данные товара запрашиваются один раз на productId
            //    Бизнес-отказ пробрасывается и отклоняет заказ
            //    техническая недоступность помечает заказ как требующий проверки
            Map<Long, ProductResponse> products = new HashMap<>();
            for (Long productId : quantityByProduct.keySet()) {
                ServiceCallResult<ProductResponse> result = fetchProduct(productId);
                if (result instanceof ServiceCallResult.Success<ProductResponse> success) {
                    products.put(productId, validateActiveProduct(productId, success.value()));
                } else if (result instanceof ServiceCallResult.Failure<ProductResponse> failure) {
                    throw new OrderProcessingException(businessRejectionMessage(productId, failure));
                } else if (result instanceof ServiceCallResult.Degraded<ProductResponse> degraded) {
                    degradationReasons.add(degraded.reason());
                }
            }

            // 3. Резервируем остатки с учётом суммарных количеств
            //    Бизнес-отказ (недостаточно товара, нет записи) отклоняет заказ
            //    техническая недоступность склада переводит заказ в PENDING_CONFIRMATION
            for (Map.Entry<Long, Integer> entry : quantityByProduct.entrySet()) {
                ServiceCallResult<InventoryResponse> result = reserve(entry.getKey(), entry.getValue());
                if (result instanceof ServiceCallResult.Success<InventoryResponse>) {
                    reservations.add(new ReservedPosition(entry.getKey(), entry.getValue()));
                } else if (result instanceof ServiceCallResult.Failure<InventoryResponse> failure) {
                    throw new OrderProcessingException(businessRejectionMessage(entry.getKey(), failure));
                } else if (result instanceof ServiceCallResult.Degraded<InventoryResponse> degraded) {
                    degradationReasons.add(degraded.reason());
                }
            }

            // 4. Сохраняем заказ: CONFIRMED, если всё проверено
            //    иначе PENDING_CONFIRMATION с причиной для ручной проверки
            Order order = buildOrder(request, products, degradationReasons);
            return OrderMapper.toDto(orderRepository.save(order));
        } catch (RuntimeException e) {
            releaseReservations(reservations, e);
            throw e;
        }
    }

    private Map<Long, Integer> aggregateQuantities(List<OrderItemRequest> items) {
        Map<Long, Integer> quantityByProduct = new LinkedHashMap<>();
        for (OrderItemRequest item : items) {
            quantityByProduct.merge(item.productId(), item.quantity(), Integer::sum);
        }
        return quantityByProduct;
    }

    /**
     * Запрашивает товар и классифицирует исход:
     * успех, бизнес-отказ (4xx) или техническая недоступность
     */
    private ServiceCallResult<ProductResponse> fetchProduct(Long productId) {
        try {
            ProductResponse product = productClient.getProduct(productId);
            return ServiceCallResult.success(product);
        } catch (ProductServiceUnavailableException e) {
            log.warn("Каталог недоступен при получении товара id={}: {}", productId, e.getMessage());
            return ServiceCallResult.degraded(e.getMessage(), e);
        } catch (FeignException e) {
            if (DownstreamFailureClassifier.isBusinessRejection(e)) {
                log.warn("product-service вернул бизнес-отказ для товара id={}, статус {}",
                        productId, e.status());
                return ServiceCallResult.failure(productBusinessRejectionMessage(productId, e), e);
            }
            log.warn("product-service ответил технической ошибкой для товара id={}, статус {}",
                    productId, e.status());
            return ServiceCallResult.degraded(
                    "product-service: " + DownstreamFailureClassifier.describe(e), e);
        }
    }

    private static String productBusinessRejectionMessage(Long productId, FeignException e) {
        if (e.status() == 404) {
            return "Товар с id=" + productId + " не найден";
        }
        return "product-service отклонил запрос товара с id=" + productId
                + ": " + DownstreamFailureClassifier.describe(e);
    }

    private ProductResponse validateActiveProduct(Long productId, ProductResponse product) {
        if (product == null || product.id() == null) {
            throw new OrderProcessingException("Товар с id=" + productId + " не найден");
        }
        if (!Boolean.TRUE.equals(product.active())) {
            throw new OrderProcessingException("Товар с id=" + productId + " снят с продажи");
        }
        return product;
    }

    /**
     * Резервирует остаток и классифицирует исход:
     * успех, бизнес-отказ (4xx) или техническая недоступность
     */
    private ServiceCallResult<InventoryResponse> reserve(Long productId, int quantity) {
        try {
            InventoryResponse response = inventoryClient.reserve(new ReserveRequest(productId, quantity));
            if (response == null || !Boolean.TRUE.equals(response.success())) {
                return ServiceCallResult.failure(
                        "inventory-service: склад не подтвердил резервирование", null);
            }
            log.debug("Зарезервировано {} шт. товара id={}", quantity, productId);
            return ServiceCallResult.success(response);
        } catch (InventoryServiceUnavailableException e) {
            log.warn("Склад недоступен при резервировании товара id={}: {}", productId, e.getMessage());
            return ServiceCallResult.degraded(e.getMessage(), e);
        } catch (FeignException e) {
            if (DownstreamFailureClassifier.isBusinessRejection(e)) {
                log.warn("inventory-service вернул бизнес-отказ при резервировании товара id={}, статус {}",
                        productId, e.status());
                return ServiceCallResult.failure(inventoryBusinessRejectionMessage(productId, e), e);
            }
            log.warn("inventory-service ответил технической ошибкой при резервировании товара id={}, статус {}",
                    productId, e.status());
            return ServiceCallResult.degraded(
                    "inventory-service: " + DownstreamFailureClassifier.describe(e), e);
        }
    }

    private static String inventoryBusinessRejectionMessage(Long productId, FeignException e) {
        if (e.status() == 404) {
            return "Складская запись для товара с id=" + productId + " не найдена";
        }
        if (e.status() == 409) {
            return "Товара с id=" + productId + " недостаточно на складе";
        }
        return "inventory-service отклонил запрос для товара с id=" + productId
                + ": " + DownstreamFailureClassifier.describe(e);
    }

    private String businessRejectionMessage(Long productId, ServiceCallResult.Failure<?> failure) {
        return failure.reason() != null
                ? failure.reason()
                : "Бизнес-отказ соседнего сервиса для товара с id=" + productId;
    }

    private void releaseReservations(List<ReservedPosition> reservations, RuntimeException cause) {
        for (int i = reservations.size() - 1; i >= 0; i--) {
            ReservedPosition position = reservations.get(i);
            try {
                inventoryClient.release(new ReleaseRequest(position.productId(), position.quantity()));
                log.info("Компенсация: снят резерв {} шт. товара id={}",
                        position.quantity(), position.productId());
            } catch (RuntimeException releaseError) {
                log.error("Компенсация: не удалось снять резерв {} шт. товара id={}",
                        position.quantity(), position.productId(), releaseError);
                cause.addSuppressed(releaseError);
            }
        }
    }

    private Order buildOrder(CreateOrderRequest request,
                             Map<Long, ProductResponse> products,
                             List<String> degradationReasons) {
        boolean degraded = !degradationReasons.isEmpty();

        Order order = Order.builder()
                .customerName(request.customerName())
                .customerEmail(request.customerEmail())
                .status(degraded ? OrderStatus.PENDING_CONFIRMATION : OrderStatus.CONFIRMED)
                .statusDetails(degraded ? PENDING_DETAILS_PREFIX + String.join("; ", degradationReasons) : null)
                .createdAt(LocalDateTime.now())
                .items(new ArrayList<>())
                .build();

        for (OrderItemRequest itemRequest : request.items()) {
            ProductResponse product = products.get(itemRequest.productId());
            OrderItem item = OrderItem.builder()
                    .order(order)
                    .productId(itemRequest.productId())
                    .productName(product != null ? product.name() : placeholderName(itemRequest.productId()))
                    .quantity(itemRequest.quantity())
                    .price(product != null ? product.price() : BigDecimal.ZERO)
                    .build();
            order.getItems().add(item);
        }

        order.setTotalPrice(calculateTotalPrice(order.getItems()));
        return order;
    }

    private static String placeholderName(Long productId) {
        return "Товар #" + productId + " (ожидает проверки)";
    }

    private BigDecimal calculateTotalPrice(List<OrderItem> items) {
        return items.stream()
                .map(item -> item.getPrice() == null
                        ? BigDecimal.ZERO
                        : item.getPrice().multiply(BigDecimal.valueOf(item.getQuantity())))
                .reduce(BigDecimal.ZERO, BigDecimal::add);
    }

    private Order getOrder(Long id) {
        return orderRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Заказ с id=" + id + " не найден"));
    }

    private record ReservedPosition(Long productId, int quantity) {
    }
}
