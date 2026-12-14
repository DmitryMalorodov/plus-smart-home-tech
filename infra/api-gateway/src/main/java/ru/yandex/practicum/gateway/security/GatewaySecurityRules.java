package ru.yandex.practicum.gateway.security;

public final class GatewaySecurityRules {

    public static final String[] SWAGGER = {
            "/v3/api-docs/**",
            "/v3/api-docs.yaml",
            "/swagger-ui/**",
            "/swagger-ui.html",
            "/webjars/**"
    };

    public static final String[] PUBLIC_READ = {
            "/api/products/**",
            "/api/categories/**",
            "/api/inventory/**"
    };

    public static final String ORDER_CREATE = "/api/orders/**";
    public static final String ORDER_BY_EMAIL = "/api/orders/by-email";
    public static final String ORDER_BY_ID = "/api/orders/{id}";

    /** Список всех заказов - только ADMIN. */
    public static final String ORDER_LIST = "/api/orders";

    public static final String[] ADMIN_WRITE_PATHS = {
            "/api/products/**",
            "/api/categories/**",
            "/api/inventory/**"
    };

    private GatewaySecurityRules() {
    }
}
