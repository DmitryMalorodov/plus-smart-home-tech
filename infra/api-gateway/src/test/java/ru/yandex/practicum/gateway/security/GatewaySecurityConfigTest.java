package ru.yandex.practicum.gateway.security;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.springframework.web.reactive.function.server.RequestPredicates.path;
import static org.springframework.web.reactive.function.server.RouterFunctions.route;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@AutoConfigureWebTestClient
class GatewaySecurityConfigTest {
    private static final String TEST_BACKEND = "/test-backend";

    @Autowired
    private WebTestClient webTestClient;

    @Test
    void catalogGet_isPublic() {
        webTestClient.get().uri("/api/products")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void inventoryGet_isPublic() {
        webTestClient.get().uri("/api/inventory")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void orderCreate_withoutCredentials_isUnauthorized() {
        webTestClient.post().uri("/api/orders")
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void orderCreate_withUserCredentials_passesSecurity() {
        webTestClient.post().uri("/api/orders")
                .headers(headers -> headers.set(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan")))
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void orderReadById_andByEmail_withUserCredentials_passSecurity() {
        webTestClient.get().uri("/api/orders/1")
                .headers(headers -> headers.set(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan")))
                .exchange()
                .expectStatus().isOk();

        webTestClient.get().uri("/api/orders/by-email?email=ivan@example.com")
                .headers(headers -> headers.set(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan")))
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void productWrite_withUserCredentials_isForbidden() {
        webTestClient.post().uri("/api/products")
                .headers(headers -> headers.set(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan")))
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void productWrite_withAdminCredentials_passesSecurity() {
        webTestClient.post().uri("/api/products")
                .headers(headers -> headers.set(HttpHeaders.AUTHORIZATION, basic("anna", "anna")))
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void inventoryWrite_withUserCredentials_isForbidden() {
        webTestClient.put().uri("/api/inventory")
                .headers(headers -> headers.set(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan")))
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void orderList_withUserCredentials_isForbidden() {
        webTestClient.get().uri("/api/orders")
                .headers(headers -> headers.set(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan")))
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void orderList_withAdminCredentials_passesSecurity() {
        webTestClient.get().uri("/api/orders")
                .headers(headers -> headers.set(HttpHeaders.AUTHORIZATION, basic("anna", "anna")))
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void unknownRoute_withAdminCredentials_isForbidden() {
        webTestClient.get().uri("/api/unknown")
                .headers(headers -> headers.set(HttpHeaders.AUTHORIZATION, basic("anna", "anna")))
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void unknownRoute_withoutCredentials_isUnauthorized() {
        webTestClient.get().uri("/api/unknown")
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void corsPreflight_isPublic() {
        webTestClient.options().uri("http://localhost/api/orders")
                .header(HttpHeaders.ORIGIN, "http://localhost:5173")
                .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, HttpMethod.POST.name())
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void invalidCredentials_areUnauthorized() {
        webTestClient.post().uri("/api/orders")
                .headers(headers -> headers.set(HttpHeaders.AUTHORIZATION, basic("ivan", "wrong")))
                .exchange()
                .expectStatus().isUnauthorized();
    }

    private static String basic(String username, String password) {
        String value = username + ":" + password;
        return "Basic " + Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    @TestConfiguration
    static class TestBackendConfig {

        @Bean
        RouterFunction<ServerResponse> testBackendRoutes() {
            return route(path(TEST_BACKEND), request -> ServerResponse.ok().build());
        }
    }
}
