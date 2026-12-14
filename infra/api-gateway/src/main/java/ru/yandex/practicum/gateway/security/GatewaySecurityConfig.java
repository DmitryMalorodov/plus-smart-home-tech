package ru.yandex.practicum.gateway.security;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.core.userdetails.MapReactiveUserDetailsService;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.web.server.SecurityWebFilterChain;

import java.util.List;

@Configuration
@EnableWebFluxSecurity
@EnableConfigurationProperties(SecurityUsersProperties.class)
public class GatewaySecurityConfig {

    @Bean
    public SecurityWebFilterChain securityWebFilterChain(ServerHttpSecurity http) {
        return http
                .csrf(ServerHttpSecurity.CsrfSpec::disable)
                .httpBasic(Customizer.withDefaults())
                .formLogin(ServerHttpSecurity.FormLoginSpec::disable)
                .logout(ServerHttpSecurity.LogoutSpec::disable)
                .cors(Customizer.withDefaults())
                .authorizeExchange(exchanges -> exchanges
                        // preflight-запросы не должны блокироваться
                        .pathMatchers(HttpMethod.OPTIONS, "/**").permitAll()
                        // Swagger/OpenAPI
                        .pathMatchers(GatewaySecurityRules.SWAGGER).permitAll()
                        // публичное чтение каталога, категорий и остатков
                        .pathMatchers(HttpMethod.GET, GatewaySecurityRules.PUBLIC_READ).permitAll()
                        // пользовательские маршруты заказов
                        .pathMatchers(HttpMethod.POST, GatewaySecurityRules.ORDER_CREATE).hasRole("USER")
                        .pathMatchers(HttpMethod.GET, GatewaySecurityRules.ORDER_BY_EMAIL).hasRole("USER")
                        .pathMatchers(HttpMethod.GET, GatewaySecurityRules.ORDER_BY_ID).hasRole("USER")
                        // административный список заказов
                        .pathMatchers(HttpMethod.GET, GatewaySecurityRules.ORDER_LIST).hasRole("ADMIN")
                        // административные изменяющие операции
                        .pathMatchers(HttpMethod.POST, GatewaySecurityRules.ADMIN_WRITE_PATHS).hasRole("ADMIN")
                        .pathMatchers(HttpMethod.PUT, GatewaySecurityRules.ADMIN_WRITE_PATHS).hasRole("ADMIN")
                        .pathMatchers(HttpMethod.PATCH, GatewaySecurityRules.ADMIN_WRITE_PATHS).hasRole("ADMIN")
                        .pathMatchers(HttpMethod.DELETE, GatewaySecurityRules.ADMIN_WRITE_PATHS).hasRole("ADMIN")
                        // всё, чего нет в матрице, закрыто
                        .anyExchange().denyAll())
                .build();
    }

    @Bean
    public PasswordEncoder passwordEncoder() {
        return PasswordEncoderFactories.createDelegatingPasswordEncoder();
    }

    @Bean
    public MapReactiveUserDetailsService userDetailsService(SecurityUsersProperties properties) {
        List<UserDetails> users = properties.users().stream()
                .map(user -> User.withUsername(user.username())
                        .password(storedPassword(user.password()))
                        .roles(user.roles().toArray(String[]::new))
                        .build())
                .map(UserDetails.class::cast)
                .toList();
        return new MapReactiveUserDetailsService(users);
    }

    private static String storedPassword(String password) {
        return password != null && password.startsWith("{") ? password : "{noop}" + password;
    }
}
