package ru.yandex.practicum.gateway.security;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

@ConfigurationProperties(prefix = "app.security")
public record SecurityUsersProperties(List<AppUser> users) {

    public SecurityUsersProperties {
        users = users == null ? List.of() : users;
    }

    public record AppUser(String username, String password, List<String> roles) {

        public AppUser {
            roles = roles == null ? List.of() : roles;
        }
    }
}