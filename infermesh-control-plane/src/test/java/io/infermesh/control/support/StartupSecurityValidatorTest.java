package io.infermesh.control.support;

import io.infermesh.control.config.ControlPlaneProperties;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StartupSecurityValidatorTest {

    private StartupSecurityValidator validator(String adminKey, String dbPassword, String... profiles) {
        ControlPlaneProperties properties = new ControlPlaneProperties();
        properties.setAdminKey(adminKey);
        MockEnvironment environment = new MockEnvironment();
        environment.setActiveProfiles(profiles);
        environment.setProperty("spring.datasource.password", dbPassword);
        return new StartupSecurityValidator(properties, environment);
    }

    @Test
    void prodRejectsWellKnownDefaults() {
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> validator("infermesh-admin-key", "password", "prod").validate());
        assertTrue(error.getMessage().contains("Refusing to start in prod profile"));
        assertTrue(error.getMessage().contains("admin-key"));
    }

    @Test
    void prodRejectsBlankCredentials() {
        assertThrows(IllegalStateException.class,
                () -> validator("", "", "production").validate());
    }

    @Test
    void prodAcceptsStrongCredentials() {
        assertDoesNotThrow(() -> validator(
                "a-very-long-random-admin-key-9f3a2c", "a-very-long-random-db-pass-7c1d", "prod").validate());
    }

    @Test
    void devOnlyWarnsOnDefaults() {
        assertDoesNotThrow(() -> validator("infermesh-admin-key", "password").validate());
    }
}
