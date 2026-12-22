package io.infermesh.control.support;

import io.infermesh.control.config.ControlPlaneProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Fails fast when production runs with development defaults.
 *
 * <p>In {@code prod} profile, blank or well-known default admin keys / DB passwords
 * abort startup. Outside prod the same conditions are logged as warnings so local
 * development keeps working.</p>
 */
@Component
public class StartupSecurityValidator implements ApplicationListener<ApplicationReadyEvent> {

    private static final Logger log = LoggerFactory.getLogger(StartupSecurityValidator.class);

    private static final List<String> KNOWN_DEFAULT_KEYS = List.of(
            "infermesh-admin-key", "infermesh-admin-key", "changeme", "admin", "password");
    private static final List<String> KNOWN_DEFAULT_PASSWORDS = List.of(
            "infermesh", "postgres", "password", "changeme");

    private final ControlPlaneProperties properties;
    private final Environment environment;

    public StartupSecurityValidator(ControlPlaneProperties properties, Environment environment) {
        this.properties = properties;
        this.environment = environment;
    }

    @Override
    public void onApplicationEvent(ApplicationReadyEvent event) {
        validate();
    }

    public void validate() {
        boolean prod = isProd();
        List<String> problems = new ArrayList<>();

        String adminKey = properties.getAdminKey();
        if (adminKey == null || adminKey.isBlank()) {
            problems.add("infermesh.control-plane.admin-key is blank");
        } else if (KNOWN_DEFAULT_KEYS.contains(adminKey.toLowerCase(Locale.ROOT))) {
            problems.add("infermesh.control-plane.admin-key uses a well-known default value");
        }

        String dbPassword = environment.getProperty("spring.datasource.password");
        if (dbPassword == null || dbPassword.isBlank()) {
            problems.add("spring.datasource.password is blank");
        } else if (KNOWN_DEFAULT_PASSWORDS.contains(dbPassword.toLowerCase(Locale.ROOT))) {
            problems.add("spring.datasource.password uses a well-known default value");
        }

        if (problems.isEmpty()) {
            return;
        }
        if (prod) {
            throw new IllegalStateException("Refusing to start in prod profile with insecure defaults: "
                    + String.join("; ", problems)
                    + ". Set INFERMESH_ADMIN_KEY and CONTROL_PLANE_DB_PASSWORD to strong values.");
        }
        log.warn("insecure development defaults detected ({}); set INFERMESH_ADMIN_KEY / "
                + "CONTROL_PLANE_DB_PASSWORD before production", String.join("; ", problems));
    }

    private boolean isProd() {
        for (String profile : environment.getActiveProfiles()) {
            if ("prod".equalsIgnoreCase(profile) || "production".equalsIgnoreCase(profile)) {
                return true;
            }
        }
        return false;
    }
}
