package io.infermesh.control.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.infermesh.control.config.ControlPlaneProperties;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class AdminAuthFilter extends OncePerRequestFilter {

    private final ControlPlaneProperties properties;
    private final ObjectMapper objectMapper;

    public AdminAuthFilter(ControlPlaneProperties properties, ObjectMapper objectMapper) {
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String path = request.getRequestURI();
        if ("OPTIONS".equalsIgnoreCase(request.getMethod()) || isPublic(path)) {
            filterChain.doFilter(request, response);
            return;
        }
        String adminKey = properties.getAdminKey();
        if (adminKey == null || adminKey.isBlank()) {
            // Fail closed: a blank admin key must never silently disable admin auth.
            writeUnauthorized(response, "Admin key is not configured; refusing all admin requests");
            return;
        }
        String presented = request.getHeader("X-Admin-Key");
        if (presented == null || presented.isBlank()) {
            String authorization = request.getHeader(HttpHeaders.AUTHORIZATION);
            if (authorization != null && authorization.regionMatches(true, 0, "Bearer ", 0, 7)) {
                presented = authorization.substring(7).trim();
            }
        }
        if (presented != null && constantTimeEquals(adminKey, presented)) {
            filterChain.doFilter(request, response);
            return;
        }

        writeUnauthorized(response,
                "Invalid or missing admin key. Pass 'X-Admin-Key: <key>' or 'Authorization: Bearer <key>'.");
    }

    private void writeUnauthorized(HttpServletResponse response, String message) throws IOException {
        response.setStatus(HttpStatus.UNAUTHORIZED.value());
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("message", message);
        error.put("type", "authentication_error");
        error.put("param", null);
        error.put("code", "invalid_admin_key");
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", error);
        response.getWriter().write(objectMapper.writeValueAsString(body));
    }

    private static boolean constantTimeEquals(String expected, String presented) {
        byte[] a = expected.getBytes(StandardCharsets.UTF_8);
        byte[] b = presented.getBytes(StandardCharsets.UTF_8);
        return java.security.MessageDigest.isEqual(a, b);
    }

    private boolean isPublic(String path) {
        return path.equals("/")
                || path.equals("/index.html")
                || path.equals("/favicon.ico")
                || path.equals("/error")
                || path.startsWith("/assets/")
                || path.startsWith("/actuator/health")
                || path.startsWith("/actuator/info");
    }
}
