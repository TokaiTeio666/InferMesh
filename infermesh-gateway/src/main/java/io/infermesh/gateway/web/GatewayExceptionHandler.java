package io.infermesh.gateway.web;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ServerWebInputException;

import java.util.LinkedHashMap;
import java.util.Map;

@RestControllerAdvice
public class GatewayExceptionHandler {

    @ExceptionHandler(ServerWebInputException.class)
    public ResponseEntity<Map<String, Object>> handleBadRequest(ServerWebInputException error) {
        Map<String, Object> errorBody = new LinkedHashMap<>();
        errorBody.put("message", "Request body is not valid JSON");
        errorBody.put("type", "invalid_request_error");
        errorBody.put("param", null);
        errorBody.put("code", "invalid_json");
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", errorBody);
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(body);
    }
}
