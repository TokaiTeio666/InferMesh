package io.infermesh.gateway.proxy;

import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.MediaType;
import reactor.core.publisher.Flux;

public record ProxyResponse(
        int status,
        MediaType contentType,
        Flux<DataBuffer> body,
        String workerId,
        String strategy,
        int attempt,
        boolean streaming
) {
}
