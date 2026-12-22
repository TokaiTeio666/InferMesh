# syntax=docker/dockerfile:1.7
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY infermesh-common/pom.xml infermesh-common/
COPY infermesh-mock-worker/pom.xml infermesh-mock-worker/
COPY infermesh-gateway/pom.xml infermesh-gateway/
COPY infermesh-control-plane/pom.xml infermesh-control-plane/
RUN --mount=type=cache,target=/root/.m2 mvn -q -B -pl infermesh-common,infermesh-mock-worker,infermesh-control-plane -am dependency:go-offline
COPY infermesh-common/src infermesh-common/src
COPY infermesh-mock-worker/src infermesh-mock-worker/src
COPY infermesh-control-plane/src infermesh-control-plane/src
RUN --mount=type=cache,target=/root/.m2 mvn -q -B -pl infermesh-common,infermesh-mock-worker,infermesh-control-plane -am package -DskipTests

FROM eclipse-temurin:21-jre-jammy
RUN groupadd --gid 10001 infermesh \
 && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin infermesh
WORKDIR /app
COPY --from=build /src/infermesh-control-plane/target/infermesh-control-plane-*.jar /app/infermesh-control-plane.jar
# The local/process orchestrator can spawn mock workers inside this container
# for the developer demo; Kubernetes mode uses Fabric8 instead.
COPY --from=build /src/infermesh-mock-worker/target/infermesh-mock-worker-*.jar /app/infermesh-mock-worker.jar
ENV INFERMESH_WORKER_JAR=/app/infermesh-mock-worker.jar \
    INFERMESH_WORKER_LOG_DIR=/app/logs/workers \
    INFERMESH_WORKER_HOST=infermesh-control-plane
RUN mkdir -p /app/logs/workers && chown -R 10001:10001 /app/logs
USER 10001:10001
EXPOSE 18081 19001-19050
HEALTHCHECK --interval=15s --timeout=3s --start-period=60s --retries=3 \
  CMD ["sh", "-c", "curl -fsS http://127.0.0.1:18081/actuator/health/liveness >/dev/null || exit 1"]
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=70", "-jar", "/app/infermesh-control-plane.jar"]
