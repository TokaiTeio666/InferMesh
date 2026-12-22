# syntax=docker/dockerfile:1.7
# Multi-stage: build the jar in a Maven image, run on a slim JRE as non-root.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY infermesh-common/pom.xml infermesh-common/
COPY infermesh-mock-worker/pom.xml infermesh-mock-worker/
COPY infermesh-gateway/pom.xml infermesh-gateway/
COPY infermesh-control-plane/pom.xml infermesh-control-plane/
RUN --mount=type=cache,target=/root/.m2 mvn -q -B -pl infermesh-common,infermesh-gateway -am dependency:go-offline
COPY infermesh-common/src infermesh-common/src
COPY infermesh-gateway/src infermesh-gateway/src
RUN --mount=type=cache,target=/root/.m2 mvn -q -B -pl infermesh-common,infermesh-gateway -am package -DskipTests

FROM eclipse-temurin:21-jre-jammy
# Non-root runtime user; the app writes nothing outside /tmp.
RUN groupadd --gid 10001 infermesh \
 && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin infermesh
WORKDIR /app
COPY --from=build /src/infermesh-gateway/target/infermesh-gateway-*.jar /app/infermesh-gateway.jar
USER 10001:10001
EXPOSE 18080
HEALTHCHECK --interval=15s --timeout=3s --start-period=40s --retries=3 \
  CMD ["sh", "-c", "curl -fsS http://127.0.0.1:18080/actuator/health/liveness >/dev/null || exit 1"]
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/infermesh-gateway.jar"]
