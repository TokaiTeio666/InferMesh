# syntax=docker/dockerfile:1.7
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY infermesh-common/pom.xml infermesh-common/
COPY infermesh-mock-worker/pom.xml infermesh-mock-worker/
RUN --mount=type=cache,target=/root/.m2 mvn -q -B -pl infermesh-common,infermesh-mock-worker -am dependency:go-offline
COPY infermesh-common/src infermesh-common/src
COPY infermesh-mock-worker/src infermesh-mock-worker/src
RUN --mount=type=cache,target=/root/.m2 mvn -q -B -pl infermesh-common,infermesh-mock-worker -am package -DskipTests

FROM eclipse-temurin:21-jre-jammy
RUN groupadd --gid 10001 infermesh \
 && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin infermesh
WORKDIR /app
COPY --from=build /src/infermesh-mock-worker/target/infermesh-mock-worker-*.jar /app/infermesh-mock-worker.jar
USER 10001:10001
EXPOSE 8000
# Worker identity defaults to the Pod UID when running in Kubernetes.
ENV INFERMESH_WORKER_ID=""
ENTRYPOINT ["sh", "-c", "exec java -jar /app/infermesh-mock-worker.jar --server.port=8000 --infermesh.worker.id=${INFERMESH_WORKER_ID:-${POD_UID:-mock-worker}}"]
