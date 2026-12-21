FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
# The control plane bundles the mock-worker jar so the local/process orchestrator
# can spawn worker JVMs inside this container for the developer demo.
COPY infermesh-control-plane/target/infermesh-control-plane-0.1.0-SNAPSHOT.jar /app/infermesh-control-plane.jar
COPY infermesh-mock-worker/target/infermesh-mock-worker-0.1.0-SNAPSHOT.jar /app/infermesh-mock-worker.jar
ENV INFERMESH_WORKER_JAR=/app/infermesh-mock-worker.jar \
    INFERMESH_WORKER_LOG_DIR=/app/logs/workers \
    INFERMESH_WORKER_HOST=infermesh-control-plane
EXPOSE 18081 19001-19050
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=70", "-jar", "/app/infermesh-control-plane.jar"]
