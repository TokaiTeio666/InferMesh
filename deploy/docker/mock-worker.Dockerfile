FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
COPY infermesh-mock-worker/target/infermesh-mock-worker-0.1.0-SNAPSHOT.jar /app/infermesh-mock-worker.jar
EXPOSE 8000
ENTRYPOINT ["java", "-jar", "/app/infermesh-mock-worker.jar", "--server.port=8000"]
