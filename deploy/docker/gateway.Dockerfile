FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
COPY infermesh-gateway/target/infermesh-gateway-0.1.0-SNAPSHOT.jar /app/infermesh-gateway.jar
EXPOSE 18080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/infermesh-gateway.jar"]
