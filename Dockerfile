FROM eclipse-temurin:21-jre
WORKDIR /opt/temporal-work-api
COPY worker/build/libs/worker-service-0.1.0.jar worker.jar
USER 10001:10001
ENTRYPOINT ["java", "-jar", "/opt/temporal-work-api/worker.jar"]
