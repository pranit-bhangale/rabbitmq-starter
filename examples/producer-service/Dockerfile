# syntax=docker/dockerfile:1

FROM maven:3.9-eclipse-temurin-25 AS builder
WORKDIR /workspace

COPY pom.xml ./
COPY spring-rabbitmq-core/pom.xml spring-rabbitmq-core/
COPY spring-rabbitmq-producer/pom.xml spring-rabbitmq-producer/
COPY spring-rabbitmq-consumer/pom.xml spring-rabbitmq-consumer/
COPY spring-rabbitmq-autoconfigure/pom.xml spring-rabbitmq-autoconfigure/
COPY spring-rabbitmq-starter/pom.xml spring-rabbitmq-starter/

COPY spring-rabbitmq-core/src spring-rabbitmq-core/src
COPY spring-rabbitmq-producer/src spring-rabbitmq-producer/src
COPY spring-rabbitmq-consumer/src spring-rabbitmq-consumer/src
COPY spring-rabbitmq-autoconfigure/src spring-rabbitmq-autoconfigure/src
COPY spring-rabbitmq-starter/src spring-rabbitmq-starter/src

RUN mvn -B -DskipTests install

COPY examples/producer-service/pom.xml examples/producer-service/
COPY examples/producer-service/src examples/producer-service/src

RUN mvn -B -f examples/producer-service/pom.xml -DskipTests package

FROM eclipse-temurin:25-jre
WORKDIR /app

RUN groupadd --system appgroup && useradd --system --gid appgroup appuser

COPY --from=builder /workspace/examples/producer-service/target/producer-service-*.jar app.jar

USER appuser
EXPOSE 8081

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
