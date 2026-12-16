# Multi-stage build for AegisC2 Core (Java 21 + Virtual Threads)
FROM maven:3.9.9-eclipse-temurin-21 AS builder
WORKDIR /workspace
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -DskipTests package

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
RUN addgroup -S aegisc2 && adduser -S aegisc2 -G aegisc2
COPY --from=builder /workspace/target/c2-core-*.jar /app/c2-core.jar
USER aegisc2
EXPOSE 8080
ENTRYPOINT ["java", "-XX:+UseZGC", "-XX:+ZGenerational", "-Djdk.tracePinnedThreads=short", "-jar", "/app/c2-core.jar"]
