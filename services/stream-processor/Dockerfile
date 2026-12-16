FROM maven:3.9.9-eclipse-temurin-21 AS builder
WORKDIR /workspace
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -DskipTests package

FROM flink:1.20.0-java21
COPY --from=builder /workspace/target/stream-processor-*.jar /opt/flink/usrlib/aegisc2-stream-processor.jar
