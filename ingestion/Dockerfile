ARG MAVEN_IMAGE=maven:3.9.11-eclipse-temurin-17
FROM ${MAVEN_IMAGE} AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN mvn -B -ntp verify

FROM apache/kafka:4.1.1
USER root
WORKDIR /app
COPY --from=build /build/target/collector.jar .
ENTRYPOINT ["java", "-jar", "/app/collector.jar"]
