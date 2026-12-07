# Build stage
FROM gradle:9.9.3-jdk21 AS build
WORKDIR /workspace
COPY settings.gradle build.gradle gradle.properties ./
COPY src ./src
RUN gradle --no-daemon clean test jar

# Runtime stage
FROM eclipse-temurin:21-jre
WORKDIR /app
RUN useradd --system --uid 10001 --create-home axiom \
    && mkdir -p /app/data/input /app/data/output \
    && chown -R axiom:axiom /app
COPY --from=build --chown=axiom:axiom /workspace/build/libs/axiom-engine-0.1.0.jar /app/axiom-engine.jar
USER 10001:10001
ENV PORT=8080
EXPOSE 8080
VOLUME ["/app/data"]
ENTRYPOINT ["java", "-jar", "/app/axiom-engine.jar", "--http"]
