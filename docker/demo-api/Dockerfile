FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY flink-ai/pom.xml ./pom.xml
RUN mvn -q dependency:go-offline
COPY flink-ai/src ./src
RUN mvn -q package -DskipTests

FROM python:3.11-slim
RUN pip install --no-cache-dir kafka-python==2.0.2
WORKDIR /app
COPY docker/demo-api/*.py /app/
COPY --from=build /build/target/feedback.jar /app/feedback.jar
USER 65534:65534
CMD ["python", "-u", "server.py"]
