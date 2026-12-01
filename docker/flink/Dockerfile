FROM flink:2.3.0-java17
ARG KAFKA_CONNECTOR_VERSION=5.1.0-2.3
# The SQL distribution includes the connector's Kafka dependencies.
RUN wget -q https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar \
    -O /opt/flink/lib/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar

# SQL model inference executes in TaskManagers through the OpenAI-compatible API.
RUN wget -q https://repo.maven.apache.org/maven2/org/apache/flink/flink-model-openai/2.3.0/flink-model-openai-2.3.0.jar \
    -O /opt/flink/lib/flink-model-openai-2.3.0.jar
