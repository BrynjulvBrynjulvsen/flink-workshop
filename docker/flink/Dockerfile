FROM flink:1.20.3-scala_2.12-java17
ARG KAFKA_CONNECTOR_VERSION=3.4.0-1.20
# The SQL distribution includes the connector's Kafka dependencies.
RUN wget -q https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar \
    -O /opt/flink/lib/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar
