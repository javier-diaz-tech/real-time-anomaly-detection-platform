FROM flink:2.3.0-scala_2.12

ARG KAFKA_CONNECTOR_VERSION=4.0.0-2.0

RUN wget -P /opt/flink/lib \
https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar