FROM apache/flink:2.2.1-java17
# Lets Flink read and write Kafka. The version must match Flink's.
RUN curl -fL --retry 5 --output-dir /opt/flink/lib -O \
  https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.0.0-2.2/flink-sql-connector-kafka-5.0.0-2.2.jar
