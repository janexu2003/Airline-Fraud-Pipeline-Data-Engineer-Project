# Flink 1.20 + the Kafka SQL connector.
# The connector is not part of the Flink distribution, so we add its "fat" SQL jar to lib/.
# Flink 1.20 is also the version line used by Amazon Managed Service for Apache Flink (Step 8).
FROM flink:1.20

ARG KAFKA_CONNECTOR_VERSION=3.4.0-1.20
ADD --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar \
    /opt/flink/lib/

# Step 6: S3 support. Flink ships the S3 filesystem as an optional PLUGIN in /opt/flink/opt;
# copying it into its own folder under /opt/flink/plugins enables s3:// and s3a:// paths.
RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop \
 && cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/
