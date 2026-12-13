# The lab broker: Apache Kafka plus the Prometheus JMX exporter as a Java agent.
FROM apache/kafka:4.4.0
# jmx_prometheus_javaagent 1.0.1 from Maven Central; the build fails if the bytes differ from this digest.
# --chmod also sets the mode of the new /opt/jmx directory, so it needs the execute bit for the broker user to enter it.
ADD --checksum=sha256:7d61f737fd661610ccc14aea79764faa1ea94a340cbc8f0029b3d2edea3d80c1 --chmod=755 \
    https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/1.0.1/jmx_prometheus_javaagent-1.0.1.jar \
    /opt/jmx/jmx_prometheus_javaagent.jar
COPY --chmod=644 kafka-jmx.yml /opt/jmx/kafka-jmx.yml

# The agent must start in the broker JVM only. Putting it in KAFKA_OPTS would also start it in the storage-format step
# and in every kafka-*.sh run through docker exec (healthchecks included); they would fight for the port, and the
# exporter exits the JVM when it cannot bind. So it is added on the line that launches the server.
USER root
RUN sed -i 's|^exec /opt/kafka/bin/kafka-server-start.sh|KAFKA_OPTS="${KAFKA_OPTS-} -javaagent:/opt/jmx/jmx_prometheus_javaagent.jar=7071:/opt/jmx/kafka-jmx.yml" exec /opt/kafka/bin/kafka-server-start.sh|' /etc/kafka/docker/launch \
    && grep -q 'javaagent:/opt/jmx' /etc/kafka/docker/launch
USER appuser
