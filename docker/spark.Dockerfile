# Spark image with every jar baked in at build time.
#
# The alternative — --packages at submit time — re-resolves from Maven on
# every single job launch, which is both slow and a hard dependency on the
# network being up. Baking them in is what makes `make stream` start in
# seconds and work offline.
ARG SPARK_VERSION=3.5.9
FROM apache/spark:${SPARK_VERSION}-scala2.12-java17-python3-ubuntu

ARG SPARK_VERSION=3.5.9
ARG SCALA_VERSION=2.12
ARG ICEBERG_VERSION=1.11.0
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1
ARG OPENLINEAGE_VERSION=1.52.0

USER root
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates procps \
 && rm -rf /var/lib/apt/lists/*

# ── jars ────────────────────────────────────────────────────────────────
ARG MVN=https://repo1.maven.org/maven2
RUN set -eux; cd /opt/spark/jars; \
    for u in \
      "${MVN}/org/apache/iceberg/iceberg-spark-runtime-3.5_${SCALA_VERSION}/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_${SCALA_VERSION}-${ICEBERG_VERSION}.jar" \
      "${MVN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
      "${MVN}/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar" \
      "${MVN}/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar" \
      "${MVN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
      "${MVN}/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar" \
      "${MVN}/io/openlineage/openlineage-spark_${SCALA_VERSION}/${OPENLINEAGE_VERSION}/openlineage-spark_${SCALA_VERSION}-${OPENLINEAGE_VERSION}.jar" \
    ; do echo "fetching $(basename "$u")"; curl -fsSL -O "$u"; done; \
    ls -la /opt/spark/jars | grep -Ei 'iceberg|kafka|pool2|openlineage'

# ── python deps ─────────────────────────────────────────────────────────
COPY requirements/spark.txt /tmp/requirements-spark.txt
RUN pip install --no-cache-dir -r /tmp/requirements-spark.txt

RUN mkdir -p /opt/checkpoints /tmp/spark-local /opt/gtfs_cache \
 && chmod -R 777 /opt/checkpoints /tmp/spark-local /opt/gtfs_cache

# pyspark ships inside the Spark distribution rather than as a pip
# package in this image, so plain `python3 -m pytest` cannot import it
# unless the distribution's python dirs are on the path. Without this the
# Spark-dependent tests silently skip instead of failing.
ENV PYTHONPATH=/opt/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
WORKDIR /opt/app
USER spark
