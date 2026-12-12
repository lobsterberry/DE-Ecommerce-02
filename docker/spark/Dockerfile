FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu

USER root

# Bake matched JDBC & Hadoop S3A JARs directly into Spark jars directory
# Spark 3.5.5 bundles Hadoop 3.3.4 -> pair with hadoop-aws 3.3.4 & aws-java-sdk-bundle 1.12.262
ARG POSTGRES_JDBC_VERSION=42.7.5
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262
ARG ICEBERG_VERSION=1.6.1

RUN set -eux; \
    curl -fsSL "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
        -o "/opt/spark/jars/postgresql-${POSTGRES_JDBC_VERSION}.jar"; \
    curl -fsSL "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
        -o "/opt/spark/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar"; \
    curl -fsSL "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
        -o "/opt/spark/jars/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar"; \
    curl -fsSL "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
        -o "/opt/spark/jars/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar"; \
    chmod 644 /opt/spark/jars/*.jar; \
    mkdir -p /app /tmp/s3a; \
    chown -R spark:spark /app /tmp/s3a

WORKDIR /app
ENV PYTHONPATH=/app \
    PYSPARK_PYTHON=python3 \
    HOME=/tmp

USER spark

ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[*]", "/app/src/1_extract_to_landing.py"]
