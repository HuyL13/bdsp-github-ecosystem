# syntax=docker/dockerfile:1.7
# Spark 3.5 + Iceberg + S3 (MinIO) + Postgres JDBC, used for every Spark job of the project.
# Build:  docker build -t bdsp/spark:3.5.7-iceberg1.10.0 -f infra/spark/Dockerfile .
FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu

ARG ICEBERG_VERSION=1.10.0
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_V1_VERSION=1.12.262
ARG PG_JDBC_VERSION=42.7.7
ARG MAVEN=https://repo1.maven.org/maven2

USER root

# Iceberg runtime for Spark 3.5 + AWS SDK v2 bundle (S3FileIO for Iceberg tables)
ADD --chmod=644 ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar /opt/spark/jars/
# s3a:// filesystem (to read raw .json.gz files from MinIO); version must match Spark's Hadoop 3.3.4
ADD --chmod=644 ${MAVEN}/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_V1_VERSION}/aws-java-sdk-bundle-${AWS_SDK_V1_VERSION}.jar /opt/spark/jars/
# Iceberg JDBC catalog backend
ADD --chmod=644 ${MAVEN}/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar /opt/spark/jars/

# Shared session helper + jobs
#   infra/spark/jobs/  -> /opt/bdsp/jobs/        (platform smoke tests, Huy)
#   spark-jobs/        -> /opt/bdsp/spark-jobs/  (curate jobs of Hiếu, analytics jobs of Hoàng)
COPY infra/spark/lib/ /opt/bdsp/lib/
COPY infra/spark/jobs/ /opt/bdsp/jobs/
COPY spark-jobs/ /opt/bdsp/spark-jobs/

RUN cp /opt/bdsp/lib/bdsp_spark.py "$(python3 -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')/" \
 && chmod -R a+rX /opt/bdsp

USER spark
