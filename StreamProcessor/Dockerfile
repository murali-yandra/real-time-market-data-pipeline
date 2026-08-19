FROM maven:alpine AS maven_builder

WORKDIR /maven
COPY pom.xml .
RUN mvn dependency:copy-dependencies

FROM sbtscala/scala-sbt:eclipse-temurin-17.0.4_1.7.1_3.2.0 as sbt_builder

COPY build.sbt /sbt/build.sbt
ADD src /sbt/src/
ADD project /sbt/project/
WORKDIR /sbt
RUN sbt assembly

# gcr.io/spark-operator/spark:v3.0.0 was deleted from GCR - install Spark 3.0.3
# straight from the Apache archive instead, which never removes old releases.
FROM eclipse-temurin:11-jre-jammy

ARG SPARK_VERSION=3.0.3
ARG SPARK_HADOOP_VERSION=2.7
ENV SPARK_HOME=/opt/spark

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && curl -fsSL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${SPARK_HADOOP_VERSION}.tgz" -o /tmp/spark.tgz \
    && mkdir -p "${SPARK_HOME}" \
    && tar -xzf /tmp/spark.tgz -C "${SPARK_HOME}" --strip-components=1 \
    && rm /tmp/spark.tgz \
    && apt-get purge -y curl && apt-get autoremove -y && rm -rf /var/lib/apt/lists/*

ENV PATH="${SPARK_HOME}/bin:${PATH}"

WORKDIR /opt/spark/jars
COPY --from=maven_builder /maven/target/dependency/ .
COPY --from=sbt_builder /sbt/target/scala-2.12/streamprocessor-assembly-1.0.jar .

WORKDIR /opt/spark

# runs standalone (no spark-operator/K8s master needed) - suitable for the
# docker-compose demo. The K8s deployment path (terraform-k8s/streamprocessor.tf)
# submits this same jar via spark-operator's SparkApplication CRD instead.
CMD ["spark-submit", \
     "--class", "StreamProcessor", \
     "--master", "local[*]", \
     "--conf", "spark.driver.extraJavaOptions=-Dconfig.resource=local.conf", \
     "/opt/spark/jars/streamprocessor-assembly-1.0.jar"]
