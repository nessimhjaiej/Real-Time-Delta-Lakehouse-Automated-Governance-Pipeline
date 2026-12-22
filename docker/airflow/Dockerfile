FROM apache/airflow:2.10.3-python3.12

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
# Spark downloads its jars (Delta, hadoop-aws, Kafka, OpenLineage) into ~/.ivy2 on
# first use. docker-compose mounts a volume here so they survive container
# recreation; the folder must exist in the image so the volume is writable.
RUN mkdir -p /home/airflow/.ivy2
RUN pip install --no-cache-dir \
    pyspark==3.5.0 \
    delta-spark==3.1.0 \
    "great-expectations>=1.7.0" \
    apache-airflow-providers-openlineage==2.8.0
