# FROM apache/airflow:3.1.6
# USER root
# RUN apt-get update && apt-get install -y gcc python3-dev
# USER airflow
# RUN pip install --no-cache-dir apache-airflow-providers-apache-spark apache-airflow-providers-mongo pymongo

FROM apache/airflow:3.1.6

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    gcc \
    python3-dev && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
RUN pip install --no-cache-dir \
    apache-airflow-providers-apache-spark \
    apache-airflow-providers-mongo \
    pyspark \
    pymongo