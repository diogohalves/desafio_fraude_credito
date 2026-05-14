FROM apache/airflow:2.10.4

USER root

RUN apt-get update && \
    apt-get install -y openjdk-17-jdk procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$PATH:$JAVA_HOME/bin

# Cria as pastas do pipeline e garante permissão para o usuário airflow
RUN mkdir -p /opt/airflow/data/raw \
             /opt/airflow/data/bronze \
             /opt/airflow/data/silver \
             /opt/airflow/data/gold \
             /opt/airflow/output \
    && chown -R airflow:root /opt/airflow/data \
    && chown -R airflow:root /opt/airflow/output

    
USER airflow

RUN pip install --no-cache-dir pyspark==3.5.0