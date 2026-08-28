# Dagster on top of the Spark image so assets can spark-submit directly,
# instead of needing a second runtime that shells into another container
# for the Spark half and not the dbt half.
FROM transit-lakehouse/spark:3.5.9

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends docker.io \
 && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
      dagster==1.9.9 \
      dagster-webserver==1.9.9

ENV DAGSTER_HOME=/opt/dagster_home \
    PYTHONPATH=/opt/app
RUN mkdir -p /opt/dagster_home && chmod 777 /opt/dagster_home
WORKDIR /opt/app
