# Image Spark du projet : Python 3.11 + Java 17 + PySpark 3.5.3 + bibliothèques du projet.
# La même image sert au master, au worker et aux programmes de streaming.
FROM python:3.11-slim-bookworm

# Java 17 : Spark tourne sur la machine virtuelle Java.
# procps : Spark utilise la commande « ps ». curl : utilisé par le test de santé.
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Bibliothèques Python (dont PySpark, qui contient toute la distribution Spark)
COPY requirements-spark.txt /tmp/requirements-spark.txt
RUN pip install --no-cache-dir -r /tmp/requirements-spark.txt

# Spark est installé dans le dossier de PySpark : on l'indique et on rend ses scripts exécutables.
ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV PYSPARK_PYTHON=python3
RUN chmod +x ${SPARK_HOME}/bin/*

# Le projet sera monté ici (voir docker-compose.yml)
WORKDIR /app