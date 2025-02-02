FROM bitnami/spark:latest

USER root

# Installation de netcat-openbsd
RUN mkdir -p /var/lib/apt/lists/partial && \
    apt-get update && \
    apt-get install -y netcat-openbsd && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Installation des dépendances Python nécessaires
RUN pip install --no-cache-dir \
    pyspark \
    kafka-python \
    influxdb-client

# Copie des fichiers de l'application
COPY . /opt/bitnami/spark/apps/

# Configuration de Spark
ENV SPARK_MASTER_HOST=spark-master
ENV SPARK_MASTER_PORT=7077
ENV SPARK_MASTER_WEBUI_PORT=8080
ENV SPARK_MODE=master

EXPOSE 7077 8080

# Revenir à l'utilisateur non-root
USER 1001

# Utiliser le script de démarrage Bitnami
CMD ["/opt/bitnami/scripts/spark/run.sh"]