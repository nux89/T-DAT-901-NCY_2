FROM bitnami/spark:latest

USER root

# Mise à jour et installation des dépendances système
RUN apt-get update && \
    apt-get install -y netcat-openbsd python3-pip && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Installation de pip et des dépendances
RUN pip3 install --upgrade pip && \
    pip3 install --no-cache-dir influxdb-client pyspark kafka-python

# Copier uniquement le code source
COPY ./src /opt/bitnami/spark/apps/src
COPY ./main.py /opt/bitnami/spark/apps/main.py

# Configuration de l'environnement Python et Spark
ENV SPARK_MASTER_HOST=spark-master
ENV SPARK_MASTER_PORT=7077
ENV SPARK_MASTER_WEBUI_PORT=8080
ENV SPARK_MODE=master
ENV PYTHONPATH=/opt/bitnami/spark/apps/src

EXPOSE 7077 8080

# Revenir à l'utilisateur non-root
USER 1001


# Lancer automatiquement le script main.py
CMD ["/opt/bitnami/spark/bin/spark-submit", "/opt/bitnami/spark/apps/main.py"]
