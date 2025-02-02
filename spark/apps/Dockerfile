FROM bitnami/spark:latest

USER root

# Installation des dépendances système
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        python3-pip \
        netcat-openbsd \
        wget \
        ca-certificates && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Téléchargement des dépendances Spark-Kafka
RUN cd /opt/bitnami/spark/jars && \
    wget https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.2.0/spark-sql-kafka-0-10_2.12-3.2.0.jar && \
    wget https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/2.8.0/kafka-clients-2.8.0.jar && \
    wget https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.9.0/commons-pool2-2.9.0.jar && \
    wget https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.2.0/spark-token-provider-kafka-0-10_2.12-3.2.0.jar

# Installation des dépendances Python
RUN pip3 install --no-cache-dir \
    pyspark==3.2.0 \
    pandas \
    pyarrow

# Copie des fichiers de l'application
COPY ./src /opt/bitnami/spark/apps/src
COPY ./main.py /opt/bitnami/spark/apps/main.py

# Configuration de l'environnement
ENV SPARK_MASTER_HOST=spark-master \
    SPARK_MASTER_PORT=7077 \
    SPARK_MASTER_WEBUI_PORT=8080 \
    PYTHONPATH=/opt/bitnami/spark/apps/src

# Exposition des ports
EXPOSE 7077 8080

# Retour à l'utilisateur non-root
USER 1001

# Commande par défaut
CMD ["/opt/bitnami/spark/bin/spark-submit", "/opt/bitnami/spark/apps/main.py"]
