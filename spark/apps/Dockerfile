FROM bitnami/spark:3.4.1

USER root

# Installation des dépendances système
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        python3-pip \
        python3-dev \
        build-essential \
        netcat-openbsd \
        wget \
        ca-certificates && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Configuration de Python
ENV PYTHONPATH="${PYTHONPATH}:/opt/bitnami/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/bitnami/spark/python/"

# Téléchargement des dépendances Spark-Kafka
RUN cd /opt/bitnami/spark/jars && \
    wget https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.2.0/spark-sql-kafka-0-10_2.12-3.2.0.jar && \
    wget https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/2.8.0/kafka-clients-2.8.0.jar && \
    wget https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.9.0/commons-pool2-2.9.0.jar && \
    wget https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.2.0/spark-token-provider-kafka-0-10_2.12-3.2.0.jar

WORKDIR /opt/bitnami/spark/apps

# Copie des fichiers nécessaires
COPY requirements.txt .
COPY src/ .

# Installation des dépendances Python
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir wheel setuptools && \
    pip install --no-cache-dir -r requirements.txt

# Configuration de l'environnement
ENV SPARK_MASTER_HOST=spark-master \
    SPARK_MASTER_PORT=7077 \
    SPARK_MASTER_WEBUI_PORT=8080 \
    PYTHONPATH="/opt/bitnami/spark/apps:${PYTHONPATH}"

# Exposition des ports
EXPOSE 7077 8080

# Retour à l'utilisateur non-root
USER 1001

# Commande par défaut
CMD ["python", "main.py"]

# Copie des scripts Python
COPY src/ /opt/bitnami/spark/apps/src/

# Script d'entrée
COPY entrypoint.sh /opt/bitnami/spark/apps/
RUN chmod +x /opt/bitnami/spark/apps/entrypoint.sh

ENTRYPOINT ["/opt/bitnami/spark/apps/entrypoint.sh"]
