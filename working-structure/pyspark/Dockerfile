FROM bitnami/spark:latest

# Installation des dépendances système
USER root
RUN apt-get update && apt-get install -y curl && rm -rf /var/lib/apt/lists/*

# Installation des dépendances Python
RUN pip install pyspark confluent_kafka

# Téléchargement du connecteur Spark-Kafka
RUN mkdir -p /opt/spark/jars && \
    curl -o /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.0.jar https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.jar && \
    curl -o /opt/spark/jars/kafka-clients-3.5.0.jar https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.5.0/kafka-clients-3.5.0.jar

# Définition des variables d'environnement
ENV SPARK_MASTER "local[*]"

# Copie du script PySpark dans le container
WORKDIR /app
COPY consumer.py /app/

# Commande d'exécution du script
CMD ["spark-submit", "--master", "local[*]", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0", "/app/consumer.py"]