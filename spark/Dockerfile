FROM bitnami/spark:latest

# Passer à l'utilisateur root pour avoir les permissions nécessaires
USER root

# Mettre à jour les dépôts, installer curl, pip et les dépendances Python
RUN apt-get update && apt-get install -y curl python3-pip \
    && pip install pyspark kafka-python influxdb-client requests \
    && apt-get clean

# Télécharger et installer le connecteur Kafka pour Spark et kafka-clients
RUN curl -L -o /opt/bitnami/spark/jars/spark-sql-kafka-0-10_2.12-3.1.1.jar https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.1.1/spark-sql-kafka-0-10_2.12-3.1.1.jar \
    && curl -L -o /opt/bitnami/spark/jars/kafka-clients-3.5.2.jar https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.5.2/kafka-clients-3.5.2.jar

# Créer un utilisateur non-root pour la sécurité
RUN useradd -m sparkuser

# Passer à l'utilisateur non-root
USER sparkuser

# Copier le script dans le conteneur
COPY ./apps/consumer.py /app/consumer.py

# Définir le dossier de travail
WORKDIR /app

# Exécuter le script avec Spark
CMD spark-submit --verbose --jars /opt/bitnami/spark/jars/spark-sql-kafka-0-10_2.12-3.1.1.jar,/opt/bitnami/spark/jars/kafka-clients-3.5.2.jar --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.1 /app/consumer.py
