FROM bitnami/spark:latest

WORKDIR /app

# Passer en root temporairement pour installer les dépendances
USER root

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Revenir à l’utilisateur non-root pour exécuter Spark
USER 1001

COPY . .

CMD ["spark-submit", "--master", "spark://spark-master:7077", "/app/consumer.py"]