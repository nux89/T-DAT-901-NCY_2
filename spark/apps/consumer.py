from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, DoubleType
import os
import requests
import json
import logging
from pyspark.sql.utils import AnalysisException





# Configuration
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "default_topic")
SPARK_MASTER = os.getenv("SPARK_MASTER", "spark://spark-master:7077")

INFLUXDB_URL = os.getenv("INFLUXDB_URL", "http://influxdb:8086")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET", "crypto_data")
INFLUXDB_ORG = os.getenv("INFLUXDB_ORG", "your_org")
INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN", "your_influxdb_token")

# Configuration du logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Fonction pour écrire dans InfluxDB via HTTP
def write_to_influxdb(data):
    headers = {
        "Authorization": f"Token {INFLUXDB_TOKEN}",
        "Content-Type": "application/json"
    }
    
    # Structure des données pour InfluxDB
    json_body = {
        "measurement": "crypto_data",
        "tags": {
            "instType": data["instType"],
            "instId": data["instId"]
        },
        "fields": {
            "last": float(data["last"]),
            "askPx": float(data["askPx"]),
            "bidPx": float(data["bidPx"]),
            "vol24h": float(data["vol24h"]),
            "ts": data["ts"]
        }
    }
    
    response = requests.post(f"{INFLUXDB_URL}/api/v2/write", headers=headers, params={
        "org": INFLUXDB_ORG,
        "bucket": INFLUXDB_BUCKET,
    }, data=json.dumps(json_body))
    
    if response.status_code == 204:
        logger.info(f"Data for instId {data['instId']} written successfully")
    else:
        logger.error(f"Error writing data for instId {data['instId']}: {response.status_code}, {response.text}")

# Initialisation de la session Spark
spark = SparkSession.builder \
    .appName("KafkaSparkConsumer") \
    .master(SPARK_MASTER) \
    .config("spark.sql.streaming.schemaInference", "true") \
    .config("spark.jars", "/opt/spark/jars/vertx-kafka-client-3.5.4.jar,/opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.4.jar,/opt/spark/kafka-clients-3.5.2.jar") \
    .getOrCreate()


try:
    df_kafka = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()
except AnalysisException as e:
    logger.error(f"Kafka source read failed: {e}")

# Schéma des données Kafka
schema = StructType() \
    .add("instType", StringType()) \
    .add("instId", StringType()) \
    .add("last", StringType()) \
    .add("askPx", StringType()) \
    .add("bidPx", StringType()) \
    .add("vol24h", StringType()) \
    .add("ts", StringType())

# Lecture des messages depuis Kafka
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

# Transformation des données
df_parsed = df_kafka.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# Afficher en console (optionnel)
df_console = df_parsed.writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

# Stocker les données dans InfluxDB via HTTP
def write_row_to_influxdb(batch_df, batch_id):
    # Convertir les données en liste de dictionnaires
    rows = batch_df.collect()
    
    logger.info(f"Processing batch {batch_id} with {len(rows)} rows")
    
    for row in rows:
        data = row.asDict()
        logger.info(f"Sending data for instId {data['instId']} to InfluxDB")
        write_to_influxdb(data)

# Appliquer la fonction de stockage InfluxDB sur chaque micro-batch
df_parsed.writeStream \
    .outputMode("append") \
    .foreachBatch(write_row_to_influxdb) \
    .start()

df_console.awaitTermination()
