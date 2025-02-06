import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

# Configuration des logs
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger("KafkaCryptoStreaming")

logger.info("Démarrage de l'application Spark...")

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("KafkaCryptoStreaming") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

logger.info("SparkSession initialisée.")

# Définition du schéma des données attendues
schema = StructType([
    StructField("CurrencyName", StringType(), True),
    StructField("ExchangeName", StringType(), True),
    StructField("Volume24H", StringType(), True),
    StructField("Price", StringType(), True),
    StructField("TimeStamp", StringType(), True)
])

logger.info("Schéma des données défini.")

# Lire les données de Kafka en streaming
logger.info("Connexion à Kafka...")
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "crypto_prices") \
    .option("startingOffsets", "latest") \
    .load()

logger.info("Flux Kafka initialisé avec succès.")

# Convertir les données Kafka (qui sont en JSON) en colonnes exploitables
logger.info("Conversion des données JSON Kafka en colonnes exploitables...")
df_parsed = df_kafka.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

logger.info("Données Kafka converties.")

# Convertir les types de données
logger.info("Conversion des types de données...")
df_cleaned = df_parsed \
    .withColumn("Volume24H", col("Volume24H").cast(DoubleType())) \
    .withColumn("Price", col("Price").cast(DoubleType())) \
    .withColumn("TimeStamp", col("TimeStamp").cast(LongType()))  # Timestamp en entier

logger.info("Types de données convertis avec succès.")

# Sauvegarder en Parquet en continu
logger.info("Démarrage de l'écriture en streaming vers Parquet...")
query = df_cleaned.writeStream \
    .format("parquet") \
    .option("checkpointLocation", "/data/checkpoint") \
    .option("path", "/opt/bitnami/spark/spark/data/currencies/raw/") \
    .outputMode("append") \
    .start()

logger.info("Écriture en Parquet démarrée. En attente de nouvelles données...")

query.awaitTermination()  # Garder le script en exécution continue
