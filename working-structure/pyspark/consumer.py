from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import time

KAFKA_BROKER = "kafka:9092"
TOPIC = "crypto_prices"
PARQUET_PATH = "/data/parquet"

# Définition du schéma JSON reçu depuis Kafka
schema = StructType([
    StructField("CurrencyName", StringType(), True),
    StructField("ExchangeName", StringType(), True),
    StructField("Volume24H", DoubleType(), True),
    StructField("Price", DoubleType(), True),
    StructField("TimeStamp", TimestampType(), True)
])

# Initialisation de la session Spark avec Structured Streaming
spark = SparkSession.builder \
    .appName("KafkaCryptoStreaming") \
    .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoints") \
    .getOrCreate()

# Lecture du stream Kafka
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

# Désérialisation des données Kafka
json_stream = raw_stream.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# Conversion des types
parsed_stream = json_stream \
    .withColumn("Volume24H", col("Volume24H").cast(DoubleType())) \
    .withColumn("Price", col("Price").cast(DoubleType())) \
    .withColumn("TimeStamp", col("TimeStamp").cast(TimestampType()))

# Écriture continue en fichiers Parquet
query = parsed_stream.writeStream \
    .format("parquet") \
    .option("path", PARQUET_PATH) \
    .option("checkpointLocation", "/tmp/checkpoints") \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()