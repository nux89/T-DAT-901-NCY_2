from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from confluent_kafka import Consumer
import json

KAFKA_BROKER = "kafka:9092"
TOPIC = "crypto_prices"

consumer = Consumer({
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': 'crypto_group',
    'auto.offset.reset': 'earliest'
})

consumer.subscribe([TOPIC])

spark = SparkSession.builder.appName("KafkaCryptoConsumer").getOrCreate()
schema = "instrument_id STRING, last STRING, high_24h STRING, low_24h STRING, volume_24h STRING"

data = []
for _ in range(100):  # Consomme 100 messages
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    record = json.loads(msg.value().decode("utf-8"))
    data.append(record)

df = spark.createDataFrame(data, schema=schema)

df = df.withColumn("last", col("last").cast("double"))
df = df.withColumn("high_24h", col("high_24h").cast("double"))
df = df.withColumn("low_24h", col("low_24h").cast("double"))
df = df.withColumn("volume_24h", col("volume_24h").cast("double"))

df.write.parquet("/data/crypto.parquet", mode="overwrite")