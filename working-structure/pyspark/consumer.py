from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp, expr
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
import os

def create_spark_session():
    return SparkSession.builder \
        .appName("CryptoStreamingConsumer") \
        .config("spark.streaming.stopGracefullyOnShutdown", "true") \
        .config("spark.sql.streaming.checkpointLocation", "/checkpoint") \
        .getOrCreate()

def create_input_schema():
    return StructType([
        StructField("instrument_id", StringType(), True),
        StructField("last", StringType(), True),
        StructField("high_24h", StringType(), True),
        StructField("low_24h", StringType(), True),
        StructField("volume_24h", StringType(), True)
    ])

def create_output_schema():
    return StructType([
        StructField("CurrencyName", StringType(), True),
        StructField("ExchangeName", StringType(), True),
        StructField("Volume24H", DoubleType(), True),
        StructField("Price", DoubleType(), True),
        StructField("TimeStamp", LongType(), True)
    ])

def transform_data(df):
    return df.select(
        expr("split(instrument_id, '-')[0] as CurrencyName"),
        expr("'OKX' as ExchangeName"),
        col("volume_24h").cast("double").alias("Volume24H"),
        col("last").cast("double").alias("Price"),
        current_timestamp().cast("long").alias("TimeStamp")
    )

def write_batch(batch_df, batch_id):
    # Génère un nom de fichier unique pour chaque batch
    timestamp = batch_id
    path = f"/data/crypto_{timestamp}.parquet"
    
    # Écriture du batch
    batch_df.write.mode("overwrite").parquet(path)
    
    # Log pour le suivi
    print(f"Batch {batch_id} written to {path}")

def main():
    # Création de la session Spark
    spark = create_spark_session()
    
    # Définition des schémas
    input_schema = create_input_schema()
    
    # Lecture du stream Kafka
    kafka_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "crypto_prices") \
        .option("startingOffsets", "latest") \
        .load()
    
    # Parsing et transformation des données
    value_df = kafka_df.select(
        from_json(col("value").cast("string"), input_schema).alias("data")
    ).select("data.*")
    
    # Application des transformations
    transformed_df = transform_data(value_df)
    
    # Configuration du streaming write
    stream_query = transformed_df \
        .writeStream \
        .foreachBatch(write_batch) \
        .trigger(processingTime='1 minute') \
        .start()
    
    # Attente de la terminaison
    stream_query.awaitTermination()

if __name__ == "__main__":
    main()