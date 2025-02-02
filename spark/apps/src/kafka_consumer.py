from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, explode
from pyspark.sql.types import *
import os

class KafkaProcessor:
    def __init__(self):
        self.spark = self._create_spark_session()
        self.schema = self._create_schema()

    def _create_spark_session(self):
        return SparkSession.builder \
            .appName("KafkaParquetWriter") \
            .config("spark.driver.extraClassPath", "/opt/bitnami/spark/jars/*") \
            .config("spark.executor.extraClassPath", "/opt/bitnami/spark/jars/*") \
            .config("spark.sql.streaming.checkpointLocation", "/opt/bitnami/spark/data/checkpoints") \
            .config("spark.executor.memory", "1g") \
            .config("spark.driver.memory", "1g") \
            .getOrCreate()

    def _create_schema(self):
        return ArrayType(StructType([
            StructField("instType", StringType(), True),
            StructField("instId", StringType(), True),
            StructField("last", DoubleType(), True),
            StructField("lastSz", DoubleType(), True),
            StructField("askPx", DoubleType(), True),
            StructField("askSz", DoubleType(), True),
            StructField("bidPx", DoubleType(), True),
            StructField("bidSz", DoubleType(), True),
            StructField("open24h", DoubleType(), True),
            StructField("high24h", DoubleType(), True),
            StructField("low24h", DoubleType(), True),
            StructField("volCcy24h", DoubleType(), True),
            StructField("vol24h", DoubleType(), True),
            StructField("ts", StringType(), True),
            StructField("sodUtc0", DoubleType(), True),
            StructField("sodUtc8", DoubleType(), True)
        ]))

    def process_stream(self):
        try:
            print("Starting Kafka stream processing...")
            checkpoint_location = os.environ.get('SPARK_CHECKPOINT_DIR', '/opt/bitnami/spark/data/checkpoints/default')

            # Création du DataFrame streaming depuis Kafka
            df = self.spark \
                .readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", "kafka:9092") \
                .option("subscribe", "currencies") \
                .option("startingOffsets", "earliest") \
                .option("kafka.security.protocol", "PLAINTEXT") \
                .option("failOnDataLoss", "false") \
                .load()

            # Parsing et transformation des données
            parsed_df = df.select(
                explode(from_json(col("value").cast("string"), self.schema)).alias("data")
            ).select("data.*")

            # Conversion du timestamp
            parsed_df = parsed_df.withColumn("ts", col("ts").cast(TimestampType()))

            # Monitoring du flux de données
            monitoring_query = parsed_df.writeStream \
                .foreachBatch(lambda df, epochId: print(f"Processing batch {epochId}, records count: {df.count()}")) \
                .start()

            # Écriture des données partitionnées
            storage_query = parsed_df \
                .writeStream \
                .format("parquet") \
                .option("path", "/opt/bitnami/spark/data/currencies") \
                .option("checkpointLocation", checkpoint_location) \
                .partitionBy("instId") \
                .trigger(processingTime="1 minute") \
                .start()

            # Attente de la terminaison des requêtes
            storage_query.awaitTermination()
            monitoring_query.awaitTermination()

        except Exception as e:
            print(f"Error in Kafka processing: {str(e)}")
            raise
        finally:
            self.spark.stop()

if __name__ == "__main__":
    processor = KafkaProcessor()
    processor.process_stream()
