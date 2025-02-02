from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp
import pymongo
from pymongo import MongoClient
import time
import os

class TimeSeriesProcessor:
    def __init__(self):
        # Récupération de la configuration Kafka depuis les variables d'environnement
        kafka_bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        
        self.spark = SparkSession.builder \
            .appName("TimeSeriesProcessor") \
            .config("spark.mongodb.output.uri", "mongodb://root:example@mongodb:27017/crypto?authSource=admin") \
            .config("spark.driver.memory", "4g") \
            .config("spark.executor.memory", "4g") \
            .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:3.0.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1") \
            .config("spark.kafka.bootstrap.servers", kafka_bootstrap_servers) \
            .getOrCreate()
        
        self.mongo_client = MongoClient("mongodb://root:example@mongodb:27017/")
        self.db = self.mongo_client.crypto

    def process_market_data(self):
        # Lecture des données du marché
        currencies_df = self.spark.read.parquet("/opt/bitnami/spark/data/currencies")
        
        # Conversion en format compatible avec MongoDB
        market_data = currencies_df.select(
            to_timestamp(col("ts")).alias("timestamp"),
            "instId",
            "last",
            "askPx",
            "bidPx",
            "vol24h",
            "volCcy24h"
        ).toPandas().to_dict('records')

        # Sauvegarde dans MongoDB
        self.db.market_data.insert_many(market_data)

    def process_technical_data(self, timeframes=["5m", "30m", "1h", "4h", "1d"]):
        for timeframe in timeframes:
            # Lecture des données techniques
            technical_path = f"/opt/bitnami/spark/data/analysis/technical_{timeframe}"
            candles_path = f"/opt/bitnami/spark/data/analysis/candles_{timeframe}"

            if os.path.exists(technical_path) and os.path.exists(candles_path):
                technical_df = self.spark.read.parquet(technical_path)
                candles_df = self.spark.read.parquet(candles_path)

                # Jointure des données techniques et des bougies
                combined_df = technical_df.join(
                    candles_df,
                    (technical_df.timestamp == candles_df.timestamp) & 
                    (technical_df.symbol == candles_df.symbol)
                )

                # Conversion en format compatible avec MongoDB
                technical_data = combined_df.toPandas().to_dict('records')

                # Sauvegarde dans MongoDB avec le timeframe comme collection
                self.db[f"technical_data_{timeframe}"].insert_many(technical_data)

    def run(self):
        while True:
            try:
                print("Processing market data...")
                self.process_market_data()

                print("Processing technical data...")
                self.process_technical_data()

                print("Waiting for next cycle...")
                time.sleep(60)  # Attente d'une minute avant le prochain cycle

            except Exception as e:
                print(f"Error in processing: {str(e)}")
                time.sleep(10)  # Attente courte en cas d'erreur

if __name__ == "__main__":
    processor = TimeSeriesProcessor()
    processor.run()
