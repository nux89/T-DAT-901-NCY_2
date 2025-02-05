import os
from pyspark.sql.functions import lit

from src.launch.common.utils import get_dht, parse_kafka_df
from src.launch.currencies.LaunchCurrenciesConfig import RawCurrenciesConfig as config
from src.install.currencies.schema.input.schema import input_schema


class CurrenciesRawDataPreprocess:
    def __init__(self, spark):
        self.spark = spark
        self.raw_stream = self.read_from_kafka()

    def start(self):
        self.raw_stream.writeStream \
            .outputMode("append") \
            .format("parquet") \
            .option("path", config.absolute_output_path) \
            .option("checkpointLocation", "/opt/bitnami/spark/spark/data/checkpoints") \
            .start() \
            .awaitTermination()

    def read_from_kafka(self):
        return self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"]) \
            .option("subscribe", "default_topic") \
            .option("startingOffsets", "earliest") \
            .load()


def transform(self, input_df, epoch_id):
    print(f"➡️ Batch {epoch_id} reçu, transformation en cours...")
    
    try:
        print(f"🔍 Données brutes Kafka : {input_df.show(5, truncate=False)}")
        parsed_df = parse_kafka_df(input_df, input_schema)
        print(f"✅ Données après parsing : {parsed_df.show(5, truncate=False)}")
        
        parsed_df = parsed_df.na.drop()
        parsed_df = parsed_df.withColumn("part_dht", lit(str(get_dht())))
        
        print("📝 Écriture des données en Parquet...")
        parsed_df.write.mode("append").parquet(config.absolute_output_path)
        print("✅ Écriture terminée.")
        
    except Exception as e:
        print(f"❌ Erreur dans transform(): {e}")
