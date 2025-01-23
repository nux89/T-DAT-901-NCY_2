from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, avg
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Log the start of the Spark job
logger.info("Starting Spark job for Kafka data processing.")

# Create Spark session with Kafka support
spark = SparkSession.builder \
    .appName("CryptoDataProcessing") \
    .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoints") \
    .getOrCreate()

# Read data from Kafka
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "default_topic") \
    .load()

# Log the schema of the Kafka DataFrame
def log_kafka_schema(df):
    logger.info("Kafka DataFrame Schema:")
    df.printSchema()

log_kafka_schema(kafka_df)

# Convert Kafka data to String
value_df = kafka_df.selectExpr("CAST(value AS STRING)")

# Log the first few rows of the DataFrame to verify data
query = value_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

query.awaitTermination(10)  # Run the query for 10 seconds to check the output
query.stop()

# Process data and calculate moving average
processed_df = value_df \
    .selectExpr("split(value, ',')[0] as crypto", "CAST(split(value, ',')[1] AS DOUBLE) as price")

moving_avg_df = processed_df \
    .groupBy(window(col("timestamp"), "2 minutes"), col("crypto")) \
    .agg(avg("price").alias("moving_avg"))

# Write data to partitioned Parquet files
query = moving_avg_df \
    .writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "/path/to/output") \
    .partitionBy("crypto") \
    .start()

query.awaitTermination()

# Stop Spark session
spark.stop()
