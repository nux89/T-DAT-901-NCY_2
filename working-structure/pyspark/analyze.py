from pyspark.sql import SparkSession
from pyspark.sql.functions import avg

spark = SparkSession.builder.appName("CryptoAnalysis").getOrCreate()

df = spark.read.parquet("/data/crypto.parquet")

df = df.withColumn("moving_avg", avg("last").over(Window.rowsBetween(-3, 0)))

df.show()

df.write.format("influx").option("url", "http://influxdb:8086").save()
