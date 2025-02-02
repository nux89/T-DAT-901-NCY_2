from pyspark.sql import SparkSession

# Créez la session Spark
spark = SparkSession.builder.appName("MySparkJob").getOrCreate()

# Exemple d'un traitement simple
data = [("Alice", 1), ("Bob", 2), ("Cathy", 3)]
df = spark.createDataFrame(data, ["Name", "Value"])
df.show()

# Terminer la session
spark.stop()
