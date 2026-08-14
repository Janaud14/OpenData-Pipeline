from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("OpenDataPipeline") \
    .master("local[*]") \
    .getOrCreate()

print("Spark version:", spark.version)
print("Spark démarre correctement ✓")

spark.stop()