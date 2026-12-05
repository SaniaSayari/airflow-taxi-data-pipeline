from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("InspectTaxiData") \
    .getOrCreate()

df = spark.read.parquet(
    "/opt/project/data/raw/yellow_tripdata_2025-01.parquet"
)

df.printSchema()

print("Total rows:", df.count())

df.show(5, truncate=False)

spark.stop()