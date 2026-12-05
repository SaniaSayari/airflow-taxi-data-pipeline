import sys
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, unix_timestamp, when, lit

# Receive processing month
month = sys.argv[1]

# Calculate month boundaries
start_date = datetime.strptime(month, "%Y-%m")

if start_date.month == 12:
    end_date = start_date.replace(
        year=start_date.year + 1,
        month=1
    )
else:
    end_date = start_date.replace(
        month=start_date.month + 1
    )

start_date = start_date.strftime("%Y-%m-%d")
end_date = end_date.strftime("%Y-%m-%d")

# Define paths
raw_path = f"/opt/project/data/raw/yellow_tripdata_{month}.parquet"
processed_path = f"/opt/project/data/processed/yellow_tripdata_{month}"
rejected_path = f"/opt/project/data/rejected/yellow_tripdata_{month}"

# Create Spark Session
spark = SparkSession.builder \
    .appName("TaxiDataCleaning") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Read raw data
df = spark.read.parquet(raw_path)

total_count = df.count()

# Calculate trip duration
df = df.withColumn(
    "trip_duration_minutes",
    (
        unix_timestamp(col("tpep_dropoff_datetime")) -
        unix_timestamp(col("tpep_pickup_datetime"))
    ) / 60
)

# Define rejection reasons
df = df.withColumn(
    "rejection_reason",

    when(
        col("tpep_pickup_datetime").isNull(),
        "missing_pickup_datetime"
    )

    .when(
        col("tpep_dropoff_datetime").isNull(),
        "missing_dropoff_datetime"
    )

    .when(
        (col("tpep_pickup_datetime").cast("date") <
         lit(start_date).cast("date")) |
        (col("tpep_pickup_datetime").cast("date") >=
         lit(end_date).cast("date")),
        "outside_selected_month"
    )

    .when(
        col("trip_duration_minutes") <= 0,
        "invalid_trip_duration"
    )
)

# Separate valid and rejected records
valid_df = df.filter(
    col("rejection_reason").isNull()
).drop("rejection_reason")

rejected_df = df.filter(
    col("rejection_reason").isNotNull()
)

# Count records
valid_count = valid_df.count()
rejected_count = rejected_df.count()

# Save outputs
valid_df.write.mode("overwrite").parquet(processed_path)

rejected_df.write.mode("overwrite").parquet(rejected_path)

# Read saved outputs
saved_valid = spark.read.parquet(processed_path)
saved_rejected = spark.read.parquet(rejected_path)

# Verify record counts
assert total_count == valid_count + rejected_count
assert saved_valid.count() == valid_count
assert saved_rejected.count() == rejected_count

# Cleaning report
print("\n========== DATA CLEANING REPORT ==========")
print(f"Processing month: {month}")
print(f"Start date:       {start_date}")
print(f"End date:         {end_date}")
print(f"Total records:    {total_count:,}")
print(f"Valid records:    {valid_count:,}")
print(f"Rejected records: {rejected_count:,}")
print("==========================================")

# Rejection reasons
print("\n========== REJECTION REASONS ==========")

rejected_df.groupBy("rejection_reason") \
    .count() \
    .orderBy("rejection_reason") \
    .show(truncate=False)

# Valid data preview
print("\n========== VALID DATA PREVIEW ==========")

saved_valid.select(
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_duration_minutes"
).show(5, truncate=False)

# Rejected data preview
print("\n========== REJECTED DATA PREVIEW ==========")

saved_rejected.select(
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_duration_minutes",
    "rejection_reason"
).show(5, truncate=False)

print("\n========== CLEANING COMPLETED SUCCESSFULLY ==========")

spark.stop()