import sys
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit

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

# Define input path and target table
processed_path = f"/opt/project/data/processed/yellow_tripdata_{month}"

table_name = "local.taxi.trips"

# Create Spark Session
spark = SparkSession.builder \
    .appName("TaxiIcebergLoader") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Read cleaned data
df = spark.read.parquet(processed_path)

# Define selected month condition
month_filter = (
    (col("tpep_pickup_datetime") >=
     lit(start_date).cast("timestamp_ntz")) &
    (col("tpep_pickup_datetime") <
     lit(end_date).cast("timestamp_ntz"))
)

# Validate input records
input_count = df.count()

assert df.filter(month_filter).count() == input_count

# Create namespace
spark.sql("CREATE NAMESPACE IF NOT EXISTS local.taxi")

# Create temporary view
df.createOrReplaceTempView("valid_trips")

# Create monthly partitioned Iceberg table
spark.sql("""
    CREATE TABLE IF NOT EXISTS local.taxi.trips
    USING iceberg
    PARTITIONED BY (months(tpep_pickup_datetime))
    AS SELECT * FROM valid_trips WHERE 1 = 0
""")

# Read Iceberg table metadata
iceberg_table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
    spark._jsparkSession,
    table_name
)

# Ensure monthly partitioning
if iceberg_table.spec().isUnpartitioned():

    spark.sql("""
        ALTER TABLE local.taxi.trips
        ADD PARTITION FIELD months(tpep_pickup_datetime)
    """)

    print("Monthly partitioning added.")

else:

    print("Table is already partitioned.")

# Schema alignment
target_columns = spark.table(table_name).columns

extra_columns = [
    column for column in df.columns
    if column not in target_columns
]

missing_columns = [
    column for column in target_columns
    if column not in df.columns
]

print("\n========== SCHEMA VALIDATION ==========")
print(f"Extra columns:   {extra_columns}")
print(f"Missing columns: {missing_columns}")

# Reject unexpected missing columns
if missing_columns:
    raise ValueError(
        f"Required columns are missing: {missing_columns}"
    )

# Select only target table columns
df = df.select(*target_columns)

print("Input columns aligned with Iceberg table.")
print("=======================================")

# Count records before overwrite
before_count = spark.table(table_name) \
    .filter(month_filter) \
    .count()

other_months_before = spark.table(table_name) \
    .filter(~month_filter) \
    .count()

# Overwrite only the selected month
df.writeTo(table_name).overwrite(month_filter)

# Verify stored records
after_count = spark.table(table_name) \
    .filter(month_filter) \
    .count()

other_months_after = spark.table(table_name) \
    .filter(~month_filter) \
    .count()

total_count = spark.table(table_name).count()

# Validate overwrite results
assert after_count == input_count
assert other_months_before == other_months_after

# Load report
print("\n========== ICEBERG LOAD REPORT ==========")

print(f"Processing month:       {month}")
print(f"Table:                  {table_name}")
print(f"Input records:          {input_count:,}")
print(f"Records before:         {before_count:,}")
print(f"Records after:          {after_count:,}")
print(f"Other months before:    {other_months_before:,}")
print(f"Other months after:     {other_months_after:,}")
print(f"Total table records:    {total_count:,}")

print("Record count validation: PASSED")

print("=========================================")

spark.stop()