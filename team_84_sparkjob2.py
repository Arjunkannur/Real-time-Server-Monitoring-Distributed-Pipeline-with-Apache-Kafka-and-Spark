from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, max as spark_max, when, date_format, to_timestamp, round as spark_round, min as spark_min
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Replace with your team number and thresholds
TEAM_NO = "84"
NET_IN_THRESHOLD = 5987.48  # Update with your threshold
DISK_IO_THRESHOLD = 1149.48  # Update with your threshold

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("Network_Disk_Analysis") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Read Network data
net_df = spark.read.csv("net_data.csv", header=True, inferSchema=True)
net_df = net_df.withColumn("timestamp", to_timestamp(col("ts"), "HH:mm:ss"))

# Read Disk data
disk_df = spark.read.csv("disk_data.csv", header=True, inferSchema=True)
disk_df = disk_df.withColumn("timestamp", to_timestamp(col("ts"), "HH:mm:ss"))

# Join Network and Disk data
combined_df = net_df.alias("net").join(
    disk_df.alias("disk"),
    (col("net.server_id") == col("disk.server_id")) & 
    (col("net.timestamp") == col("disk.timestamp")),
    "inner"
).select(
    col("net.timestamp").alias("timestamp"),
    col("net.server_id").alias("server_id"),
    col("net.net_in").alias("net_in"),
    col("disk.disk_io").alias("disk_io")
)

# Get the minimum timestamp per server
min_ts_per_server = combined_df.groupBy("server_id").agg(
    spark_min("timestamp").alias("first_timestamp")
)

# Apply sliding window aggregation
# Window: 30 seconds, Slide: 10 seconds
windowed_df = combined_df.groupBy(
    col("server_id"),
    window(col("timestamp"), "30 seconds", "10 seconds")
).agg(
    spark_max("net_in").alias("max_net_in"),
    spark_max("disk_io").alias("max_disk_io")
)

# Join with first timestamp
windowed_df = windowed_df.join(min_ts_per_server, "server_id")

# KEY FIX: Remove windows that start before the first data point
windowed_df = windowed_df.filter(
    col("window.start") >= col("first_timestamp")
).drop("first_timestamp")

# Round to 2 decimal places
windowed_df = windowed_df.withColumn("max_net_in", spark_round(col("max_net_in"), 2))
windowed_df = windowed_df.withColumn("max_disk_io", spark_round(col("max_disk_io"), 2))

# Format window timestamps
windowed_df = windowed_df.withColumn("window_start", date_format(col("window.start"), "HH:mm:ss"))
windowed_df = windowed_df.withColumn("window_end", date_format(col("window.end"), "HH:mm:ss"))

# Apply alerting logic
alert_df = windowed_df.withColumn(
    "alert",
    when(
        (col("max_net_in") > NET_IN_THRESHOLD) & (col("max_disk_io") > DISK_IO_THRESHOLD),
        "Network flood + Disk thrash suspected"
    ).when(
        (col("max_net_in") > NET_IN_THRESHOLD) & (col("max_disk_io") <= DISK_IO_THRESHOLD),
        "Possible DDoS"
    ).when(
        (col("max_disk_io") > DISK_IO_THRESHOLD) & (col("max_net_in") <= NET_IN_THRESHOLD),
        "Disk thrash suspected"
    ).otherwise("")
)

# Select final columns
result_df = alert_df.select(
    "server_id",
    "window_start",
    "window_end",
    "max_net_in",
    "max_disk_io",
    "alert"
).orderBy("server_id", "window_start")

# Save to CSV
output_file = f"team_{TEAM_NO}_NET_DISK.csv"
result_df.coalesce(1).write.mode("overwrite").csv(output_file, header=True)

print(f"Spark Job 2 completed! Output saved to {output_file}")
print(f"Total records: {result_df.count()}")
result_df.show(20, truncate=False)

spark.stop()