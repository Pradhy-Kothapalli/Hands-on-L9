from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Create a Spark session
spark = SparkSession.builder.appName("RideSharingAnalytics").getOrCreate()

# Define the schema for incoming JSON data
schema = StructType([
    StructField("trip_id", StringType(), True),
    StructField("driver_id", StringType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

# Read streaming data from socket
read_stream = spark.readStream.format("socket").option("host", "localhost").option("port", 9999).load()
# Parse JSON data into columns using the defined schema
parsed_stream = read_stream.withColumn("data", from_json(col("value"), schema)).select("data.*")

# Print parsed data to the CSV files
query = parsed_stream.writeStream.outputMode("append").format("csv").option("path", "output/rides").option("checkpointLocation", "output/task_1_checkpoint").trigger(processingTime='10 seconds').start()
query.awaitTermination()

