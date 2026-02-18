from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_date
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Define schema matching producer output
schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("batch_id", IntegerType(), True),
    StructField("user_id", IntegerType(), True),
    StructField("post_id", IntegerType(), True),
    StructField("title", StringType(), True),
    StructField("body", StringType(), True),
    StructField("title_length", IntegerType(), True),
    StructField("body_length", IntegerType(), True),
    StructField("source", StringType(), True)
])

print("="*60)
print("Kafka to Iceberg Streaming Job")
print("="*60)

# Create Spark session
print("\n1. Creating Spark session...")
spark = SparkSession.builder \
    .appName("KafkaToIceberg") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("✅ Spark session created")

# CONNECTION TO KAFKA - Read streaming data
print("\n2. Connecting to Kafka...")
kafka_df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "api_events") \  
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

print("✅ Connected to Kafka topic 'api_events'")

# Parse JSON from Kafka messages
print("\n3. Parsing JSON messages...")
parsed_df = kafka_df \
    .selectExpr("CAST(value AS STRING) as json_value") \
    .select(from_json(col("json_value"), schema).alias("data")) \
    .select("data.*")

# Add date partition column
enriched_df = parsed_df.withColumn("event_date", to_date(col("event_time")))

print("✅ Data schema:")
enriched_df.printSchema()

# CONNECTION TO NESSIE - Create database in Nessie catalog
print("\n4. Setting up Iceberg database and table...")
spark.sql("CREATE DATABASE IF NOT EXISTS nessie.streaming")  # ← Uses Nessie catalog

# CONNECTION TO ICEBERG - Create Iceberg table
spark.sql("""
    CREATE TABLE IF NOT EXISTS nessie.streaming.api_events (
        event_id STRING,
        event_time STRING,
        batch_id INT,
        user_id INT,
        post_id INT,
        title STRING,
        body STRING,
        title_length INT,
        body_length INT,
        source STRING,
        event_date DATE
    )
    USING iceberg                      
    PARTITIONED BY (event_date)
""")

print("✅ Database and table 'nessie.streaming.api_events' ready")

# Write streaming data to Iceberg table
print("\n5. Starting streaming write to Iceberg...")
print("   - Table: nessie.streaming.api_events")
print("   - Checkpoint: /tmp/checkpoints/api_events")
print("   - Trigger: Every 10 seconds")

query = enriched_df \
    .writeStream \
    .format("iceberg") \                                    
    .outputMode("append") \
    .trigger(processingTime="10 seconds") \
    .option("checkpointLocation", "/tmp/checkpoints/api_events") \
    .option("path", "nessie.streaming.api_events") \       
    .option("fanout-enabled", "true") \
    .start()

print("\n" + "="*60)
print("✅ Streaming query is now ACTIVE")
print("="*60)
print("\nMonitor progress: http://localhost:4040")
print("Press Ctrl+C to stop")
print("="*60 + "\n")

query.awaitTermination()