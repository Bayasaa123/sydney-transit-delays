from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

spark = (
    SparkSession.builder.appName("bus-stream-consumer")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# The shape of one event (same columns as your producer sends)
schema = StructType([
    StructField("feed_ts", LongType()),
    StructField("trip_id", StringType()),
    StructField("route_id", StringType()),
    StructField("start_date", StringType()),
    StructField("stop_sequence", IntegerType()),
    StructField("stop_id", StringType()),
    StructField("arrival_delay", IntegerType()),
    StructField("arrival_time", LongType()),
    StructField("stop_status", IntegerType()),
])

# 1. READ: Kafka as a never-ending table
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "bus-trip-updates")
    .option("startingOffsets", "earliest")
    .load()
)

# 2. TRANSFORM: bytes → JSON text → columns
events = (
    raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
    .select("e.*")
    .where(F.col("feed_ts").isNotNull())
)

# 3. WRITE: micro-batch бүрийг JSON файл болгон хадгална
query = (
    events.writeStream.format("json")
    .option("path", "landing/buses_stream")
    .option("checkpointLocation", "checkpoints/buses_stream")
    .trigger(processingTime="30 seconds")
    .start()
)
query.awaitTermination()