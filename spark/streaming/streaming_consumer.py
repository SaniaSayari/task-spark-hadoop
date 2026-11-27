from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, count, avg, round

# ایجاد SparkSession
spark = SparkSession.builder \
    .appName("TaxiRealTimeAnalytics") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# تعریف ساختار پیام‌های ورودی
schema = """
    trip_date STRING,
    trip_distance DOUBLE,
    trip_duration_minutes DOUBLE,
    PULocationID INT
"""

# دریافت جریان داده از Kafka
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "taxi-trips") \
    .option("startingOffsets", "earliest") \
    .load()

# تبدیل پیام‌های JSON به DataFrame
trips = kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# محاسبه شاخص‌های تحلیلی
analytics = trips.agg(
    count("*").alias("total_trips"),
    round(avg("trip_distance"), 2).alias("avg_distance"),
    round(avg("trip_duration_minutes"), 2).alias("avg_duration")
)

# نمایش نتایج بلادرنگ
query = analytics.writeStream \
    .outputMode("complete") \
    .format("console") \
    .trigger(processingTime="5 seconds") \
    .start()

query.awaitTermination()