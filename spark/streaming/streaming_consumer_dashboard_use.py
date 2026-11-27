import csv
from pathlib import Path
from datetime import datetime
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

# مسیر ذخیره خروجی
output_path = Path(__file__).resolve().parents[2] / \
    "outputs/spark_streaming/real_time_metrics.csv"

output_path.parent.mkdir(parents=True, exist_ok=True)

# ایجاد فایل خروجی برای اجرای جدید
with open(output_path, "w", newline="") as file:
    writer = csv.writer(file)
    writer.writerow([
        "timestamp",
        "batch_id",
        "total_trips",
        "avg_distance",
        "avg_duration"
    ])

# نمایش و ذخیره نتایج هر Batch
def save_batch(batch_df, batch_id):
    rows = batch_df.collect()

    with open(output_path, "a", newline="") as file:
        writer = csv.writer(file)

        for row in rows:
            writer.writerow([
                datetime.now().isoformat(timespec="seconds"),
                batch_id,
                row["total_trips"],
                row["avg_distance"],
                row["avg_duration"]
            ])

            print("Batch:", batch_id, row)

# اجرای پردازش جریانی
query = analytics.writeStream \
    .outputMode("complete") \
    .foreachBatch(save_batch) \
    .trigger(processingTime="5 seconds") \
    .start()

query.awaitTermination()