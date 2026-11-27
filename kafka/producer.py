import csv
import json
import time
from pathlib import Path
from kafka import KafkaProducer

# اتصال به Kafka
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

# مسیر دیتاست پاک‌سازی‌شده
file_path = Path(__file__).resolve().parents[1] / \
    "data/processed/yellow_taxi_cleaned.csv"

# خواندن و ارسال تدریجی رکوردها
with open(file_path, encoding="utf-8") as file:
    reader = csv.DictReader(file)

    for i, row in enumerate(reader, start=1):
        message = {
            "trip_date": row["trip_date"],
            "trip_distance": float(row["trip_distance"]),
            "trip_duration_minutes": float(row["trip_duration_minutes"]),
            "PULocationID": int(row["PULocationID"])
        }

        producer.send("taxi-trips", value=message)

        if i % 100 == 0:
            print("Sent {} records".format(i))

        time.sleep(0.1)

        if i >= 1000:
            break

producer.flush()
producer.close()

print("Streaming completed.")