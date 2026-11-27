# NYC Taxi Big Data Analytics

## Project Overview

An end-to-end big data analytics project using NYC Yellow Taxi
trip records for January 2024, covering data preprocessing,
distributed storage, batch processing, stream processing,
and interactive visualization.

## Technologies

- Python
- Apache Hadoop & HDFS
- Hadoop MapReduce
- Hadoop Streaming
- Apache Spark
- Spark Structured Streaming
- Apache Kafka
- Docker & Docker Compose
- Pandas & PyArrow
- JupyterLab
- Streamlit

## Dataset

NYC Yellow Taxi Trip Records - January 2024

Source:
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

- Original records: 2,964,624
- Cleaned records: 2,867,984
- Processed formats: CSV and Parquet

## Project Workflow

1. Big Data Concepts (5Vs)
2. Data Collection and Preprocessing
3. Hadoop Environment Setup
4. Hadoop MapReduce Analytics
5. Hadoop Streaming
6. Spark Batch Analytics
7. Kafka and Spark Structured Streaming
8. Interactive Dashboard

## Project Structure

    data/          Raw and processed datasets
    notebooks/     Data preprocessing and Spark analysis
    hadoop/        Hadoop configuration and processing scripts
    kafka/         Kafka configuration and producer
    spark/         Spark batch and streaming applications
    dashboard/     Streamlit dashboard
    outputs/       Analytical results
    docs/          Project documentation

## Installation

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Java, Docker, and Docker Compose are also required.

## Data Preparation

Download the January 2024 Yellow Taxi dataset into data/raw/
and run notebooks/02_data_preprocessing.ipynb to generate
the cleaned CSV and Parquet datasets.

## Running Hadoop

```bash
cd hadoop
docker compose -p docker-hadoop up -d
cd ..
```

HDFS Web UI: http://localhost:9870

## Running JupyterLab

```bash
jupyter lab
```

## Running Kafka

```bash
cd kafka
docker compose up -d
cd ..
```

Create the Kafka topic:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --create \
    --if-not-exists \
    --topic taxi-trips \
    --bootstrap-server localhost:9092 \
    --partitions 1 \
    --replication-factor 1
```

## Running Spark Structured Streaming

```bash
spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 \
    spark/streaming/streaming_consumer_dashboard_use.py
```

In a separate terminal:

```bash
python kafka/producer.py
```

## Running the Dashboard

```bash
streamlit run dashboard/app.py
```

Dashboard URL: http://localhost:8501

The dashboard provides historical analytics, interactive
date filtering, trip distributions, and automatically
refreshed streaming metrics.

## Results

The project demonstrates distributed batch processing
and near-real-time analytics using Hadoop, Spark, and Kafka.

Historical taxi records are replayed through Kafka
to simulate real-time data ingestion.

## Limitations

- Hadoop and Kafka are deployed in a local environment.
- Streaming data is simulated using historical records.
- Replayed messages may represent duplicate trips.
- Native MapReduce and Hadoop Streaming are compared conceptually.
- Large datasets are excluded from the Git repository.

## Documentation

Implementation steps, results, and screenshots are
provided in the project documentation.

## Author

Sania TavirSayari
