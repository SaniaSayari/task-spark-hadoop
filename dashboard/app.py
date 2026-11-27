from pathlib import Path

import pandas as pd
import streamlit as st

# Project paths
ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data/processed"
OUTPUTS = ROOT / "outputs"

# Dashboard configuration
st.set_page_config(
    page_title="NYC Taxi Analytics",
    page_icon="🚕",
    layout="wide"
)

st.title("🚕 NYC Taxi Analytics Dashboard")
st.caption("Hadoop • Apache Spark • Kafka • Streamlit")


# Load historical data
@st.cache_data
def load_data():
    return pd.read_parquet(
        DATA / "yellow_taxi_cleaned.parquet",
        columns=[
            "trip_date",
            "trip_distance",
            "trip_duration_minutes"
        ]
    )


df = load_data()
df["trip_date"] = pd.to_datetime(df["trip_date"])

# Dashboard sections
batch_tab, streaming_tab = st.tabs([
    "Batch Analytics",
    "Real-Time Analytics"
])


# ==========================
# Batch Analytics
# ==========================

with batch_tab:

    st.header("Historical Trip Analytics")

    selected_dates = st.date_input(
        "Select date range",
        value=(
            df["trip_date"].min().date(),
            df["trip_date"].max().date()
        ),
        min_value=df["trip_date"].min().date(),
        max_value=df["trip_date"].max().date()
    )

    filtered = df

    if len(selected_dates) == 2:
        start, end = selected_dates

        filtered = df[
            df["trip_date"].between(
                pd.Timestamp(start),
                pd.Timestamp(end)
            )
        ]

    # Key metrics
    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Total Trips",
        f"{len(filtered):,}"
    )

    c2.metric(
        "Average Distance",
        f"{filtered['trip_distance'].mean():.2f} mi"
    )

    c3.metric(
        "Average Duration",
        f"{filtered['trip_duration_minutes'].mean():.2f} min"
    )

    # Daily analytics
    daily = filtered.groupby("trip_date").agg(
        total_trips=("trip_distance", "size"),
        avg_distance=("trip_distance", "mean")
    )

    left, right = st.columns(2)

    with left:
        st.subheader("Daily Trip Count")
        st.line_chart(daily["total_trips"])

    with right:
        st.subheader("Daily Average Distance")
        st.line_chart(daily["avg_distance"])

    # Distance distribution
    distance_groups = pd.cut(
        filtered["trip_distance"],
        bins=[0, 1, 2, 5, 10, 20, float("inf")],
        labels=[
            "0-1", "1-2", "2-5",
            "5-10", "10-20", "20+"
        ]
    )

    distance_counts = (
        distance_groups.value_counts().sort_index()
    )

    # Duration distribution
    duration_groups = pd.cut(
        filtered["trip_duration_minutes"],
        bins=[0, 5, 10, 20, 30, 60, float("inf")],
        labels=[
            "0-5", "5-10", "10-20",
            "20-30", "30-60", "60+"
        ],
        right=False
    )

    duration_counts = (
        duration_groups.value_counts().sort_index()
    )

    left, right = st.columns(2)

    with left:
        st.subheader("Trip Distance Distribution (miles)")
        st.bar_chart(distance_counts)

    with right:
        st.subheader("Trip Duration Distribution (minutes)")
        st.bar_chart(duration_counts)


# ==========================
# Real-Time Analytics
# ==========================

@st.fragment(run_every="5s")
def show_live_metrics():

    path = OUTPUTS / "spark_streaming/real_time_metrics.csv"

    if not path.exists():
        st.warning("Waiting for Spark Streaming output...")
        return

    live = pd.read_csv(path).dropna()

    if live.empty:
        st.info("Waiting for incoming messages...")
        return

    live["timestamp"] = pd.to_datetime(live["timestamp"])

    latest = live.iloc[-1]

    # Real-time metrics
    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Processed Messages",
        f"{int(latest['total_trips']):,}"
    )

    c2.metric(
        "Average Distance",
        f"{latest['avg_distance']:.2f} mi"
    )

    c3.metric(
        "Average Duration",
        f"{latest['avg_duration']:.2f} min"
    )

    st.caption(
        f"Last processed batch: {latest['timestamp']}"
    )

    history = live.set_index("timestamp")

    st.subheader("Processed Messages Over Time")
    st.line_chart(history["total_trips"])

    left, right = st.columns(2)

    with left:
        st.subheader("Real-Time Average Distance")
        st.line_chart(history["avg_distance"])

    with right:
        st.subheader("Real-Time Average Duration")
        st.line_chart(history["avg_duration"])

    st.subheader("Recent Micro-Batches")
    st.dataframe(live.tail(10))


with streaming_tab:
    st.header("Real-Time Streaming Analytics")
    st.caption("Kafka → Spark Structured Streaming")
    show_live_metrics()