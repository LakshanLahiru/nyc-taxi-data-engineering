import json
import time
from datetime import datetime, timedelta
import sqlalchemy as sa
from sqlalchemy import text
from kafka import KafkaConsumer
from prometheus_client import start_http_server, Counter, Gauge, Histogram

# Start Prometheus HTTP Metrics Exporter on Port 8000
start_http_server(8000)
EVENTS_PROCESSED = Counter("events_processed_total", "Total raw streaming events processed by consumer")
CONSUMER_LAG = Gauge("consumer_lag_events", "Real-time consumer lag in events")
PROCESSING_LATENCY = Histogram("processing_latency_seconds", "Batch processing and DB write latency")

# 1. Connect to PostgreSQL
DB_URL = "postgresql://postgres:postgres@localhost:5433/taxidb"
engine = sa.create_engine(DB_URL)

# 2. Connect to Kafka Topic
consumer = KafkaConsumer(
    "taxi-trips-stream",
    bootstrap_servers=["localhost:9092"],
    group_id="nyc-taxi-consumer-group",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

print("🚀 Micro-Batch Kafka Consumer started... Listening on port 8000 for Prometheus...")

BATCH_SIZE = 50
raw_batch = []
agg_batch = {}  # Key: (window_start, window_end, pickup_location_id) -> summary dict

def flush_batch():
    """Flushes raw batch events and aggregated windows to PostgreSQL in 1 single transaction."""
    if not raw_batch:
        return

    start_lat = time.time()

    with engine.begin() as conn:
        # A) Bulk Insert Raw Events
        conn.execute(
            text("""
                INSERT INTO taxi.realtime_fact_trips (
                    vendor_id, pickup_datetime, dropoff_datetime, passenger_count,
                    trip_distance, pickup_location_id, dropoff_location_id,
                    payment_type, fare_amount, total_amount
                ) VALUES (
                    :vendor_id, :pickup_datetime, :dropoff_datetime, :passenger_count,
                    :trip_distance, :pickup_location_id, :dropoff_location_id,
                    :payment_type, :fare_amount, :total_amount
                )
            """),
            raw_batch
        )

        # B) Bulk Upsert 5-Minute Sliding Window Aggregations
        upsert_params = []
        for (w_start, w_end, loc_id), stats in agg_batch.items():
            upsert_params.append({
                "w_start": w_start,
                "w_end": w_end,
                "loc_id": loc_id,
                "count": stats["trips"],
                "rev": round(stats["revenue"], 2),
                "avg_fare": round(stats["revenue"] / stats["distance"], 2) if stats["distance"] > 0 else 0.0
            })

        conn.execute(
            text("""
                INSERT INTO taxi.realtime_trip_aggregates (
                    window_start, window_end, pickup_location_id,
                    total_trips, total_revenue, avg_fare_per_mile, updated_at
                ) VALUES (
                    :w_start, :w_end, :loc_id,
                    :count, :rev, :avg_fare, CURRENT_TIMESTAMP
                )
                ON CONFLICT (window_start, window_end, pickup_location_id)
                DO UPDATE SET
                    total_trips = taxi.realtime_trip_aggregates.total_trips + EXCLUDED.total_trips,
                    total_revenue = taxi.realtime_trip_aggregates.total_revenue + EXCLUDED.total_revenue,
                    updated_at = CURRENT_TIMESTAMP;
            """),
            upsert_params
        )

    latency = time.time() - start_lat
    PROCESSING_LATENCY.observe(latency)

    print(f"📦 Flushed Batch: Inserted {len(raw_batch)} raw events & Upserted {len(agg_batch)} windows to PostgreSQL in {latency*1000:.1f}ms.")
    raw_batch.clear()
    agg_batch.clear()


# Main Consumer Loop
for msg in consumer:
    event = msg.value
    if not event:
        continue

    EVENTS_PROCESSED.inc()
    CONSUMER_LAG.set(len(raw_batch))

    # Extract event details
    pickup_dt = event.get("pickup_datetime")
    distance = float(event.get("trip_distance", 0.0))
    loc_id = event.get("pickup_location_id", 0)
    fare = float(event.get("fare_amount", 0.0))

    # Add raw event to batch list
    raw_batch.append({
        "vendor_id": event.get("vendor_id"),
        "pickup_datetime": pickup_dt,
        "dropoff_datetime": event.get("dropoff_datetime"),
        "passenger_count": event.get("passenger_count", 1),
        "trip_distance": distance,
        "pickup_location_id": loc_id,
        "dropoff_location_id": event.get("dropoff_location_id", 0),
        "payment_type": event.get("payment_type", 1),
        "fare_amount": fare,
        "total_amount": event.get("total_amount", 0.0)
    })

    # Calculate 5-minute sliding window
    try:
        dt = datetime.fromisoformat(str(pickup_dt).replace("Z", "+00:00"))
    except Exception:
        dt = datetime.now()

    minute_bucket = (dt.minute // 5) * 5
    w_start = dt.replace(minute=minute_bucket, second=0, microsecond=0)
    w_end = w_start + timedelta(minutes=5)
    agg_key = (w_start, w_end, loc_id)

    # Accumulate window statistics in memory
    if agg_key not in agg_batch:
        agg_batch[agg_key] = {"trips": 0, "revenue": 0.0, "distance": 0.0}

    agg_batch[agg_key]["trips"] += 1
    agg_batch[agg_key]["revenue"] += fare
    agg_batch[agg_key]["distance"] += distance

    # Flush batch when size reaches BATCH_SIZE (50 events)
    if len(raw_batch) >= BATCH_SIZE:
        flush_batch()
