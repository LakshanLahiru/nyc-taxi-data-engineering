"""
NYC Taxi Real-Time Kafka Stream Producer
File: kafka_producer.py
Assignment 2 - Task 2: Reads NYC Taxi Parquet data and streams events to Kafka topic 'taxi-trips-stream'
"""

import json
import time
import argparse
import logging
import os
import sys
import pandas as pd
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configure structured logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] NYC_Taxi_Producer - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("NYC_Taxi_Producer")


def json_serializer(data):
    """Serialize dictionary payload to JSON UTF-8 bytes."""
    return json.dumps(data, default=str).encode("utf-8")


def key_serializer(key):
    """Serialize string partition key to UTF-8 bytes."""
    return str(key).encode("utf-8")


def run_stream_producer(parquet_path, bootstrap_servers, topic, rate_per_sec, max_events=None):
    """
    Reads Parquet dataset and streams records into Apache Kafka topic at a target rate.
    """
    if not os.path.exists(parquet_path):
        logger.error(f"Data file not found at: {parquet_path}")
        sys.exit(1)

    logger.info("=" * 60)
    logger.info(f"Starting NYC Taxi Kafka Stream Producer")
    logger.info(f"Target Kafka Brokers : {bootstrap_servers}")
    logger.info(f"Target Topic         : {topic}")
    logger.info(f"Target Stream Velocity: {rate_per_sec} events/sec")
    logger.info(f"Source Data File     : {parquet_path}")
    logger.info("=" * 60)

    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=json_serializer,
            key_serializer=key_serializer,
            acks="all",
            retries=5,
            linger_ms=10
        )
        logger.info("Connected to Apache Kafka cluster successfully.")
    except Exception as e:
        logger.error(f"Failed to connect to Kafka cluster at {bootstrap_servers}: {str(e)}")
        sys.exit(1)

    logger.info(f"Reading Parquet dataset from '{parquet_path}'...")
    start_read = time.time()
    df = pd.read_parquet(parquet_path)
    read_elapsed = round(time.time() - start_read, 2)
    logger.info(f"Loaded {len(df):,} total raw records in {read_elapsed}s.")

    delay_seconds = 1.0 / float(rate_per_sec)
    sent_count = 0
    start_stream = time.time()

    try:
        for idx, row in df.iterrows():
            # Build JSON event dictionary
            event = {
                "event_id": sent_count + 1,
                "vendor_id": int(row["VendorID"]) if pd.notnull(row["VendorID"]) else 1,
                "pickup_datetime": str(row["tpep_pickup_datetime"]),
                "dropoff_datetime": str(row["tpep_dropoff_datetime"]),
                "passenger_count": int(row["passenger_count"]) if pd.notnull(row["passenger_count"]) else 1,
                "trip_distance": float(row["trip_distance"]) if pd.notnull(row["trip_distance"]) else 0.0,
                "pickup_location_id": int(row["PULocationID"]) if pd.notnull(row["PULocationID"]) else 0,
                "dropoff_location_id": int(row["DOLocationID"]) if pd.notnull(row["DOLocationID"]) else 0,
                "payment_type": int(row["payment_type"]) if pd.notnull(row["payment_type"]) else 1,
                "fare_amount": float(row["fare_amount"]) if pd.notnull(row["fare_amount"]) else 0.0,
                "total_amount": float(row["total_amount"]) if pd.notnull(row["total_amount"]) else 0.0,
                "event_timestamp": pd.Timestamp.now().isoformat()
            }

            # Partition Key Strategy: Use pickup_location_id as partition key
            partition_key = str(event["pickup_location_id"])

            # Send event asynchronously
            producer.send(topic, key=partition_key, value=event)
            sent_count += 1

            # Log progress every 100 events
            if sent_count % 100 == 0:
                elapsed = time.time() - start_stream
                actual_rate = sent_count / elapsed if elapsed > 0 else 0
                logger.info(
                    f"Streamed {sent_count:,} events to '{topic}' | "
                    f"Actual Rate: {actual_rate:.1f} events/sec"
                )

            # Rate Limit Pacing
            time.sleep(delay_seconds)

            # Max limit check
            if max_events and sent_count >= max_events:
                logger.info(f"Reached max_events limit ({max_events:,}). Stopping producer.")
                break

    except KeyboardInterrupt:
        logger.info("\nKeyboardInterrupt received! Stopping Stream Producer...")
    except Exception as e:
        logger.error(f"Error during streaming: {str(e)}", exc_info=True)
    finally:
        logger.info("Flushing remaining messages to Kafka brokers...")
        producer.flush()
        producer.close()
        elapsed_total = round(time.time() - start_stream, 2)
        overall_rate = round(sent_count / elapsed_total, 1) if elapsed_total > 0 else 0
        logger.info(f"Stream Producer finished: Sent {sent_count:,} events in {elapsed_total}s (Avg Rate: {overall_rate} events/sec).")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="NYC Taxi Real-Time Kafka Stream Producer")
    parser.add_argument("--file", default="data/yellow_tripdata_2023-01.parquet", help="Path to Parquet data file")
    parser.add_argument("--servers", default="localhost:9092", help="Kafka bootstrap servers (host:port)")
    parser.add_argument("--topic", default="taxi-trips-stream", help="Target Kafka topic name")
    parser.add_argument("--rate", type=int, default=25, help="Target events per second (10-50)")
    parser.add_argument("--limit", type=int, default=None, help="Maximum events to stream (optional)")

    args = parser.parse_args()
    run_stream_producer(args.file, args.servers, args.topic, args.rate, args.limit)
