import os
import sys
import time
import logging
import pandas as pd
import numpy as np
from datetime import datetime
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

# Structured Logging Configuration
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("pipeline_execution.log", mode="a")
    ]
)
logger = logging.getLogger("NYC_Taxi_ETL")

DB_HOST = os.getenv("DB_HOST", "postgres" if os.path.exists("/.dockerenv") else "127.0.0.1")
DB_PORT = os.getenv("DB_PORT", "5432" if os.path.exists("/.dockerenv") else "5433")
DB_NAME = os.getenv("DB_NAME", "taxidb")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASS", "postgres")

DATABASE_URL = f"postgresql://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

def get_db_engine():
    try:
        return create_engine(DATABASE_URL, pool_pre_ping=True)
    except Exception as e:
        logger.error(f"Database connection engine creation failed: {str(e)}", exc_info=True)
        raise e

def make_copy_batch_logger(total_rows, chunk_size):
    batch_counter = [0]
    total_batches = (total_rows + chunk_size - 1) // chunk_size if chunk_size and total_rows > 0 else 1
    rows_inserted = [0]

    def psql_insert_copy(table, conn, keys, data_iter):
        """
        High-performance bulk insertion method for PostgreSQL using native COPY FROM STDIN
        with real-time per-batch progress logging.
        """
        import csv
        from io import StringIO

        data_list = list(data_iter)
        batch_rows = len(data_list)
        if batch_rows == 0:
            return

        batch_counter[0] += 1
        rows_inserted[0] += batch_rows

        raw_conn = conn.connection
        with raw_conn.cursor() as cur:
            s_buf = StringIO()
            writer = csv.writer(s_buf)
            writer.writerows(data_list)
            s_buf.seek(0)

            columns = ', '.join([f'"{k}"' for k in keys])
            tbl_name = f'"{table.schema}"."{table.name}"' if table.schema else f'"{table.name}"'
            sql = f'COPY {tbl_name} ({columns}) FROM STDIN WITH CSV'
            cur.copy_expert(sql=sql, file=s_buf)

        pct = round((rows_inserted[0] / total_rows) * 100, 1) if total_rows > 0 else 100.0
        logger.info(f"Loaded batch {batch_counter[0]}/{total_batches} ({batch_rows:,} rows | Progress: {pct}% - {rows_inserted[0]:,}/{total_rows:,}) into {table.schema}.{table.name}")

    return psql_insert_copy

def load_to_postgres(df, table_name, engine, schema="taxi", batch_size=5000, commit_per_batch=True, max_batches=None, **kwargs):
    """
    High-performance, reliable bulk load into PostgreSQL.
    
    Parameters:
        df (pd.DataFrame): Dataframe to load.
        table_name (str): Target table name.
        engine (Engine): SQLAlchemy database engine.
        schema (str): Database schema (default: "taxi").
        batch_size (int): Number of rows per insert batch/chunk (default: 5000).
        commit_per_batch (bool): If True, commits each batch transaction independently 
                                 to ensure reliability against mid-execution failures.
        max_batches (int, optional): Maximum number of batches to process/insert (e.g. max_batches=5).
        **kwargs: Supports aliases 'batch', 'chunk_size', 'limit_batches', 'max_batch'.
    """
    effective_batch_size = kwargs.get("batch", kwargs.get("chunk_size", batch_size))
    effective_max_batches = kwargs.get("limit_batches", kwargs.get("max_batch", max_batches))
    
    start_time = time.time()
    row_count = len(df)
    total_batches = (row_count + effective_batch_size - 1) // effective_batch_size if effective_batch_size else 1
    
    if effective_max_batches is not None:
        logger.info(f"Starting bulk load into {schema}.{table_name} (batch size: {effective_batch_size:,}, max batches to process: {effective_max_batches}/{total_batches})...")
    else:
        logger.info(f"Starting bulk load of {row_count:,} records into {schema}.{table_name} (batch size: {effective_batch_size:,}, commit per batch: {commit_per_batch})...")
    
    if row_count == 0:
        logger.info(f"DataFrame is empty. Skipping load into {schema}.{table_name}.")
        return

    try:
        copy_method = make_copy_batch_logger(row_count, effective_batch_size)
        rows_inserted = 0
        batch_count = 0

        if commit_per_batch:
            for start_idx in range(0, row_count, effective_batch_size):
                if effective_max_batches is not None and batch_count >= effective_max_batches:
                    logger.info(f"Reached max_batches limit ({effective_max_batches} batches processed out of {total_batches}). Stopping batch load.")
                    break

                batch_df = df.iloc[start_idx : start_idx + effective_batch_size]
                with engine.begin() as conn:
                    try:
                        batch_df.to_sql(
                            table_name,
                            con=conn,
                            schema=schema,
                            if_exists="append",
                            index=False,
                            method=copy_method,
                            chunksize=effective_batch_size
                        )
                    except Exception as copy_err:
                        logger.warning(f"COPY method failed ({copy_err}) on batch starting at row {start_idx}, falling back to method='multi'...")
                        batch_df.to_sql(
                            table_name,
                            con=conn,
                            schema=schema,
                            if_exists="append",
                            index=False,
                            method="multi",
                            chunksize=effective_batch_size
                        )
                rows_inserted += len(batch_df)
                batch_count += 1
        else:
            target_df = df
            if effective_max_batches is not None:
                max_rows = effective_max_batches * effective_batch_size
                target_df = df.iloc[:max_rows]
                rows_inserted = len(target_df)
            else:
                rows_inserted = row_count

            with engine.begin() as conn:
                try:
                    target_df.to_sql(
                        table_name,
                        con=conn,
                        schema=schema,
                        if_exists="append",
                        index=False,
                        method=copy_method,
                        chunksize=effective_batch_size
                    )
                except Exception as copy_err:
                    logger.warning(f"COPY method failed ({copy_err}), falling back to method='multi'...")
                    target_df.to_sql(
                        table_name,
                        con=conn,
                        schema=schema,
                        if_exists="append",
                        index=False,
                        method="multi",
                        chunksize=effective_batch_size
                    )
        elapsed = round(time.time() - start_time, 2)
        logger.info(f"Successfully loaded {rows_inserted:,} rows ({batch_count} batches) into {schema}.{table_name} in {elapsed}s.")
    except Exception as e:
        logger.error(f"Failed to load data into {schema}.{table_name}: {str(e)}", exc_info=True)
        raise e

def init_schema(engine):
    logger.info("Executing schema.sql DDL script...")
    schema_path = os.path.join(os.path.dirname(__file__), "schema.sql")
    if not os.path.exists(schema_path):
        logger.error(f"schema.sql not found at path: {schema_path}")
        raise FileNotFoundError(f"schema.sql not found at {schema_path}")
    
    try:
        with open(schema_path, "r") as f:
            sql_script = f.read()
        
        with engine.begin() as conn:
            conn.execute(text(sql_script))
        logger.info("Database schema initialized successfully.")
    except Exception as e:
        logger.error(f"Schema initialization failed: {str(e)}", exc_info=True)
        raise e

def populate_dim_date(engine, start_date="2022-01-01", end_date="2025-12-31"):
    try:
        with engine.connect() as conn:
            count = conn.execute(text("SELECT COUNT(*) FROM taxi.dim_date")).scalar()
        
        if count > 0:
            logger.info("dim_date is already populated. Skipping date generation.")
            return

        logger.info(f"Populating dim_date dimension from {start_date} to {end_date}...")
        dates = pd.date_range(start=start_date, end=end_date, freq="D")
        
        dim_date_df = pd.DataFrame({
            "date_key": dates.strftime("%Y%m%d").astype(int),
            "full_date": dates.date,
            "year": dates.year,
            "month": dates.month,
            "day": dates.day,
            "quarter": dates.quarter,
            "day_of_week": dates.dayofweek + 1,
            "day_name": dates.day_name(),
            "is_weekend": dates.dayofweek >= 5
        })

        load_to_postgres(dim_date_df, "dim_date", engine, chunk_size=1000)
    except Exception as e:
        logger.error(f"Error populating dim_date table: {str(e)}", exc_info=True)
        raise e

def populate_dim_location(engine):
    try:
        with engine.connect() as conn:
            count = conn.execute(text("SELECT COUNT(*) FROM taxi.dim_location")).scalar()
        
        if count > 0:
            logger.info("dim_location is already populated. Skipping location setup.")
            return

        logger.info("Populating dim_location table...")
        local_csv_path = os.path.join(os.path.dirname(__file__), "resources", "taxi_zone_lookup.csv")
        
        if os.path.exists(local_csv_path):
            logger.info(f"Loading local CSV: '{local_csv_path}'")
            zones_df = pd.read_csv(local_csv_path)
        else:
            logger.info("Downloading zone lookup CSV from cloudfront...")
            zones_df = pd.read_csv("https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv")

        zones_df = zones_df.rename(columns={
            "LocationID": "location_id",
            "Borough": "borough",
            "Zone": "zone",
            "service_zone": "service_zone"
        })

        load_to_postgres(zones_df, "dim_location", engine, chunk_size=500)
    except Exception as e:
        logger.error(f"Error populating dim_location table: {str(e)}", exc_info=True)
        raise e

def populate_lookups(engine):
    try:
        with engine.connect() as conn:
            payment_count = conn.execute(text("SELECT COUNT(*) FROM taxi.dim_payment")).scalar()
            vendor_count = conn.execute(text("SELECT COUNT(*) FROM taxi.dim_vendor")).scalar()

        if payment_count > 0 and vendor_count > 0:
            logger.info("dim_payment and dim_vendor already seeded. Skipping lookups.")
            return

        logger.info("Populating dim_payment and dim_vendor lookup tables...")
        payment_df = pd.DataFrame([
            {"payment_type": 0, "payment_description": "Flex Fare trip"},
            {"payment_type": 1, "payment_description": "Credit card"},
            {"payment_type": 2, "payment_description": "Cash"},
            {"payment_type": 3, "payment_description": "No charge"},
            {"payment_type": 4, "payment_description": "Dispute"},
            {"payment_type": 5, "payment_description": "Unknown"},
            {"payment_type": 6, "payment_description": "Voided trip"}
        ])
        
        vendor_df = pd.DataFrame([
            {"vendor_id": 1, "vendor_name": "Creative Mobile Technologies, LLC"},
            {"vendor_id": 2, "vendor_name": "Curb Mobility, LLC"},
            {"vendor_id": 6, "vendor_name": "Myle Technologies Inc"},
            {"vendor_id": 7, "vendor_name": "Helix"}
        ])

        if payment_count == 0:
            load_to_postgres(payment_df, "dim_payment", engine)
        if vendor_count == 0:
            load_to_postgres(vendor_df, "dim_vendor", engine)
    except Exception as e:
        logger.error(f"Error populating lookup tables: {str(e)}", exc_info=True)
        raise e

def extract_raw_data(file_path):
    start_time = time.time()
    logger.info(f"Extracting raw Parquet file: '{file_path}'")
    if not os.path.exists(file_path):
        err_msg = f"File not found: {file_path}"
        logger.error(err_msg)
        raise FileNotFoundError(err_msg)
    
    try:
        raw_df = pd.read_parquet(file_path)
        elapsed = round(time.time() - start_time, 2)
        logger.info(f"Successfully extracted {len(raw_df):,} raw records in {elapsed}s.")
        return raw_df
    except Exception as e:
        logger.error(f"Failed to extract raw data from '{file_path}': {str(e)}", exc_info=True)
        raise e

def clean_data(raw_df):
    start_time = time.time()
    logger.info("Applying data quality filtering rules...")
    initial_count = len(raw_df)

    try:
        clean_df = raw_df[(raw_df["passenger_count"] > 0) & (raw_df["passenger_count"].notnull())].copy()
        clean_df = clean_df[clean_df["trip_distance"] > 0]
        clean_df = clean_df[(clean_df["fare_amount"] >= 0) & (clean_df["total_amount"] >= 0)]
        clean_df = clean_df[clean_df["tpep_dropoff_datetime"] > clean_df["tpep_pickup_datetime"]]

        clean_df["payment_type"] = clean_df["payment_type"].fillna(5).astype(int)
        clean_df["VendorID"] = clean_df["VendorID"].fillna(1).astype(int)

        cleaned_count = len(clean_df)
        dropped_count = initial_count - cleaned_count
        elapsed = round(time.time() - start_time, 2)
        logger.info(f"Cleaned dataset: {cleaned_count:,} valid records. Dropped {dropped_count:,} invalid records in {elapsed}s.")
        
        return clean_df
    except Exception as e:
        logger.error(f"Data cleaning stage failed: {str(e)}", exc_info=True)
        raise e

def transform_data(clean_df, engine):
    start_time = time.time()
    logger.info("Transforming records for Star Schema...")

    try:
        pickup_dt = pd.to_datetime(clean_df["tpep_pickup_datetime"])
        dropoff_dt = pd.to_datetime(clean_df["tpep_dropoff_datetime"])

        pickup_date_key = pickup_dt.dt.strftime("%Y%m%d").astype(int)
        dropoff_date_key = dropoff_dt.dt.strftime("%Y%m%d").astype(int)
        trip_duration_seconds = (dropoff_dt - pickup_dt).dt.total_seconds().astype(int)

        with engine.connect() as conn:
            valid_date_keys = set(pd.read_sql("SELECT date_key FROM taxi.dim_date", conn)["date_key"])
            dim_loc = pd.read_sql("SELECT location_key, location_id FROM taxi.dim_location", conn)
            dim_pay = pd.read_sql("SELECT payment_key, payment_type FROM taxi.dim_payment", conn)
            dim_ven = pd.read_sql("SELECT vendor_key, vendor_id FROM taxi.dim_vendor", conn)

        loc_map = dict(zip(dim_loc["location_id"], dim_loc["location_key"]))
        pay_map = dict(zip(dim_pay["payment_type"], dim_pay["payment_key"]))
        ven_map = dict(zip(dim_ven["vendor_id"], dim_ven["vendor_key"]))

        pickup_location_key = clean_df["PULocationID"].map(loc_map)
        dropoff_location_key = clean_df["DOLocationID"].map(loc_map)
        payment_key = clean_df["payment_type"].map(pay_map)
        vendor_key = clean_df["VendorID"].map(ven_map)

        congestion_series = clean_df["congestion_surcharge"] if "congestion_surcharge" in clean_df.columns else pd.Series(0.0, index=clean_df.index)
        airport_series = clean_df["Airport_fee"] if "Airport_fee" in clean_df.columns else (clean_df["airport_fee"] if "airport_fee" in clean_df.columns else pd.Series(0.0, index=clean_df.index))

        fact_df = pd.DataFrame({
            "pickup_date_key": pickup_date_key,
            "dropoff_date_key": dropoff_date_key,
            "pickup_location_key": pickup_location_key,
            "dropoff_location_key": dropoff_location_key,
            "payment_key": payment_key,
            "vendor_key": vendor_key,
            "passenger_count": clean_df["passenger_count"].astype(int),
            "pickup_hour": pickup_dt.dt.hour.astype(int),
            "trip_distance": clean_df["trip_distance"].round(2),
            "trip_duration_seconds": trip_duration_seconds,
            "fare_amount": clean_df["fare_amount"].round(2),
            "extra": clean_df["extra"].fillna(0).round(2),
            "mta_tax": clean_df["mta_tax"].fillna(0).round(2),
            "tip_amount": clean_df["tip_amount"].fillna(0).round(2),
            "tolls_amount": clean_df["tolls_amount"].fillna(0).round(2),
            "improvement_surcharge": clean_df["improvement_surcharge"].fillna(0).round(2),
            "congestion_surcharge": congestion_series.fillna(0.0).round(2),
            "airport_fee": airport_series.fillna(0.0).round(2),
            "total_amount": clean_df["total_amount"].round(2)
        })

        fact_df = fact_df.dropna(subset=["pickup_date_key", "dropoff_date_key"])
        fact_df = fact_df[
            fact_df["pickup_date_key"].isin(valid_date_keys) & 
            fact_df["dropoff_date_key"].isin(valid_date_keys)
        ]
        elapsed = round(time.time() - start_time, 2)
        logger.info(f"Successfully transformed {len(fact_df):,} fact records in {elapsed}s.")
        return fact_df
    except Exception as e:
        logger.error(f"Transformation stage failed: {str(e)}", exc_info=True)
        raise e

def run_pipeline(batch_size=5000, max_batches=None, **kwargs):
    effective_batch_size = kwargs.get("batch", kwargs.get("chunk_size", batch_size))
    effective_max_batches = kwargs.get("limit_batches", kwargs.get("max_batch", max_batches))
    
    pipeline_start_time = time.time()
    start_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    logger.info(f"==================================================")
    logger.info(f"Pipeline execution started at {start_timestamp}")
    logger.info(f"==================================================")
    
    try:
        engine = get_db_engine()
        
        init_schema(engine)
        populate_dim_date(engine)
        populate_dim_location(engine)
        populate_lookups(engine)

        data_dir = os.path.join(os.path.dirname(__file__), "data")
        parquet_files = [
            os.path.join(data_dir, "yellow_tripdata_2023-01.parquet"),
            os.path.join(data_dir, "yellow_tripdata_2023-02.parquet")
        ]

        total_records_processed = 0
        for file_path in parquet_files:
            if os.path.exists(file_path):
                raw_df = extract_raw_data(file_path)
                clean_df = clean_data(raw_df)
                transformed_df = transform_data(clean_df, engine)
                
                load_to_postgres(
                    transformed_df, 
                    "fact_taxi_trips", 
                    engine, 
                    batch_size=effective_batch_size, 
                    max_batches=effective_max_batches
                )
                total_records_processed += len(transformed_df)
            else:
                logger.warning(f"Warning: File not found: {file_path}. Skipping.")

        pipeline_elapsed = round(time.time() - pipeline_start_time, 2)
        end_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        logger.info(f"==================================================")
        logger.info(f"Pipeline finished at {end_timestamp}")
        logger.info(f"Total records processed: {total_records_processed:,}")
        logger.info(f"Total execution time: {pipeline_elapsed} seconds.")
        logger.info(f"==================================================")
    except Exception as e:
        logger.critical(f"Critical error: Pipeline execution failed! Details: {str(e)}", exc_info=True)
        raise e

if __name__ == "__main__":
    run_pipeline(batch=5000, limit_batches=5)

