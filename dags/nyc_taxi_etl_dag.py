from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import sys
import os
import logging

sys.path.append(os.path.abspath(os.path.dirname(__file__) + "/.."))

from etl_pipeline import (
    get_db_engine,
    init_schema,
    populate_dim_date,
    populate_dim_location,
    populate_lookups,
    extract_raw_data,
    clean_data,
    transform_data,
    load_to_postgres
)

logger = logging.getLogger("Airflow_Monitoring")

# Task Failure Callback Function for Alerting & Logging
def on_task_failure_callback(context):
    task_id = context.get('task_instance').task_id
    dag_id = context.get('task_instance').dag_id
    execution_date = context.get('execution_date')
    exception = context.get('exception')
    
    logger.error("==================================================")
    logger.error("ALERT: Airflow Task Failure Detected!")
    logger.error(f"DAG Name       : {dag_id}")
    logger.error(f"Failed Task ID : {task_id}")
    logger.error(f"Execution Date : {execution_date}")
    logger.error(f"Exception Msg  : {exception}")
    logger.error("==================================================")

# Task Success Callback Function
def on_dag_success_callback(context):
    dag_id = context.get('task_instance').dag_id
    logger.info(f"SUCCESS ALERT: DAG '{dag_id}' executed successfully.")

default_args = {
    'owner': 'data_engineering_team',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
    'on_failure_callback': on_task_failure_callback,
}

with DAG(
    'nyc_taxi_batch_etl_pipeline',
    default_args=default_args,
    description='Batch ETL Pipeline for NYC Yellow Taxi Trip Data with Task 4 Monitoring',
    schedule_interval='@monthly',
    catchup=False,
    on_success_callback=on_dag_success_callback
) as dag:

    def task_init_schema():
        logger.info("Executing Task: init_database_schema...")
        engine = get_db_engine()
        init_schema(engine)

    def task_populate_dimensions():
        logger.info("Executing Task: populate_dimension_tables...")
        engine = get_db_engine()
        populate_dim_date(engine)
        populate_dim_location(engine)
        populate_lookups(engine)

    def task_process_jan_2023():
        logger.info("Executing Task: process_january_2023_data...")
        engine = get_db_engine()
        file_path = "data/yellow_tripdata_2023-01.parquet"
        if os.path.exists(file_path):
            raw_df = extract_raw_data(file_path)
            clean_df = clean_data(raw_df)
            transformed_df = transform_data(clean_df, engine)
            load_to_postgres(transformed_df, "fact_taxi_trips", engine, batch=5000, limit_batches=5)
        else:
            logger.warning(f"File not found: {file_path}. Skipping.")

    def task_process_feb_2023():
        logger.info("Executing Task: process_february_2023_data...")
        engine = get_db_engine()
        file_path = "data/yellow_tripdata_2023-02.parquet"
        if os.path.exists(file_path):
            raw_df = extract_raw_data(file_path)
            clean_df = clean_data(raw_df)
            transformed_df = transform_data(clean_df, engine)
            load_to_postgres(transformed_df, "fact_taxi_trips", engine, batch=5000, limit_batches=5)
        else:
            logger.warning(f"File not found: {file_path}. Skipping.")

    t1_init_schema = PythonOperator(
        task_id='init_database_schema',
        python_callable=task_init_schema,
    )

    t2_populate_dimensions = PythonOperator(
        task_id='populate_dimension_tables',
        python_callable=task_populate_dimensions,
    )

    t3_process_jan = PythonOperator(
        task_id='process_january_2023_data',
        python_callable=task_process_jan_2023,
    )

    t4_process_feb = PythonOperator(
        task_id='process_february_2023_data',
        python_callable=task_process_feb_2023,
    )

    t1_init_schema >> t2_populate_dimensions >> [t3_process_jan, t4_process_feb]
