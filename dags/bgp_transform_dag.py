from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# Import your actual processing function
from transform import process_raw_data

# Define the default behavior for the pipeline
default_args = {
    'owner': 'data_engineering_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 26),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Create the DAG that schedules the job to run every hour
with DAG(
    'azure_bgp_transformation_pipeline',
    default_args=default_args,
    description='Flattens BGP JSON from Azure into Parquet files',
    schedule_interval=timedelta(hours=1), # Runs every 1 hour
    catchup=False,
    tags=['telecom', 'bgp', 'azure']
) as dag:
    
    # Define the single task: running your Python function
    transform_task = PythonOperator(
        task_id='flatten_and_convert_to_parquet',
        python_callable=process_raw_data
    )
    
    # If we had multiple steps (like alerting on failure), we would link them here:
    # transform_task >> alert_task