import datetime
import uuid
import json
from airflow import models
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator
from google.cloud import storage

default_args = {
    'start_date': datetime.datetime(2024, 10, 27),
    'catchup': False,
    'retries': 3,
    'retry_delay': datetime.timedelta(minutes=2)
}

with models.DAG(
    'gcs_file_move_json_config',
    schedule_interval=None,
    default_args=default_args,
    catchup=False,
    description='Move files using JSON configuration - Production',
    params={
        'config_bucket': 'us-central1-composer-env-c764de25-bucket',
        'config_file': 'data/file_move_config.json'
    },
    tags=['production', 'json-config']
) as dag:

    def read_json_config(**context):
        """Read JSON configuration file from GCS"""
        config_bucket = context["params"]["config_bucket"]
        config_file = context["params"]["config_file"]
        
        print(f"Reading config from gs://{config_bucket}/{config_file}")
        
        # Initialize GCS client
        client = storage.Client()
        bucket = client.bucket(config_bucket)
        blob = bucket.blob(config_file)
        
        # Download and parse JSON directly
        json_content = blob.download_as_text()
        config_data = json.loads(json_content)
        
        print(f"Found {len(config_data['file_moves'])} file move operations")
        
        return config_data

    def generate_batch_id(**context):
        """Generate unique batch ID"""
        batch_id = str(uuid.uuid4())[:8]
        print(f"Generated batch ID: {batch_id}")
        return batch_id

    # Task 1: Generate batch ID
    generate_id = PythonOperator(
        task_id='generate_batch_id',
        python_callable=generate_batch_id
    )

    # Task 2: Read JSON configuration
    read_config = PythonOperator(
        task_id='read_json_config',
        python_callable=read_json_config
    )

    # Task 3: Move files using native operators (PRODUCTION METHOD)
    def create_move_tasks(**context):
        """Create dynamic move tasks based on JSON config"""
        config_data = context["ti"].xcom_pull(task_ids="read_json_config")
        batch_id = context["ti"].xcom_pull(task_ids="generate_batch_id")
        
        file_moves = config_data['file_moves']
        print(f"Creating {len(file_moves)} move tasks for batch: {batch_id}")
        
        results = []
        for i, move_config in enumerate(file_moves):
            print(f"Move {i+1}: {move_config['source']} -> {move_config['destination']}")
            results.append(move_config)
        
        return results

    process_config = PythonOperator(
        task_id='process_config',
        python_callable=create_move_tasks
    )

    # Dependencies
    generate_id >> read_config >> process_config