import datetime
import uuid
from airflow import models
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator

default_args = {
    'start_date': datetime.datetime(2024, 10, 27),
    'catchup': False,
    'retries': 3,
    'retry_delay': datetime.timedelta(minutes=2)
}

with models.DAG(
    'production_gcs_file_move',
    schedule_interval=None,
    default_args=default_args,
    catchup=False,
    description='Production GCS file move using native operators',
    params={
        'source_bucket': 'file-move-26112025',
        'source_prefix': 'landing/workflow/Year=2025/MM=11/DD=26/',
        'destination_bucket': 'file-move-26112025',
        'destination_prefix': 'processed/workflow/Year=2025/MM=11/DD=26/'
    },
    tags=['production', 'gcs-move']
) as dag:

    def generate_batch_id(**context):
        """Generate unique batch ID"""
        batch_id = str(uuid.uuid4())[:8]
        print(f"Batch ID: {batch_id}")
        return batch_id

    # Task 1: Generate batch ID
    generate_id = PythonOperator(
        task_id='generate_batch_id',
        python_callable=generate_batch_id
    )

    # Task 2: Move files (PRODUCTION METHOD)
    move_files = GCSToGCSOperator(
        task_id='move_files',
        source_bucket='{{ params.source_bucket }}',
        source_object='{{ params.source_prefix }}*',
        destination_bucket='{{ params.destination_bucket }}',
        destination_object='{{ params.destination_prefix }}',
        move_object=True,  # Deletes source after copy
        gcp_conn_id='google_cloud_default'
    )

    # Dependencies
    generate_id >> move_files