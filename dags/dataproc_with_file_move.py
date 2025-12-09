import datetime
import uuid
import os
from airflow import models
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from google.cloud import storage

default_args = {
    'start_date': datetime.datetime(2024, 10, 27),
    'catchup': False
}

with models.DAG(
    'dataproc_json_processing_with_move',
    schedule_interval=None,
    default_args=default_args,
    catchup=False,
    params={
        'input_path': 'gs://file-move-26112025/landing/workflow/Year=2025/MM=11/DD=26/employee.json',
        'output_path': 'gs://file-move-26112025/raw/workflow/Year=2025/MM=11/DD=26/',
        'move_source': 'gs://file-move-26112025/raw/workflow/Year=2025/MM=11/DD=26/',
        'move_destination': 'gs://file-move-26112025/processed/workflow/Year=2025/MM=11/DD=26/'
    }
) as dag:

    def generate_batch_id(**context):
        batch_id = str(uuid.uuid4())[:8]
        print(f"Generated batch ID: {batch_id}")
        return batch_id

    def move_files(**context):
        """Task2: Move files from source to destination location"""
        # Set up authentication
        os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = '/usr/local/airflow/include/gcp-service-account.json'
        
        # Get parameters
        source_path = context["params"]["move_source"]
        dest_path = context["params"]["move_destination"]
        batch_id = context["ti"].xcom_pull(task_ids="generate_batch_id")
        
        print(f"Task2: Moving files with batch ID: {batch_id}")
        print(f"From: {source_path}")
        print(f"To: {dest_path}")
        
        # Parse GCS paths
        source_parts = source_path.replace('gs://', '').split('/', 1)
        dest_parts = dest_path.replace('gs://', '').split('/', 1)
        
        source_bucket = source_parts[0]
        source_prefix = source_parts[1] if len(source_parts) > 1 else ''
        dest_bucket = dest_parts[0]
        dest_prefix = dest_parts[1] if len(dest_parts) > 1 else ''
        
        # Initialize GCS client
        client = storage.Client()
        source_bucket_obj = client.bucket(source_bucket)
        dest_bucket_obj = client.bucket(dest_bucket)
        
        # List and move files
        blobs = source_bucket_obj.list_blobs(prefix=source_prefix)
        moved_files = []
        
        for blob in blobs:
            if blob.name.endswith('/'):  # Skip directories
                continue
                
            # Create destination blob name
            relative_path = blob.name[len(source_prefix):] if blob.name.startswith(source_prefix) else blob.name
            dest_blob_name = dest_prefix + relative_path
            
            print(f"Moving: {blob.name} -> {dest_blob_name}")
            
            # Copy to destination
            source_bucket_obj.copy_blob(blob, dest_bucket_obj, dest_blob_name)
            
            # Delete from source
            blob.delete()
            
            moved_files.append(blob.name)
        
        print(f"Task2 completed: Moved {len(moved_files)} files")
        return {"moved_files": moved_files, "count": len(moved_files)}

    # Task 1: Generate batch ID
    generate_id = PythonOperator(
        task_id='generate_batch_id',
        python_callable=generate_batch_id
    )

    # Task 1.5: Run Spark job (same as original)
    spark_job = DataprocSubmitJobOperator(
        task_id='run_spark_job',
        job={
            'reference': {'job_id': 'json-processing-{{ ti.xcom_pull(task_ids="generate_batch_id") }}'},
            'placement': {'cluster_name': 'demo-cluster'},
            'pyspark_job': {
                'main_python_file_uri': 'gs://manan-dataproc/jobs/json_read_write.py',
                'args': [
                    '--input-path', '{{ params.input_path }}',
                    '--output-path', '{{ params.output_path }}'
                ]
            }
        },
        region='us-central1',
        project_id='cellular-client-476013-b5'
    )

    # Task 2: Move files after Spark processing
    move_files_task = PythonOperator(
        task_id='move_processed_files',
        python_callable=move_files
    )

    # Set task dependencies
    generate_id >> spark_job >> move_files_task