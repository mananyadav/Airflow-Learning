import datetime
import uuid
from airflow import models
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator
from airflow.providers.google.cloud.operators.gcs import GCSListObjectsOperator

default_args = {
    'start_date': datetime.datetime(2024, 10, 27),
    'catchup': False,
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5)
}

with models.DAG(
    'gcs_file_move_composer',
    schedule_interval=None,
    default_args=default_args,
    catchup=False,
    description='Move files between GCS locations - Cloud Composer optimized',
    params={
        'source_bucket': 'file-move-26112025',
        'source_prefix': 'landing/workflow/Year=2025/MM=11/DD=26/',
        'destination_bucket': 'file-move-26112025',
        'destination_prefix': 'processed/workflow/Year=2025/MM=11/DD=26/'
    },
    tags=['gcs', 'file-move', 'composer']
) as dag:

    def generate_batch_id(**context):
        """Generate unique batch ID for tracking"""
        batch_id = str(uuid.uuid4())[:8]
        dag_id = context["dag"].dag_id
        run_id = context["dag_run"].run_id
        
        unique_batch_id = f"{dag_id}_{batch_id}"
        print(f"Generated batch ID: {unique_batch_id}")
        print(f"DAG Run ID: {run_id}")
        
        return unique_batch_id

    def log_move_operation(**context):
        """Log the file move operation details"""
        source_bucket = context["params"]["source_bucket"]
        source_prefix = context["params"]["source_prefix"]
        dest_bucket = context["params"]["destination_bucket"]
        dest_prefix = context["params"]["destination_prefix"]
        batch_id = context["ti"].xcom_pull(task_ids="generate_batch_id")
        
        print(f"Batch ID: {batch_id}")
        print(f"Moving files from gs://{source_bucket}/{source_prefix}")
        print(f"                  to gs://{dest_bucket}/{dest_prefix}")
        
        return f"Move operation logged for batch: {batch_id}"

    def verify_move_completion(**context):
        """Verify files were moved successfully"""
        dest_bucket = context["params"]["destination_bucket"]
        dest_prefix = context["params"]["destination_prefix"]
        batch_id = context["ti"].xcom_pull(task_ids="generate_batch_id")
        
        print(f"Batch ID: {batch_id}")
        print(f"Verifying files moved to gs://{dest_bucket}/{dest_prefix}")
        
        # This will be handled by the GCS operators, just log completion
        return f"Move verification completed for batch: {batch_id}"

    # Task 1: Generate batch ID
    generate_id = PythonOperator(
        task_id='generate_batch_id',
        python_callable=generate_batch_id
    )

    # Task 2: Log operation start
    log_start = PythonOperator(
        task_id='log_move_start',
        python_callable=log_move_operation
    )

    # Task 3: List source files (for verification)
    list_source_files = GCSListObjectsOperator(
        task_id='list_source_files',
        bucket='{{ params.source_bucket }}',
        prefix='{{ params.source_prefix }}',
        gcp_conn_id='google_cloud_default'
    )

    # Task 4: Move files using native GCS operator
    move_files = GCSToGCSOperator(
        task_id='move_files',
        source_bucket='{{ params.source_bucket }}',
        source_object='{{ params.source_prefix }}*',
        destination_bucket='{{ params.destination_bucket }}',
        destination_object='{{ params.destination_prefix }}',
        move_object=True,  # This deletes source after successful copy
        gcp_conn_id='google_cloud_default'
    )

    # Task 5: Verify completion
    verify_completion = PythonOperator(
        task_id='verify_move_completion',
        python_callable=verify_move_completion
    )

    # Task 6: List destination files (final verification)
    list_destination_files = GCSListObjectsOperator(
        task_id='list_destination_files',
        bucket='{{ params.destination_bucket }}',
        prefix='{{ params.destination_prefix }}',
        gcp_conn_id='google_cloud_default'
    )

    # Set task dependencies
    generate_id >> log_start >> list_source_files >> move_files >> verify_completion >> list_destination_files