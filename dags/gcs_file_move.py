from airflow.sdk import dag
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator
from airflow.providers.google.cloud.operators.gcs import GCSListObjectsOperator
from airflow.providers.standard.operators.python import PythonOperator
from pendulum import datetime

def log_move_operation(**context):
    """Log the file move operation details"""
    source_bucket = context["params"]["source_bucket"]
    source_prefix = context["params"]["source_prefix"]
    dest_bucket = context["params"]["destination_bucket"]
    dest_prefix = context["params"]["destination_prefix"]
    
    print(f"Moving files from gs://{source_bucket}/{source_prefix} to gs://{dest_bucket}/{dest_prefix}")
    return f"Move operation initiated"

def log_completion(**context):
    """Log successful completion"""
    print("File move operation completed successfully!")
    return "Success"

@dag(
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    tags=["gcs", "file-operations", "production"],
    params={
        "source_bucket": "your-source-bucket",
        "source_prefix": "input/",
        "destination_bucket": "your-dest-bucket",
        "destination_prefix": "processed/"
    },
    doc_md="""
    ## GCS File Move DAG
    
    This DAG moves files from one GCS location to another.
    
    ### Parameters:
    - source_bucket: Source GCS bucket name
    - source_prefix: Source folder path (e.g., 'input/')
    - destination_bucket: Destination GCS bucket name  
    - destination_prefix: Destination folder path (e.g., 'processed/')
    
    ### Usage:
    Trigger with config: {"source_bucket": "my-bucket", "source_prefix": "data/"}
    """
)
def gcs_file_move():
    
    # Log operation start
    log_start = PythonOperator(
        task_id="log_start",
        python_callable=log_move_operation
    )
    
    # List source files (for verification)
    list_files = GCSListObjectsOperator(
        task_id="list_source_files",
        bucket="{{ params.source_bucket }}",
        prefix="{{ params.source_prefix }}",
        gcp_conn_id="google_cloud_default"
    )
    
    # Move files (copy + delete source)
    move_files = GCSToGCSOperator(
        task_id="move_files",
        source_bucket="{{ params.source_bucket }}",
        source_object="{{ params.source_prefix }}*",
        destination_bucket="{{ params.destination_bucket }}",
        destination_object="{{ params.destination_prefix }}",
        move_object=True,  # This deletes source after successful copy
        gcp_conn_id="google_cloud_default"
    )
    
    # Log completion
    log_end = PythonOperator(
        task_id="log_completion", 
        python_callable=log_completion
    )
    
    # Define task dependencies
    log_start >> list_files >> move_files >> log_end

gcs_file_move()