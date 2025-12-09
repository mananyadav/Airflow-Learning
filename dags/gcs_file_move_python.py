from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator
from pendulum import datetime
import os
from google.cloud import storage

def move_gcs_files(**context):
    """Move files between GCS buckets using Python client"""
    
    # Set up authentication
    os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = '/usr/local/airflow/include/gcp-service-account.json'
    
    # Get parameters
    source_bucket = context["params"]["source_bucket"]
    source_prefix = context["params"]["source_prefix"]
    dest_bucket = context["params"]["destination_bucket"]
    dest_prefix = context["params"]["destination_prefix"]
    
    print(f"Moving files from gs://{source_bucket}/{source_prefix} to gs://{dest_bucket}/{dest_prefix}")
    
    # Initialize GCS client
    client = storage.Client()
    
    # Get source bucket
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
    
    print(f"Successfully moved {len(moved_files)} files")
    return {"moved_files": moved_files, "count": len(moved_files)}

def verify_move(**context):
    """Verify files were moved successfully"""
    
    # Set up authentication
    os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = '/usr/local/airflow/include/gcp-service-account.json'
    
    dest_bucket = context["params"]["destination_bucket"]
    dest_prefix = context["params"]["destination_prefix"]
    
    client = storage.Client()
    bucket = client.bucket(dest_bucket)
    
    # List files in destination
    blobs = list(bucket.list_blobs(prefix=dest_prefix))
    file_count = len([b for b in blobs if not b.name.endswith('/')])
    
    print(f"Found {file_count} files in destination gs://{dest_bucket}/{dest_prefix}")
    
    for blob in blobs:
        if not blob.name.endswith('/'):
            print(f"  - {blob.name}")
    
    return {"destination_file_count": file_count}

@dag(
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    tags=["gcs", "python", "file-operations"],
    params={
        "source_bucket": "file-move-26112025",
        "source_prefix": "landing/",
        "destination_bucket": "file-move-26112025",
        "destination_prefix": "processed/"
    },
    doc_md="""
    ## GCS File Move DAG (Python Client)
    
    This DAG moves files from one GCS location to another using Python GCS client.
    
    ### Parameters:
    - source_bucket: Source GCS bucket name
    - source_prefix: Source folder path (e.g., 'landing/')
    - destination_bucket: Destination GCS bucket name  
    - destination_prefix: Destination folder path (e.g., 'processed/')
    
    ### Usage:
    Trigger with config: {"source_bucket": "my-bucket", "source_prefix": "landing/"}
    """
)
def gcs_file_move_python():
    
    # Move files
    move_task = PythonOperator(
        task_id="move_files",
        python_callable=move_gcs_files
    )
    
    # Verify move
    verify_task = PythonOperator(
        task_id="verify_move",
        python_callable=verify_move
    )
    
    # Define dependencies
    move_task >> verify_task

gcs_file_move_python()