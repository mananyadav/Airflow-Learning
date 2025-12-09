import datetime
import uuid
import pandas as pd
from airflow import models
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator
from airflow.providers.google.cloud.operators.gcs import GCSListObjectsOperator
from google.cloud import storage
import io

default_args = {
    'start_date': datetime.datetime(2024, 10, 27),
    'catchup': False,
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5)
}

with models.DAG(
    'gcs_file_move_csv_config',
    schedule_interval=None,
    default_args=default_args,
    catchup=False,
    description='Move files using CSV configuration - Cloud Composer',
    params={
        'config_bucket': 'us-central1-composer-env-c764de25-bucket',
        'config_file': 'data/file_move_config.csv'
    },
    tags=['gcs', 'csv-config', 'composer']
) as dag:

    def read_csv_config(**context):
        """Read CSV configuration file from GCS"""
        config_bucket = context["params"]["config_bucket"]
        config_file = context["params"]["config_file"]
        
        print(f"Reading config from gs://{config_bucket}/{config_file}")
        
        # Initialize GCS client
        client = storage.Client()
        bucket = client.bucket(config_bucket)
        blob = bucket.blob(config_file)
        
        # Download CSV content
        csv_content = blob.download_as_text()
        
        # Read CSV using pandas
        df = pd.read_csv(io.StringIO(csv_content))
        
        print(f"Found {len(df)} file move operations in config:")
        print(df.to_string())
        
        # Convert to list of dictionaries
        config_list = df.to_dict('records')
        
        return config_list

    def generate_batch_id(**context):
        """Generate unique batch ID"""
        batch_id = str(uuid.uuid4())[:8]
        print(f"Generated batch ID: {batch_id}")
        return batch_id

    def process_file_moves(**context):
        """Process multiple file moves based on CSV config"""
        config_list = context["ti"].xcom_pull(task_ids="read_csv_config")
        batch_id = context["ti"].xcom_pull(task_ids="generate_batch_id")
        
        print(f"Processing {len(config_list)} file moves with batch ID: {batch_id}")
        
        # Initialize GCS client
        client = storage.Client()
        
        results = []
        
        for i, config in enumerate(config_list):
            source_bucket = config['source_bucket']
            source_prefix = config['source_prefix']
            dest_bucket = config['destination_bucket']
            dest_prefix = config['destination_prefix']
            
            print(f"Move {i+1}: gs://{source_bucket}/{source_prefix} -> gs://{dest_bucket}/{dest_prefix}")
            
            try:
                # Get buckets
                source_bucket_obj = client.bucket(source_bucket)
                dest_bucket_obj = client.bucket(dest_bucket)
                
                # List and move files
                blobs = list(source_bucket_obj.list_blobs(prefix=source_prefix))
                moved_count = 0
                
                for blob in blobs:
                    if blob.name.endswith('/'):  # Skip directories
                        continue
                    
                    # Create destination name
                    relative_path = blob.name[len(source_prefix):] if blob.name.startswith(source_prefix) else blob.name
                    dest_blob_name = dest_prefix + relative_path
                    
                    # Copy and delete
                    source_bucket_obj.copy_blob(blob, dest_bucket_obj, dest_blob_name)
                    blob.delete()
                    moved_count += 1
                
                results.append({
                    'move_id': i+1,
                    'source': f"gs://{source_bucket}/{source_prefix}",
                    'destination': f"gs://{dest_bucket}/{dest_prefix}",
                    'files_moved': moved_count,
                    'status': 'SUCCESS'
                })
                
                print(f"Move {i+1} completed: {moved_count} files moved")
                
            except Exception as e:
                print(f"Move {i+1} failed: {str(e)}")
                results.append({
                    'move_id': i+1,
                    'source': f"gs://{source_bucket}/{source_prefix}",
                    'destination': f"gs://{dest_bucket}/{dest_prefix}",
                    'files_moved': 0,
                    'status': f'FAILED: {str(e)}'
                })
        
        print(f"Batch {batch_id} completed. Results:")
        for result in results:
            print(f"  {result}")
        
        return results

    # Task 1: Generate batch ID
    generate_id = PythonOperator(
        task_id='generate_batch_id',
        python_callable=generate_batch_id
    )

    # Task 2: Read CSV configuration
    read_config = PythonOperator(
        task_id='read_csv_config',
        python_callable=read_csv_config
    )

    # Task 3: Process all file moves
    process_moves = PythonOperator(
        task_id='process_file_moves',
        python_callable=process_file_moves
    )

    # Set dependencies
    generate_id >> read_config >> process_moves