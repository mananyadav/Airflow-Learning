from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from pendulum import datetime
import os

def setup_gcp_auth(**context):
    """Set up GCP authentication"""
    os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = '/usr/local/airflow/include/gcp-service-account.json'
    print("GCP authentication configured")
    return "Auth setup complete"

def log_move_operation(**context):
    """Log the file move operation details"""
    source_bucket = context["params"]["source_bucket"]
    source_prefix = context["params"]["source_prefix"]
    dest_bucket = context["params"]["destination_bucket"]
    dest_prefix = context["params"]["destination_prefix"]
    
    print(f"Moving files from gs://{source_bucket}/{source_prefix} to gs://{dest_bucket}/{dest_prefix}")
    return "Move operation initiated"

@dag(
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    tags=["gcs", "gsutil", "file-operations"],
    params={
        "source_bucket": "your-source-bucket",
        "source_prefix": "input/",
        "destination_bucket": "your-dest-bucket",
        "destination_prefix": "processed/"
    },
    doc_md="""
    ## GCS File Move DAG (gsutil)
    
    This DAG moves files from one GCS location to another using gsutil commands.
    
    ### Parameters:
    - source_bucket: Source GCS bucket name
    - source_prefix: Source folder path (e.g., 'input/')
    - destination_bucket: Destination GCS bucket name  
    - destination_prefix: Destination folder path (e.g., 'processed/')
    
    ### Usage:
    Trigger with config: {"source_bucket": "my-bucket", "source_prefix": "data/"}
    """
)
def gcs_file_move_gsutil():
    
    # Setup GCP authentication
    setup_auth = PythonOperator(
        task_id="setup_gcp_auth",
        python_callable=setup_gcp_auth
    )
    
    # Log operation start
    log_start = PythonOperator(
        task_id="log_start",
        python_callable=log_move_operation
    )
    
    # List source files
    list_files = BashOperator(
        task_id="list_source_files",
        bash_command="""
        export GOOGLE_APPLICATION_CREDENTIALS=/usr/local/airflow/include/gcp-service-account.json
        gsutil ls gs://{{ params.source_bucket }}/{{ params.source_prefix }}*
        """,
        env={"GOOGLE_APPLICATION_CREDENTIALS": "/usr/local/airflow/include/gcp-service-account.json"}
    )
    
    # Move files using gsutil
    move_files = BashOperator(
        task_id="move_files",
        bash_command="""
        export GOOGLE_APPLICATION_CREDENTIALS=/usr/local/airflow/include/gcp-service-account.json
        gsutil -m mv gs://{{ params.source_bucket }}/{{ params.source_prefix }}* gs://{{ params.destination_bucket }}/{{ params.destination_prefix }}
        """,
        env={"GOOGLE_APPLICATION_CREDENTIALS": "/usr/local/airflow/include/gcp-service-account.json"}
    )
    
    # Verify move completed
    verify_move = BashOperator(
        task_id="verify_move",
        bash_command="""
        export GOOGLE_APPLICATION_CREDENTIALS=/usr/local/airflow/include/gcp-service-account.json
        echo "Files in destination:"
        gsutil ls gs://{{ params.destination_bucket }}/{{ params.destination_prefix }}*
        echo "Files remaining in source:"
        gsutil ls gs://{{ params.source_bucket }}/{{ params.source_prefix }}* || echo "No files remaining in source (expected)"
        """,
        env={"GOOGLE_APPLICATION_CREDENTIALS": "/usr/local/airflow/include/gcp-service-account.json"}
    )
    
    # Define task dependencies
    setup_auth >> log_start >> list_files >> move_files >> verify_move

gcs_file_move_gsutil()