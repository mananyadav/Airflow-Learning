import datetime
import uuid
from airflow import models
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator

default_args = {
    'start_date': datetime.datetime(2024, 10, 27),
    'catchup': False
}

with models.DAG(
    'dataproc_json_processing',
    schedule_interval=None,
    default_args=default_args,
    catchup=False,
    params={
        'input_path': 'gs://file-move-26112025/landing/workflow/Year=2025/MM=11/DD=26/employee.json',
        'output_path': 'gs://file-move-26112025/raw/workflow/Year=2025/MM=11/DD=26/'
    }
) as dag:

    def generate_batch_id(**context):
        batch_id = str(uuid.uuid4())[:8]
        print(f"Generated batch ID: {batch_id}")
        return batch_id

    # Define tasks/operators
    generate_id = PythonOperator(
        task_id='generate_batch_id',
        python_callable=generate_batch_id
    )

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

    # Set task dependencies
    generate_id >> spark_job