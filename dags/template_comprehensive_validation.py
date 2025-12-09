"""
Template Pipeline - Comprehensive Validation
All available validation rules enabled
"""

import datetime
from airflow import models
from airflow.operators.python import PythonOperator
from helpers.reading_excel import read_config_and_build_paths
from helpers import generate_batch_id
from helpers.dag_factory import PipelineTemplate

default_args = {
    'start_date': datetime.datetime(2024, 11, 26),
    'catchup': False,
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=3)
}

with models.DAG(
    'template_pipeline_comprehensive',
    schedule_interval='@daily',
    default_args=default_args,
    catchup=False,
    description='Template-based pipeline with comprehensive validation',
    params={
        'config_bucket': 'us-central1-composer-env-c764de25-bucket',
        'config_file': 'data/pipeline_config.xlsx',
        'config_sheet': 'pipeline_config',
        'year': '{{ ds_nodash[:4] }}',
        'month': '{{ ds_nodash[4:6] }}', 
        'day': '{{ ds_nodash[6:8] }}',
        'hour': '{{ ts_nodash[8:10] }}'
    },
    tags=['template', 'comprehensive-validation']
) as dag:

    # Initialize template
    template = PipelineTemplate(dag, project_id="cellular-client-476013-b5")
    
    # Standard tasks
    generate_id = PythonOperator(
        task_id='generate_batch_id',
        python_callable=generate_batch_id
    )
    
    build_paths = PythonOperator(
        task_id='build_paths',
        python_callable=read_config_and_build_paths
    )
    
    # Template-based tasks with comprehensive validation
    validate_files = template.create_file_validation_task(
        task_id="validate_files",
        validation_type="comprehensive",  # All validation rules
        enabled_rules=["empty_file", "naming_convention", "file_size_range", "file_extension"]
    )
    
    write_audit = template.create_audit_task(
        task_id="write_audit",
        audit_type="file_ingestion",
        table_name="transaction_data"
    )
    
    move_files = template.create_file_move_task(
        task_id="move_files",
        move_strategy="all"  # Move all files regardless of validation
    )
    
    # Dependencies
    generate_id >> build_paths >> validate_files >> write_audit >> move_files