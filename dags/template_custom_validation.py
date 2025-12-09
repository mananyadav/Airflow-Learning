"""
Template Pipeline - Custom Validation
Custom validation rules with specific configuration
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
    'template_pipeline_custom',
    schedule_interval=None,  # Manual trigger only
    default_args=default_args,
    catchup=False,
    description='Template-based pipeline with custom validation rules',
    params={
        'config_bucket': 'us-central1-composer-env-c764de25-bucket',
        'config_file': 'data/pipeline_config.xlsx',
        'config_sheet': 'pipeline_config',
        'year': '{{ ds_nodash[:4] }}',
        'month': '{{ ds_nodash[4:6] }}', 
        'day': '{{ ds_nodash[6:8] }}',
        'hour': '{{ ts_nodash[8:10] }}'
    },
    tags=['template', 'custom-validation']
) as dag:

    # Initialize template
    template = PipelineTemplate(dag, project_id="cellular-client-476013-b5")
    
    # Custom validation rules configuration
    custom_rules_config = {
        'empty_file': {'enabled': True},
        'naming_convention': {'enabled': True},
        'file_size_range': {'enabled': True, 'min_size': 100, 'max_size': 50*1024*1024},
        'file_extension': {'enabled': True, 'allowed_extensions': ['json', 'parquet']}
    }
    
    # Standard tasks
    generate_id = PythonOperator(
        task_id='generate_batch_id',
        python_callable=generate_batch_id
    )
    
    build_paths = PythonOperator(
        task_id='build_paths',
        python_callable=read_config_and_build_paths
    )
    
    # Template-based tasks with custom validation
    validate_files = template.create_file_validation_task(
        task_id="validate_files",
        validation_type="custom",
        custom_rules=custom_rules_config,
        enabled_rules=["empty_file", "file_size_range"]  # Only run specific rules
    )
    
    write_audit = template.create_audit_task(
        task_id="write_audit",
        audit_type="file_ingestion",
        table_name="custom_data"
    )
    
    move_files = template.create_file_move_task(
        task_id="move_files",
        move_strategy="valid_only"
    )
    
    # Dependencies
    generate_id >> build_paths >> validate_files >> write_audit >> move_files