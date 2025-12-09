"""
Template-based Pipeline Example
Shows how to use the modular components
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
    'template_pipeline_basic',
    schedule_interval='@hourly',
    default_args=default_args,
    catchup=False,
    description='Template-based pipeline with basic validation',
    params={
        'config_bucket': 'us-central1-composer-env-c764de25-bucket',
        'config_file': 'data/pipeline_config.xlsx',
        'config_sheet': 'pipeline_config',
        'year': '{{ ds_nodash[:4] }}',
        'month': '{{ ds_nodash[4:6] }}', 
        'day': '{{ ds_nodash[6:8] }}',
        'hour': '{{ ts_nodash[8:10] }}'
    },
    tags=['template', 'basic-validation']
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
    
    # Template-based tasks with basic validation
    validate_files = template.create_file_validation_task(
        task_id="validate_files",
        validation_type="basic",  # Only empty file + naming convention
        enabled_rules=["empty_file", "naming_convention"]
    )
    
    write_audit = template.create_audit_task(
        task_id="write_audit",
        audit_type="file_ingestion",
        table_name="employee_data"
    )
    
    move_files = template.create_file_move_task(
        task_id="move_files",
        move_strategy="valid_only"
    )
    
    # Dependencies
    generate_id >> build_paths >> validate_files >> write_audit >> move_files


# Example 2: Comprehensive validation pipeline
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
) as dag2:

    # Initialize template
    template2 = PipelineTemplate(dag2, project_id="cellular-client-476013-b5")
    
    # Standard tasks
    generate_id2 = PythonOperator(
        task_id='generate_batch_id',
        python_callable=generate_batch_id
    )
    
    build_paths2 = PythonOperator(
        task_id='build_paths',
        python_callable=read_config_and_build_paths
    )
    
    # Template-based tasks with comprehensive validation
    validate_files2 = template2.create_file_validation_task(
        task_id="validate_files",
        validation_type="comprehensive",  # All validation rules
        enabled_rules=["empty_file", "naming_convention", "file_size_range", "file_extension"]
    )
    
    write_audit2 = template2.create_audit_task(
        task_id="write_audit",
        audit_type="file_ingestion",
        table_name="transaction_data"
    )
    
    move_files2 = template2.create_file_move_task(
        task_id="move_files",
        move_strategy="all"  # Move all files regardless of validation
    )
    
    # Dependencies
    generate_id2 >> build_paths2 >> validate_files2 >> write_audit2 >> move_files2


# Example 3: Custom validation pipeline
with models.DAG(
    'template_pipeline_custom',
    schedule_interval=None,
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
) as dag3:

    # Initialize template
    template3 = PipelineTemplate(dag3, project_id="cellular-client-476013-b5")
    
    # Custom validation rules configuration
    custom_rules_config = {
        'empty_file': {'enabled': True},
        'naming_convention': {'enabled': True},
        'file_size_range': {'enabled': True, 'min_size': 100, 'max_size': 50*1024*1024},
        'file_extension': {'enabled': True, 'allowed_extensions': ['json', 'parquet']}
    }
    
    # Standard tasks
    generate_id3 = PythonOperator(
        task_id='generate_batch_id',
        python_callable=generate_batch_id
    )
    
    build_paths3 = PythonOperator(
        task_id='build_paths',
        python_callable=read_config_and_build_paths
    )
    
    # Template-based tasks with custom validation
    validate_files3 = template3.create_file_validation_task(
        task_id="validate_files",
        validation_type="custom",
        custom_rules=custom_rules_config,
        enabled_rules=["empty_file", "file_size_range"]  # Only run specific rules
    )
    
    write_audit3 = template3.create_audit_task(
        task_id="write_audit",
        audit_type="file_ingestion",
        table_name="custom_data"
    )
    
    # Dependencies
    generate_id3 >> build_paths3 >> validate_files3 >> write_audit3