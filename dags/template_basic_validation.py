"""
Template DAG: Basic File Validation Pipeline
Self-documenting DAG with inline operator configurations
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from google.cloud import storage

# ============================================================================
# DAG CONFIGURATION - Modify these settings for your use case
# ============================================================================

DAG_CONFIG = {
    'dag_id': 'template_basic_validation',
    'description': 'Template for basic file validation with audit logging',
    'schedule_interval': '@hourly',
    'start_date': datetime(2024, 1, 1),
    'catchup': False,
    'max_active_runs': 1,
    'tags': ['template', 'validation', 'file-processing']
}

# Minimal bootstrap config - Excel config will override these
PIPELINE_CONFIG = {
    # Required for Excel config location
    'config_bucket': 'us-central1-composer-env-82a2d2b0-bucket',
    'config_file': 'data/pipeline_config_v1.xlsx',
    
    # Fallback values if Excel fails
    'project_id': 'your-gcp-project',
    'bucket_name': 'your-data-bucket',
    'landing_path': 'landing/employee_data',
    'inprogress_path': 'inprogress/employee_data',
    'error_path': 'error/employee_data',
    'processed_path': 'processed/employee_data',
    'dataproc_cluster': 'your-dataproc-cluster',
    'dataproc_region': 'us-central1',
    'spark_job_file': 'gs://your-bucket/spark-jobs/process_files.py',
    'validation_type': 'basic',
    'enabled_rules': ['empty_file', 'naming_convention'],
    'move_strategy': 'valid_only',
    'audit_table': 'data_audit.file_validation_log'
}

# ============================================================================
# OPERATOR DEFINITIONS - Each operator is self-contained and configurable
# ============================================================================

def generate_batch_id(**context):
    """
    OPERATOR 1: Batch ID Generator
    Purpose: Generate unique batch ID for pipeline run
    Format: dagid_dagrunid_uuid
    Outputs: Batch ID with DAG info
    """
    import uuid
    
    dag_id = context['dag'].dag_id
    dag_run_id = context['dag_run'].run_id
    unique_part = str(uuid.uuid4())[:8]
    
    batch_id = f"{dag_id}_{dag_run_id}_{unique_part}"
    
    batch_info = {
        'batch_id': batch_id,
        'dag_id': dag_id,
        'dag_run_id': dag_run_id,
        'execution_date': context['execution_date'].isoformat(),
        'generated_at': context['ts']
    }
    
    print(f"Generated Batch ID: {batch_id}")
    return batch_info

def read_excel_config(**context):
    """
    OPERATOR 2: Excel Config Reader
    Purpose: Read pipeline configuration from Excel file
    Configuration: Uses params for config location
    Outputs: Pipeline configuration from Excel
    """
    import pandas as pd
    from google.cloud import storage
    import io
    
    batch_info = context["ti"].xcom_pull(task_ids="generate_batch_id")
    params = context['params']
    
    config_bucket = params.get('config_bucket', PIPELINE_CONFIG['config_bucket'])
    config_file = params.get('config_file', PIPELINE_CONFIG['config_file'])
    config_sheet = params.get('config_sheet', 'pipeline_settings')
    
    print(f"Reading config: gs://{config_bucket}/{config_file}")
    
    client = storage.Client()
    bucket = client.bucket(config_bucket)
    blob = bucket.blob(config_file)
    
    excel_data = blob.download_as_bytes()
    excel_file = io.BytesIO(excel_data)
    
    config_data = {
        'batch_id': batch_info['batch_id'],
        'pipeline_settings': {},
        'validation_rules': {},
        'file_mappings': []
    }
    
    try:
        excel_sheets = pd.ExcelFile(excel_file)
        
        if config_sheet in excel_sheets.sheet_names:
            settings_df = pd.read_excel(excel_file, sheet_name=config_sheet)
            config_data['pipeline_settings'] = dict(zip(settings_df['parameter'], settings_df['value']))
        elif 'pipeline_settings' in excel_sheets.sheet_names:
            settings_df = pd.read_excel(excel_file, sheet_name='pipeline_settings')
            config_data['pipeline_settings'] = dict(zip(settings_df['parameter'], settings_df['value']))
        
        if 'validation_rules' in excel_sheets.sheet_names:
            rules_df = pd.read_excel(excel_file, sheet_name='validation_rules')
            config_data['validation_rules'] = rules_df.to_dict('records')
        
        print(f"✅ Excel config loaded successfully")
        
    except Exception as e:
        print(f"❌ Error reading Excel: {str(e)}")
        config_data['pipeline_settings'] = PIPELINE_CONFIG
    
    return config_data

def build_file_paths(**context):
    """
    OPERATOR 3: Path Builder
    Purpose: Generate standardized paths using batch ID, config, and params
    Inputs: Batch info, Excel config, and DAG params
    Outputs: Structured paths with batch_id
    """
    batch_info = context["ti"].xcom_pull(task_ids="generate_batch_id")
    config_data = context["ti"].xcom_pull(task_ids="read_excel_config")
    params = context['params']
    
    settings = config_data.get('pipeline_settings', PIPELINE_CONFIG)
    
    # Use params for date partitioning
    year = params.get('year', context['execution_date'].year)
    month = params.get('month', f"{context['execution_date'].month:02d}")
    day = params.get('day', f"{context['execution_date'].day:02d}")
    hour = params.get('hour', f"{context['execution_date'].hour:02d}")
    
    paths = {
        'batch_id': batch_info['batch_id'],
        'bucket_name': settings.get('bucket_name', 'your-data-bucket'),
        'landing_path': f"{settings.get('landing_path', 'landing/employee_data')}/Year={year}/Month={month}/Day={day}/Hour={hour}",
        'inprogress_path': f"{settings.get('inprogress_path', 'inprogress/employee_data')}/Year={year}/Month={month}/Day={day}/Hour={hour}",
        'error_path': f"{settings.get('error_path', 'error/employee_data')}/Year={year}/Month={month}/Day={day}/Hour={hour}",
        'processed_path': f"{settings.get('processed_path', 'processed/employee_data')}/Year={year}/Month={month}/Day={day}/Hour={hour}",
        'execution_date': context['execution_date'].isoformat(),
        'year': year,
        'month': month,
        'day': day,
        'hour': hour
    }
    
    print(f"Batch ID: {paths['batch_id']}")
    print(f"Landing: gs://{paths['bucket_name']}/{paths['landing_path']}")
    
    return paths

def validate_files(**context):
    """
    OPERATOR 4: File Validator
    Purpose: Validate files using configurable rules from Excel config
    Configuration: Excel config validation_rules or PIPELINE_CONFIG fallback
    Outputs: Validation results with audit records
    """
    paths = context["ti"].xcom_pull(task_ids="build_paths")
    config_data = context["ti"].xcom_pull(task_ids="read_excel_config")
    
    settings = config_data.get('pipeline_settings', PIPELINE_CONFIG)
    validation_type = settings.get('validation_type', 'basic')
    enabled_rules = settings.get('enabled_rules', ['empty_file', 'naming_convention'])
    
    print(f"=== FILE VALIDATION CONFIGURATION ===")
    print(f"Validation Type: {validation_type}")
    print(f"Enabled Rules: {enabled_rules}")
    print(f"Source Path: gs://{paths['bucket_name']}/{paths['landing_path']}")
    
    # Inline basic file validation
    def validate_file_basic(blob, batch_id, enabled_rules):
        file_name = blob.name.split('/')[-1]
        file_extension = file_name.split('.')[-1].lower() if '.' in file_name else 'unknown'
        
        audit_record = {
            'batch_id': batch_id,
            'file_path': blob.name,
            'file_name': file_name,
            'file_size': blob.size,
            'file_extension': file_extension,
            'validation_timestamp': context['ts'],
            'is_valid': True,
            'error_count': 0,
            'errors_concatenated': '',
            'empty_file_passed': None,
            'naming_convention_passed': None
        }
        
        all_errors = []
        
        # Empty file check
        if 'empty_file' in enabled_rules:
            is_empty = blob.size == 0
            audit_record['empty_file_passed'] = not is_empty
            if is_empty:
                all_errors.append('EMPTY_FILE')
        
        # Naming convention check
        if 'naming_convention' in enabled_rules:
            import re
            patterns = {'json': r'^[a-zA-Z0-9_]+\.json$', 'csv': r'^[a-zA-Z0-9_]+\.csv$'}
            naming_valid = bool(re.match(patterns.get(file_extension, ''), file_name)) if file_extension in patterns else False
            audit_record['naming_convention_passed'] = naming_valid
            if not naming_valid:
                all_errors.append('NAMING_CONVENTION_VIOLATION')
        
        audit_record['error_count'] = len(all_errors)
        audit_record['errors_concatenated'] = '|'.join(all_errors)
        audit_record['is_valid'] = len(all_errors) == 0
        
        return audit_record
    
    # List files to validate
    client = storage.Client()
    bucket = client.bucket(paths['bucket_name'])
    blobs = list(bucket.list_blobs(prefix=paths['landing_path']))
    
    validation_results = {
        'total_files': 0,
        'valid_files': [],
        'invalid_files': [],
        'audit_records': []
    }
    
    for blob in blobs:
        if blob.name.endswith('/'):
            continue
            
        validation_results['total_files'] += 1
        
        # Validate file using inline function
        audit_record = validate_file_basic(
            blob, 
            paths['batch_id'], 
            enabled_rules
        )
        validation_results['audit_records'].append(audit_record)
        
        # Categorize results
        if audit_record['is_valid']:
            validation_results['valid_files'].append(audit_record['file_name'])
            print(f"✅ VALID: {audit_record['file_name']}")
        else:
            validation_results['invalid_files'].append(audit_record['file_name'])
            print(f"❌ INVALID: {audit_record['file_name']} - Errors: {audit_record['errors_concatenated']}")
    
    print(f"\n=== VALIDATION SUMMARY ===")
    print(f"Total Files: {validation_results['total_files']}")
    print(f"Valid Files: {len(validation_results['valid_files'])}")
    print(f"Invalid Files: {len(validation_results['invalid_files'])}")
    
    return validation_results

def move_files_by_status(**context):
    """
    OPERATOR 5: File Mover by Validation Status
    Purpose: Move valid files to inprogress, invalid files to error folder
    Configuration: Uses validation results to determine file destinations
    Outputs: File move summary
    """
    validation_results = context["ti"].xcom_pull(task_ids="validate_files")
    paths = context["ti"].xcom_pull(task_ids="build_paths")
    
    print(f"=== FILE MOVE BY STATUS ===")
    print(f"Valid files to inprogress: {len(validation_results['valid_files'])}")
    print(f"Invalid files to error: {len(validation_results['invalid_files'])}")
    
    client = storage.Client()
    bucket = client.bucket(paths['bucket_name'])
    move_summary = {'valid_moved': [], 'invalid_moved': [], 'errors': []}
    
    # Move valid files to inprogress folder
    for file_name in validation_results['valid_files']:
        try:
            source_blob_name = f"{paths['landing_path']}/{file_name}"
            dest_blob_name = f"{paths['inprogress_path']}/{file_name}"
            
            source_blob = bucket.blob(source_blob_name)
            if source_blob.exists():
                bucket.copy_blob(source_blob, bucket, dest_blob_name)
                source_blob.delete()
                move_summary['valid_moved'].append(file_name)
                print(f"✅ Moved to inprogress: {file_name}")
        except Exception as e:
            move_summary['errors'].append(f"Error moving {file_name}: {str(e)}")
    
    # Move invalid files to error folder
    for file_name in validation_results['invalid_files']:
        try:
            source_blob_name = f"{paths['landing_path']}/{file_name}"
            dest_blob_name = f"{paths['error_path']}/{file_name}"
            
            source_blob = bucket.blob(source_blob_name)
            if source_blob.exists():
                bucket.copy_blob(source_blob, bucket, dest_blob_name)
                source_blob.delete()
                move_summary['invalid_moved'].append(file_name)
                print(f"❌ Moved to error: {file_name}")
        except Exception as e:
            move_summary['errors'].append(f"Error moving {file_name}: {str(e)}")
    
    print(f"\n=== MOVE SUMMARY ===")
    print(f"Valid files moved: {len(move_summary['valid_moved'])}")
    print(f"Invalid files moved: {len(move_summary['invalid_moved'])}")
    print(f"Move errors: {len(move_summary['errors'])}")
    
    return move_summary

def submit_dataproc_job(**context):
    """
    OPERATOR 6: Dataproc Job Submission
    Purpose: Submit Spark job to process valid files in inprogress folder
    Configuration: Uses Dataproc cluster and Spark job file from config
    Outputs: Job submission details
    """
    from google.cloud import dataproc_v1
    
    move_summary = context["ti"].xcom_pull(task_ids="move_files_by_status")
    paths = context["ti"].xcom_pull(task_ids="build_paths")
    config_data = context["ti"].xcom_pull(task_ids="read_excel_config")
    
    settings = config_data.get('pipeline_settings', PIPELINE_CONFIG)
    
    # Skip if no valid files to process
    if len(move_summary['valid_moved']) == 0:
        print("No valid files to process - skipping Dataproc job")
        return {"status": "skipped", "reason": "no_valid_files"}
    
    print(f"=== DATAPROC JOB SUBMISSION ===")
    print(f"Files to process: {len(move_summary['valid_moved'])}")
    print(f"Cluster: {settings.get('dataproc_cluster', 'your-dataproc-cluster')}")
    
    # Create Dataproc client
    client = dataproc_v1.JobControllerClient(
        client_options={"api_endpoint": f"{settings.get('dataproc_region', 'us-central1')}-dataproc.googleapis.com:443"}
    )
    
    # Job configuration
    job = {
        "placement": {"cluster_name": settings.get('dataproc_cluster', 'your-dataproc-cluster')},
        "pyspark_job": {
            "main_python_file_uri": settings.get('spark_job_file', 'gs://your-bucket/spark-jobs/process_files.py'),
            "args": [
                f"--input_path=gs://{paths['bucket_name']}/{paths['inprogress_path']}",
                f"--output_path=gs://{paths['bucket_name']}/{paths['processed_path']}",
                f"--batch_id={paths['batch_id']}"
            ]
        }
    }
    
    # Submit job
    project_id = settings.get('project_id', 'your-gcp-project')
    region = settings.get('dataproc_region', 'us-central1')
    
    operation = client.submit_job(
        request={
            "project_id": project_id,
            "region": region,
            "job": job
        }
    )
    
    job_id = operation.reference.job_id
    print(f"✅ Dataproc job submitted: {job_id}")
    
    return {
        "job_id": job_id,
        "status": "submitted",
        "files_count": len(move_summary['valid_moved']),
        "input_path": f"gs://{paths['bucket_name']}/{paths['inprogress_path']}",
        "output_path": f"gs://{paths['bucket_name']}/{paths['processed_path']}"
    }

def write_audit_log(**context):
    """
    OPERATOR 7: Audit Logger
    Purpose: Write validation results to BigQuery audit table
    Configuration: PIPELINE_CONFIG['audit_table']
    Outputs: Audit write confirmation
    """
    from google.cloud import bigquery
    
    validation_results = context["ti"].xcom_pull(task_ids="validate_files")
    paths = context["ti"].xcom_pull(task_ids="build_paths")
    config_data = context["ti"].xcom_pull(task_ids="read_excel_config")
    
    settings = config_data.get('pipeline_settings', PIPELINE_CONFIG)
    audit_table = settings.get('audit_table', 'data_audit.file_validation_log')
    
    print(f"=== AUDIT LOGGING CONFIGURATION ===")
    print(f"Target Table: {audit_table}")
    print(f"Records to Write: {len(validation_results['audit_records'])}")
    
    # Write to BigQuery
    client = bigquery.Client()
    table_id = f"{settings.get('project_id', 'your-gcp-project')}.{audit_table}"
    
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION]
    )
    
    job = client.load_table_from_json(
        validation_results['audit_records'], 
        table_id, 
        job_config=job_config
    )
    job.result()
    
    print(f"✅ Audit records written to {table_id}")
    return {"audit_records_written": len(validation_results['audit_records'])}

# ============================================================================
# DAG DEFINITION - Wire operators together with dependencies
# ============================================================================

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

dag = DAG(
    **DAG_CONFIG,
    default_args=default_args,
    params={
        'config_bucket': 'us-central1-composer-env-c764de25-bucket',
        'config_file': 'data/pipeline_config.xlsx',
        'config_sheet': 'pipeline_config',
        'year': '{{ ds_nodash[:4] }}',
        'month': '{{ ds_nodash[4:6] }}', 
        'day': '{{ ds_nodash[6:8] }}',
        'hour': '{{ ts_nodash[8:10] }}'
    }
)

# Create operators with self-documenting configurations
generate_batch_id_task = PythonOperator(
    task_id='generate_batch_id',
    python_callable=generate_batch_id,
    dag=dag
)

read_excel_config_task = PythonOperator(
    task_id='read_excel_config',
    python_callable=read_excel_config,
    dag=dag
)

build_paths_task = PythonOperator(
    task_id='build_paths',
    python_callable=build_file_paths,
    dag=dag
)

validate_files_task = PythonOperator(
    task_id='validate_files',
    python_callable=validate_files,
    dag=dag
)

move_files_task = PythonOperator(
    task_id='move_files_by_status',
    python_callable=move_files_by_status,
    dag=dag
)

submit_dataproc_task = PythonOperator(
    task_id='submit_dataproc_job',
    python_callable=submit_dataproc_job,
    dag=dag
)

write_audit_task = PythonOperator(
    task_id='write_audit',
    python_callable=write_audit_log,
    dag=dag
)

# Define task dependencies
generate_batch_id_task >> read_excel_config_task >> build_paths_task >> validate_files_task >> move_files_task >> [write_audit_task, submit_dataproc_task]