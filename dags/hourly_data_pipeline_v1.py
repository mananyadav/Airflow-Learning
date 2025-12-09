import datetime
import uuid
import json
from airflow import models
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from google.cloud import storage
from helpers.reading_excel import read_config_and_build_paths
from helpers import generate_batch_id

default_args = {
    'start_date': datetime.datetime(2024, 11, 26),
    'catchup': False,
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=3)
}

with models.DAG(
    'hourly_data_pipeline',
    schedule_interval='@hourly',  # Runs every hour
    default_args=default_args,
    catchup=False,
    description='Hourly data processing pipeline: Landing -> Raw -> Processed',
    params={
        'config_bucket': 'us-central1-composer-env-c764de25-bucket',
        'config_file': 'data/pipeline_config.xlsx',
        'config_sheet': 'pipeline_config',
        'year': '{{ ds_nodash[:4] }}',
        'month': '{{ ds_nodash[4:6] }}', 
        'day': '{{ ds_nodash[6:8] }}',
        'hour': '{{ ts_nodash[8:10] }}'
    },
    tags=['production', 'hourly', 'pipeline']
) as dag:


    # Task 1: Generate Batch ID
    generate_id = PythonOperator(
        task_id='generate_batch_id',
        python_callable=generate_batch_id
    )

    # Build paths
    build_paths = PythonOperator(
        task_id='build_paths',
        python_callable=read_config_and_build_paths
    )


    def validate_files_and_audit(**context):
        """Validate files for naming convention, empty files, and log audit"""
        import re
        from datetime import datetime

        paths = context["ti"].xcom_pull(task_ids="build_paths")
        bucket_name = paths["bucket_name"]
        landing_path = paths["landing_path"]
        batch_id = paths["batch_id"]

        print(f"Validating files at: gs://{bucket_name}/{landing_path}")

        client = storage.Client()
        bucket = client.bucket(bucket_name)

        # List all files in landing path
        blobs = list(bucket.list_blobs(prefix=landing_path))

        # File validation results
        validation_results = {
            'total_files': 0,
            'valid_files': [],
            'invalid_files': [],
            'empty_files': [],
            'naming_violations': [],
            'audit_records': []
        }

        # File naming convention patterns
        naming_patterns = {
            'json': r'^[a-zA-Z0-9_]+\.json$',
            'csv': r'^[a-zA-Z0-9_]+\.csv$',
            'parquet': r'^[a-zA-Z0-9_]+\.parquet$'
        }

        for blob in blobs:
            if blob.name.endswith('/'):  # Skip directories
                continue

            validation_results['total_files'] += 1
            file_name = blob.name.split('/')[-1]
            file_extension = file_name.split('.')[-1].lower() if '.' in file_name else 'unknown'

            # Check 1: Empty file validation
            is_empty = blob.size == 0

            # Check 2: Naming convention validation
            naming_valid = False
            if file_extension in naming_patterns:
                naming_valid = bool(re.match(naming_patterns[file_extension], file_name))

            # Overall file validation
            is_valid = not is_empty and naming_valid

            # Create audit record
            audit_record = {
                'batch_id': batch_id,
                'file_path': blob.name,
                'file_name': file_name,
                'file_size': blob.size,
                'file_extension': file_extension,
                'is_empty': is_empty,
                'naming_valid': naming_valid,
                'is_valid': is_valid,
                'validation_timestamp': datetime.utcnow().isoformat(),
                'validation_errors': []
            }

            # Collect validation errors
            if is_empty:
                audit_record['validation_errors'].append('EMPTY_FILE')
                validation_results['empty_files'].append(file_name)

            if not naming_valid:
                audit_record['validation_errors'].append('NAMING_CONVENTION_VIOLATION')
                validation_results['naming_violations'].append(file_name)

            # Categorize files
            if is_valid:
                validation_results['valid_files'].append(file_name)
                print(f"✅ VALID: {file_name} (size: {blob.size} bytes)")
            else:
                validation_results['invalid_files'].append(file_name)
                print(f"❌ INVALID: {file_name} - Errors: {audit_record['validation_errors']}")

            validation_results['audit_records'].append(audit_record)

        # Summary logging
        print(f"\n=== FILE VALIDATION SUMMARY ===")
        print(f"Total Files: {validation_results['total_files']}")
        print(f"Valid Files: {len(validation_results['valid_files'])}")
        print(f"Invalid Files: {len(validation_results['invalid_files'])}")
        print(f"Empty Files: {len(validation_results['empty_files'])}")
        print(f"Naming Violations: {len(validation_results['naming_violations'])}")

        if validation_results['empty_files']:
            print(f"Empty Files: {validation_results['empty_files']}")
        if validation_results['naming_violations']:
            print(f"Naming Violations: {validation_results['naming_violations']}")

        return validation_results
    
    def write_audit_to_bq(**context):
        """Write file ingestion audit records to BigQuery"""
        from google.cloud import bigquery
        from datetime import datetime
        
        validation_results = context["ti"].xcom_pull(task_ids="validate_files")
        paths = context["ti"].xcom_pull(task_ids="build_paths")
        batch_id = paths["batch_id"]
        
        if not validation_results['audit_records']:
            print("No audit records to write")
            return
        
        # Initialize BigQuery client
        client = bigquery.Client()
        table_id = "cellular-client-476013-b5.data_audit.file_ingestion_audit"
        
        # Prepare BQ records
        bq_records = []
        for record in validation_results['audit_records']:
            # Determine overall status
            if record['is_valid']:
                overall_status = 'VALID'
            elif record['is_empty']:
                overall_status = 'EMPTY_FILE'
            elif not record['naming_valid']:
                overall_status = 'INVALID_NAME'
            else:
                overall_status = 'INVALID'
            
            bq_record = {
                'audit_id': str(uuid.uuid4()),
                'batch_id': batch_id,
                'table_name': 'employee_data',
                'source_file_path': record['file_path'],
                'source_file_name': record['file_name'],
                'file_size': record['file_size'],
                'is_empty': record['is_empty'],
                'is_valid_name': record['naming_valid'],
                'overall_status': overall_status,
                'created_timestamp': datetime.utcnow().isoformat()
            }
            bq_records.append(bq_record)
        
        # Insert into BigQuery
        errors = client.insert_rows_json(table_id, bq_records)
        
        if errors:
            print(f"BigQuery insert errors: {errors}")
            raise Exception(f"Failed to insert audit records: {errors}")
        
        print(f"Successfully inserted {len(bq_records)} audit records to BigQuery")
        print(f"Table: {table_id}")
        
        return {
            'bq_table': table_id,
            'records_inserted': len(bq_records),
            'batch_id': batch_id
        }

    # File validation and audit tasks
    validate_files = PythonOperator(
        task_id='validate_files',
        python_callable=validate_files_and_audit
    )
    
    write_bq_audit = PythonOperator(
        task_id='write_bq_audit',
        python_callable=write_audit_to_bq
    )

    def log_gcs_operator_paths(**context):
        """Log exact source and target paths for GCSToGCSOperator"""
        paths = context["ti"].xcom_pull(task_ids="build_paths")
        bucket_name = paths["bucket_name"]
        landing_path = paths["landing_path"]
        raw_path = paths["raw_path"]
        
        # Construct exact paths as GCS operator will see them
        source_bucket = bucket_name
        source_object = f"{landing_path}*"
        destination_bucket = bucket_name
        destination_object = raw_path
        
        print("=" * 60)
        print("GCSToGCSOperator Configuration:")
        print("=" * 60)
        print(f"Source Bucket: {source_bucket}")
        print(f"Source Object: {source_object}")
        print(f"Full Source Path: gs://{source_bucket}/{source_object}")
        print("")
        print(f"Destination Bucket: {destination_bucket}")
        print(f"Destination Object: {destination_object}")
        print(f"Full Destination Path: gs://{destination_bucket}/{destination_object}")
        print("")
        print(f"Move Object: True (will delete source after copy)")
        print("=" * 60)
        
        return {
            "source_full_path": f"gs://{source_bucket}/{source_object}",
            "destination_full_path": f"gs://{destination_bucket}/{destination_object}"
        }

    # Log GCS paths
    log_gcs_paths = PythonOperator(
        task_id='log_gcs_operator_paths',
        python_callable=log_gcs_operator_paths
    )

    def move_valid_files_only(**context):
        """Move only valid files to raw bucket"""
        validation_results = context["ti"].xcom_pull(task_ids="validate_files")
        paths = context["ti"].xcom_pull(task_ids="build_paths")
        
        if len(validation_results['valid_files']) == 0:
            print("No valid files to move. Skipping move operation.")
            return {"moved_files": [], "skipped_reason": "no_valid_files"}
        
        print(f"Moving {len(validation_results['valid_files'])} valid files")
        
        client = storage.Client()
        source_bucket_obj = client.bucket(paths["bucket_name"])
        dest_bucket_obj = client.bucket(paths["bucket_name"])
        
        moved_files = []
        
        # Move only valid files
        for valid_file in validation_results['valid_files']:
            # Find the full path of the valid file
            source_blob_name = None
            for audit_record in validation_results['audit_records']:
                if audit_record['file_name'] == valid_file and audit_record['is_valid']:
                    source_blob_name = audit_record['file_path']
                    break
            
            if source_blob_name:
                # Create destination path
                file_name = source_blob_name.split('/')[-1]
                dest_blob_name = paths["raw_path"] + file_name
                
                print(f"Moving: {source_blob_name} -> {dest_blob_name}")
                
                # Copy and delete
                source_blob = source_bucket_obj.blob(source_blob_name)
                source_bucket_obj.copy_blob(source_blob, dest_bucket_obj, dest_blob_name)
                source_blob.delete()
                
                moved_files.append({
                    'source': source_blob_name,
                    'destination': dest_blob_name,
                    'file_name': file_name
                })
        
        print(f"Successfully moved {len(moved_files)} valid files")
        return {"moved_files": moved_files, "moved_count": len(moved_files)}
    
    # Task 2: Move only valid files
    move_valid_files = PythonOperator(
        task_id='move_valid_files',
        python_callable=move_valid_files_only
    )

    # Task 3: Submit Dataproc job to process Raw -> Processed
    submit_dataproc_job = DataprocSubmitJobOperator(
        task_id='submit_dataproc_job',
        job={
            'reference': {'job_id': 'pipeline-{{ ti.xcom_pull(task_ids="build_paths")["batch_id"] }}'},
            'placement': {'cluster_name': '{{ ti.xcom_pull(task_ids="build_paths")["config"]["dataproc_cluster"] }}'},
            'pyspark_job': {
                'main_python_file_uri': '{{ ti.xcom_pull(task_ids="build_paths")["config"]["pyspark_job_uri"] }}',
                'args': [
                    '--input-path', 'gs://{{ ti.xcom_pull(task_ids="build_paths")["bucket_name"] }}/{{ ti.xcom_pull(task_ids="build_paths")["raw_path"] }}',
                    '--output-path', 'gs://{{ ti.xcom_pull(task_ids="build_paths")["bucket_name"] }}/{{ ti.xcom_pull(task_ids="build_paths")["processed_path"] }}'
                ]
            }
        },
        region='{{ ti.xcom_pull(task_ids="build_paths")["config"]["dataproc_region"] }}',
        project_id='{{ ti.xcom_pull(task_ids="build_paths")["config"]["project_id"] }}'
    )

    # Dependencies
    generate_id >> build_paths >> validate_files >> write_audit >> log_gcs_paths >> move_valid_files >> submit_dataproc_job