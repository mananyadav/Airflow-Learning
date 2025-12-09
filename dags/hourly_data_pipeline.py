import datetime
import uuid
import json
from airflow import models
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from google.cloud import storage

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

    def generate_batch_id(**context):
        """Task 1: Generate BatchID = daguniqueidentifier_uuid"""
        dag_id = context["dag"].dag_id
        run_id = context["dag_run"].run_id
        batch_uuid = str(uuid.uuid4())[:8]

        batch_id = f"{dag_id}_{run_id}_{batch_uuid}"
        print(f"Generated Batch ID: {batch_id}")
        
        return batch_id

    def read_config_and_build_paths(**context):
        """Read config from Excel and build dynamic paths with date/hour"""
        import pandas as pd
        import io
        
        # Get date parameters
        year = context["params"]["year"]
        month = context["params"]["month"]
        day = context["params"]["day"]
        hour = context["params"]["hour"]
        batch_id = context["ti"].xcom_pull(task_ids="generate_batch_id")
        
        # Read Excel config
        config_bucket = context["params"]["config_bucket"]
        config_file = context["params"]["config_file"]
        config_sheet = context["params"]["config_sheet"]
        
        print(f"Reading Excel config from gs://{config_bucket}/{config_file}")
        
        client = storage.Client()
        bucket = client.bucket(config_bucket)
        blob = bucket.blob(config_file)
        
        # Download Excel file to memory
        excel_data = blob.download_as_bytes()
        
        # Read Excel using pandas
        df = pd.read_excel(io.BytesIO(excel_data), sheet_name=config_sheet)
        
        # Convert first row to config dict (assuming key-value pairs)
        config = {}
        for _, row in df.iterrows():
            config[row['config_key']] = row['config_value']
        
        print(f"Loaded config: {config}")
        
        # Build paths
        bucket_name = config["bucket_name"]
        source_name = config["source_name"]
        
        landing_path = f"{config['landing_folder']}/source={source_name}/Year={year}/Month={month}/Day={day}/Hour={hour}/"
        raw_path = f"{config['raw_folder']}/source={source_name}/Year={year}/Month={month}/Day={day}/Hour={hour}/{batch_id}/"
        processed_path = f"{config['processed_folder']}/source={source_name}/Year={year}/Month={month}/Day={day}/Hour={hour}/"
        
        paths = {
            "bucket_name": bucket_name,
            "landing_path": landing_path,
            "raw_path": raw_path,
            "processed_path": processed_path,
            "batch_id": batch_id,
            "config": config
        }
        
        print(f"Paths built for batch {batch_id}:")
        print(f"  Landing: gs://{bucket_name}/{landing_path}")
        print(f"  Raw: gs://{bucket_name}/{raw_path}")
        print(f"  Processed: gs://{bucket_name}/{processed_path}")
        
        return paths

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
    
    def write_audit_records(**context):
        """Write audit records to GCS audit location"""
        import json
        from datetime import datetime
        
        validation_results = context["ti"].xcom_pull(task_ids="validate_files")
        paths = context["ti"].xcom_pull(task_ids="build_paths")
        batch_id = paths["batch_id"]
        
        if not validation_results['audit_records']:
            print("No audit records to write")
            return
        
        # Create audit file path
        audit_timestamp = datetime.utcnow().strftime('%Y%m%d_%H%M%S')
        audit_file_name = f"file_validation_audit_{batch_id}_{audit_timestamp}.json"
        audit_path = f"audit/file_validation/{audit_file_name}"
        
        # Prepare audit data
        audit_data = {
            'batch_id': batch_id,
            'audit_timestamp': datetime.utcnow().isoformat(),
            'summary': {
                'total_files': validation_results['total_files'],
                'valid_files_count': len(validation_results['valid_files']),
                'invalid_files_count': len(validation_results['invalid_files']),
                'empty_files_count': len(validation_results['empty_files']),
                'naming_violations_count': len(validation_results['naming_violations'])
            },
            'records': validation_results['audit_records']
        }
        
        # Write to GCS
        client = storage.Client()
        bucket = client.bucket(paths["bucket_name"])
        blob = bucket.blob(audit_path)
        blob.upload_from_string(json.dumps(audit_data, indent=2))
        
        print(f"Audit records written to: gs://{paths['bucket_name']}/{audit_path}")
        print(f"Total audit records: {len(validation_results['audit_records'])}")
        
        return {
            'audit_file_path': f"gs://{paths['bucket_name']}/{audit_path}",
            'audit_records_count': len(validation_results['audit_records'])
        }

    # File validation and audit tasks
    validate_files = PythonOperator(
        task_id='validate_files',
        python_callable=validate_files_and_audit
    )
    
    write_audit = PythonOperator(
        task_id='write_audit_records',
        python_callable=write_audit_records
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