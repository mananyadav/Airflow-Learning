"""
DAG Factory for Template-based Pipeline Creation
"""

from airflow.operators.python import PythonOperator
from google.cloud import storage
from helpers.file_validators import get_basic_validator, get_comprehensive_validator, get_custom_validator
from helpers.audit_helpers import write_file_audit_to_bq
from typing import Dict, List, Optional

class PipelineTemplate:
    """Template for creating standardized data pipelines"""
    
    def __init__(self, dag_instance, project_id: str, dataset_id: str = "data_audit"):
        self.dag = dag_instance
        self.project_id = project_id
        self.dataset_id = dataset_id
    
    def create_file_validation_task(self, task_id: str = "validate_files", 
                                   validation_type: str = "basic",
                                   custom_rules: Optional[Dict] = None,
                                   enabled_rules: Optional[List[str]] = None) -> PythonOperator:
        """Create configurable file validation task"""
        
        def validate_files_configurable(**context):
            """Configurable file validation function"""
            paths = context["ti"].xcom_pull(task_ids="build_paths")
            bucket_name = paths["bucket_name"]
            landing_path = paths["landing_path"]
            batch_id = paths["batch_id"]
            
            print(f"Validating files at: gs://{bucket_name}/{landing_path}")
            print(f"Validation type: {validation_type}")
            print(f"Enabled rules: {enabled_rules}")
            
            # Get appropriate validator
            if validation_type == "basic":
                validator = get_basic_validator()
            elif validation_type == "comprehensive":
                validator = get_comprehensive_validator()
            elif validation_type == "custom" and custom_rules:
                validator = get_custom_validator(custom_rules)
            else:
                validator = get_basic_validator()  # fallback
            
            client = storage.Client()
            bucket = client.bucket(bucket_name)
            blobs = list(bucket.list_blobs(prefix=landing_path))
            
            # Validation results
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
                
                # Validate using configured validator
                audit_record = validator.validate_file(blob, batch_id, enabled_rules)
                validation_results['audit_records'].append(audit_record)
                
                # Categorize files
                file_name = audit_record['file_name']
                if audit_record['is_valid']:
                    validation_results['valid_files'].append(file_name)
                    print(f"✅ VALID: {file_name}")
                else:
                    validation_results['invalid_files'].append(file_name)
                    print(f"❌ INVALID: {file_name} - Errors: {audit_record['validation_errors']}")
            
            print(f"\\n=== VALIDATION SUMMARY ===")
            print(f"Total Files: {validation_results['total_files']}")
            print(f"Valid Files: {len(validation_results['valid_files'])}")
            print(f"Invalid Files: {len(validation_results['invalid_files'])}")
            
            return validation_results
        
        return PythonOperator(
            task_id=task_id,
            python_callable=validate_files_configurable,
            dag=self.dag
        )
    
    def create_audit_task(self, task_id: str = "write_audit", 
                         audit_type: str = "file_ingestion",
                         table_name: str = "employee_data") -> PythonOperator:
        """Create configurable audit task"""
        
        def write_audit_configurable(**context):
            """Configurable audit writing function"""
            validation_results = context["ti"].xcom_pull(task_ids="validate_files")
            paths = context["ti"].xcom_pull(task_ids="build_paths")
            batch_id = paths["batch_id"]
            
            if audit_type == "file_ingestion":
                return write_file_audit_to_bq(
                    validation_results=validation_results,
                    batch_id=batch_id,
                    project_id=self.project_id,
                    dataset_id=self.dataset_id,
                    table_name=table_name
                )
            else:
                print(f"Audit type '{audit_type}' not implemented")
                return {}
        
        return PythonOperator(
            task_id=task_id,
            python_callable=write_audit_configurable,
            dag=self.dag
        )
    
    def create_file_move_task(self, task_id: str = "move_files", 
                             move_strategy: str = "valid_only") -> PythonOperator:
        """Create configurable file move task"""
        
        def move_files_configurable(**context):
            """Configurable file move function"""
            validation_results = context["ti"].xcom_pull(task_ids="validate_files")
            paths = context["ti"].xcom_pull(task_ids="build_paths")
            
            if move_strategy == "valid_only":
                # Move only valid files
                files_to_move = validation_results['valid_files']
                print(f"Moving {len(files_to_move)} valid files only")
            elif move_strategy == "all":
                # Move all files
                files_to_move = [record['file_name'] for record in validation_results['audit_records']]
                print(f"Moving all {len(files_to_move)} files")
            else:
                print(f"Unknown move strategy: {move_strategy}")
                return {}
            
            # Implement actual file move logic here
            moved_files = []
            for file_name in files_to_move:
                # Add your file move implementation
                moved_files.append(file_name)
                print(f"Moved: {file_name}")
            
            return {"moved_files": moved_files, "move_count": len(moved_files)}
        
        return PythonOperator(
            task_id=task_id,
            python_callable=move_files_configurable,
            dag=self.dag
        )