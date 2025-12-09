"""
Single Table Audit Utility
Simple auditing with one universal table
"""

from google.cloud import bigquery
from datetime import datetime
import uuid
import json
from typing import Dict, List, Any, Optional

class SingleAuditor:
    """Single table auditor for all pipeline events"""
    
    def __init__(self, project_id: str, dataset_id: str = "data_audit"):
        self.client = bigquery.Client(project=project_id)
        self.table_id = f"{project_id}.{dataset_id}.pipeline_audit"
    
    def log_batch_start(self, batch_id: str, dag_id: str, dag_run_id: str, 
                       pipeline_name: str, source_name: str) -> str:
        """Log batch start"""
        return self._log_audit(
            batch_id=batch_id,
            dag_id=dag_id,
            dag_run_id=dag_run_id,
            audit_level="BATCH",
            audit_type="PROCESSING",
            entity_name=pipeline_name,
            status="RUNNING",
            audit_data={
                "pipeline_name": pipeline_name,
                "source_name": source_name,
                "execution_date": datetime.utcnow().isoformat()
            }
        )
    
    def log_file_validation(self, batch_id: str, dag_id: str, dag_run_id: str,
                           file_name: str, file_path: str, file_size: int,
                           is_valid: bool, validation_errors: List[str] = None,
                           parent_audit_id: str = None) -> str:
        """Log file validation result"""
        return self._log_audit(
            batch_id=batch_id,
            dag_id=dag_id,
            dag_run_id=dag_run_id,
            audit_level="FILE",
            audit_type="VALIDATION",
            entity_name=file_name,
            entity_path=file_path,
            parent_audit_id=parent_audit_id,
            status="SUCCESS" if is_valid else "FAILED",
            error_code="VALIDATION_FAILED" if not is_valid else None,
            audit_data={
                "file_size": file_size,
                "file_extension": file_name.split('.')[-1] if '.' in file_name else 'unknown',
                "validation_errors": validation_errors or [],
                "is_valid": is_valid
            }
        )
    
    def log_file_move(self, batch_id: str, dag_id: str, dag_run_id: str,
                     file_name: str, source_path: str, dest_path: str,
                     move_status: str, parent_audit_id: str = None) -> str:
        """Log file move operation"""
        return self._log_audit(
            batch_id=batch_id,
            dag_id=dag_id,
            dag_run_id=dag_run_id,
            audit_level="FILE",
            audit_type="MOVE",
            entity_name=file_name,
            entity_path=dest_path,
            parent_audit_id=parent_audit_id,
            status=move_status,
            audit_data={
                "source_path": source_path,
                "destination_path": dest_path,
                "move_type": "VALID_FILES" if "raw" in dest_path else "FAILED_FILES"
            }
        )
    
    def log_dq_issue(self, batch_id: str, dag_id: str, dag_run_id: str,
                    file_name: str, row_number: int, dq_rule: str,
                    column_name: str, error_description: str,
                    severity: str = "MEDIUM", parent_audit_id: str = None) -> str:
        """Log data quality issue"""
        return self._log_audit(
            batch_id=batch_id,
            dag_id=dag_id,
            dag_run_id=dag_run_id,
            audit_level="RECORD",
            audit_type="DQ_CHECK",
            entity_name=f"{file_name}_row_{row_number}",
            parent_audit_id=parent_audit_id,
            status="FAILED",
            error_code=dq_rule,
            error_message=error_description,
            audit_data={
                "row_number": row_number,
                "column_name": column_name,
                "dq_rule": dq_rule,
                "severity": severity,
                "file_name": file_name
            }
        )
    
    def log_stage_execution(self, batch_id: str, dag_id: str, dag_run_id: str,
                           stage_name: str, stage_status: str,
                           input_count: int = 0, output_count: int = 0,
                           error_count: int = 0, stage_config: Dict = None,
                           parent_audit_id: str = None) -> str:
        """Log pipeline stage execution"""
        return self._log_audit(
            batch_id=batch_id,
            dag_id=dag_id,
            dag_run_id=dag_run_id,
            audit_level="STAGE",
            audit_type="PROCESSING",
            entity_name=stage_name,
            parent_audit_id=parent_audit_id,
            status=stage_status,
            input_count=input_count,
            output_count=output_count,
            error_count=error_count,
            audit_data={
                "stage_config": stage_config or {},
                "processing_time": datetime.utcnow().isoformat()
            }
        )
    
    def _log_audit(self, batch_id: str, dag_id: str, dag_run_id: str,
                   audit_level: str, audit_type: str, entity_name: str,
                   status: str, parent_audit_id: Optional[str] = None,
                   entity_path: Optional[str] = None, 
                   error_code: Optional[str] = None,
                   error_message: Optional[str] = None,
                   input_count: int = 0, output_count: int = 0,
                   error_count: int = 0, audit_data: Optional[Dict] = None) -> str:
        """Internal method to log audit record"""
        
        audit_id = str(uuid.uuid4())
        
        record = {
            "audit_id": audit_id,
            "batch_id": batch_id,
            "dag_id": dag_id,
            "dag_run_id": dag_run_id,
            "audit_level": audit_level,
            "audit_type": audit_type,
            "entity_name": entity_name,
            "entity_path": entity_path,
            "parent_audit_id": parent_audit_id,
            "status": status,
            "error_code": error_code,
            "error_message": error_message,
            "input_count": input_count,
            "output_count": output_count,
            "error_count": error_count,
            "audit_data": json.dumps(audit_data) if audit_data else None,
            "start_time": datetime.utcnow().isoformat(),
            "created_timestamp": datetime.utcnow().isoformat()
        }
        
        errors = self.client.insert_rows_json(self.table_id, [record])
        
        if errors:
            raise Exception(f"Failed to insert audit record: {errors}")
        
        print(f"✅ Audit logged: {audit_level}/{audit_type} - {entity_name} - {status}")
        return audit_id

# Usage in your DAG:
def log_audit_example(**context):
    """Example of using single auditor in DAG"""
    auditor = SingleAuditor("your-project-id")
    
    batch_id = context["ti"].xcom_pull(task_ids="generate_batch_id")
    dag_id = context["dag"].dag_id
    dag_run_id = context["dag_run"].run_id
    
    # Log batch start
    batch_audit_id = auditor.log_batch_start(
        batch_id=batch_id,
        dag_id=dag_id,
        dag_run_id=dag_run_id,
        pipeline_name="hourly_data_pipeline",
        source_name="employee_data"
    )
    
    # Log file validation
    file_audit_id = auditor.log_file_validation(
        batch_id=batch_id,
        dag_id=dag_id,
        dag_run_id=dag_run_id,
        file_name="employee_data.json",
        file_path="gs://bucket/landing/employee_data.json",
        file_size=1024,
        is_valid=True,
        parent_audit_id=batch_audit_id
    )
    
    return {"batch_audit_id": batch_audit_id, "file_audit_id": file_audit_id}