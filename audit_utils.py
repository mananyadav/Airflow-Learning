"""
Generic Audit Utilities for Data Pipeline
Handles writing to BigQuery audit tables
"""

from google.cloud import bigquery
from datetime import datetime
import uuid
import json
from typing import Dict, List, Any

class PipelineAuditor:
    """Generic auditor for data pipeline stages"""
    
    def __init__(self, project_id: str, dataset_id: str = "data_audit"):
        self.client = bigquery.Client(project=project_id)
        self.project_id = project_id
        self.dataset_id = dataset_id
    
    def start_batch_audit(self, batch_id: str, dag_id: str, dag_run_id: str, 
                         pipeline_name: str, source_name: str) -> str:
        """Start batch audit record"""
        
        batch_record = {
            "batch_id": batch_id,
            "dag_id": dag_id,
            "dag_run_id": dag_run_id,
            "pipeline_name": pipeline_name,
            "source_name": source_name,
            "execution_date": datetime.utcnow().isoformat(),
            "batch_start_time": datetime.utcnow().isoformat(),
            "batch_status": "RUNNING",
            "created_timestamp": datetime.utcnow().isoformat()
        }
        
        table_id = f"{self.project_id}.{self.dataset_id}.pipeline_batch_audit"
        errors = self.client.insert_rows_json(table_id, [batch_record])
        
        if errors:
            raise Exception(f"Failed to insert batch audit: {errors}")
        
        print(f"Started batch audit: {batch_id}")
        return batch_id
    
    def update_batch_audit(self, batch_id: str, status: str, 
                          total_files: int = 0, valid_files: int = 0, 
                          invalid_files: int = 0, total_records: int = 0,
                          valid_records: int = 0, invalid_records: int = 0,
                          error_message: str = None):
        """Update batch audit with final results"""
        
        update_query = f"""
        UPDATE `{self.project_id}.{self.dataset_id}.pipeline_batch_audit`
        SET 
            batch_end_time = CURRENT_TIMESTAMP(),
            batch_status = @status,
            total_files_processed = @total_files,
            valid_files_count = @valid_files,
            invalid_files_count = @invalid_files,
            total_records_processed = @total_records,
            valid_records_count = @valid_records,
            invalid_records_count = @invalid_records,
            error_message = @error_message,
            updated_timestamp = CURRENT_TIMESTAMP()
        WHERE batch_id = @batch_id
        """
        
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("batch_id", "STRING", batch_id),
                bigquery.ScalarQueryParameter("status", "STRING", status),
                bigquery.ScalarQueryParameter("total_files", "INT64", total_files),
                bigquery.ScalarQueryParameter("valid_files", "INT64", valid_files),
                bigquery.ScalarQueryParameter("invalid_files", "INT64", invalid_files),
                bigquery.ScalarQueryParameter("total_records", "INT64", total_records),
                bigquery.ScalarQueryParameter("valid_records", "INT64", valid_records),
                bigquery.ScalarQueryParameter("invalid_records", "INT64", invalid_records),
                bigquery.ScalarQueryParameter("error_message", "STRING", error_message),
            ]
        )
        
        query_job = self.client.query(update_query, job_config=job_config)
        query_job.result()
        
        print(f"Updated batch audit: {batch_id} - Status: {status}")
    
    def log_file_audit(self, batch_id: str, file_path: str, file_name: str,
                      file_size: int, file_extension: str, source_location: str,
                      file_status: str, validation_stage: str,
                      validation_errors: List[str] = None,
                      destination_location: str = None) -> str:
        """Log file audit record"""
        
        file_audit_id = str(uuid.uuid4())
        
        file_record = {
            "file_audit_id": file_audit_id,
            "batch_id": batch_id,
            "file_path": file_path,
            "file_name": file_name,
            "file_size_bytes": file_size,
            "file_extension": file_extension,
            "source_location": source_location,
            "destination_location": destination_location,
            "file_status": file_status,
            "validation_stage": validation_stage,
            "validation_errors": validation_errors or [],
            "processing_start_time": datetime.utcnow().isoformat(),
            "created_timestamp": datetime.utcnow().isoformat()
        }
        
        table_id = f"{self.project_id}.{self.dataset_id}.file_audit"
        errors = self.client.insert_rows_json(table_id, [file_record])
        
        if errors:
            raise Exception(f"Failed to insert file audit: {errors}")
        
        print(f"Logged file audit: {file_name} - Status: {file_status}")
        return file_audit_id
    
    def log_data_quality_issues(self, batch_id: str, file_audit_id: str,
                               dq_issues: List[Dict[str, Any]]):
        """Log data quality issues for records"""
        
        dq_records = []
        for issue in dq_issues:
            dq_record = {
                "dq_audit_id": str(uuid.uuid4()),
                "batch_id": batch_id,
                "file_audit_id": file_audit_id,
                "record_id": issue.get("record_id"),
                "row_number": issue.get("row_number", 0),
                "dq_rule_name": issue.get("rule_name"),
                "dq_rule_type": issue.get("rule_type"),
                "column_name": issue.get("column_name"),
                "expected_value": str(issue.get("expected_value", "")),
                "actual_value": str(issue.get("actual_value", "")),
                "error_description": issue.get("error_description"),
                "severity": issue.get("severity", "MEDIUM"),
                "record_status": issue.get("record_status", "FAILED"),
                "created_timestamp": datetime.utcnow().isoformat()
            }
            dq_records.append(dq_record)
        
        if dq_records:
            table_id = f"{self.project_id}.{self.dataset_id}.data_quality_audit"
            errors = self.client.insert_rows_json(table_id, dq_records)
            
            if errors:
                raise Exception(f"Failed to insert DQ audit: {errors}")
            
            print(f"Logged {len(dq_records)} data quality issues")
    
    def log_stage_audit(self, batch_id: str, stage_name: str, stage_type: str,
                       stage_status: str, input_count: int = 0, 
                       output_count: int = 0, error_count: int = 0,
                       stage_config: Dict = None, error_message: str = None) -> str:
        """Log pipeline stage audit"""
        
        stage_audit_id = str(uuid.uuid4())
        
        stage_record = {
            "stage_audit_id": stage_audit_id,
            "batch_id": batch_id,
            "stage_name": stage_name,
            "stage_type": stage_type,
            "stage_status": stage_status,
            "stage_start_time": datetime.utcnow().isoformat(),
            "stage_end_time": datetime.utcnow().isoformat() if stage_status != "RUNNING" else None,
            "input_count": input_count,
            "output_count": output_count,
            "error_count": error_count,
            "stage_config": json.dumps(stage_config) if stage_config else None,
            "error_message": error_message,
            "created_timestamp": datetime.utcnow().isoformat()
        }
        
        table_id = f"{self.project_id}.{self.dataset_id}.pipeline_stage_audit"
        errors = self.client.insert_rows_json(table_id, [stage_record])
        
        if errors:
            raise Exception(f"Failed to insert stage audit: {errors}")
        
        print(f"Logged stage audit: {stage_name} - Status: {stage_status}")
        return stage_audit_id