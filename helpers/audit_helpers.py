"""
Audit Helper Functions
Modular audit functions for different audit targets
"""

import uuid
from datetime import datetime
from typing import Dict, List
from google.cloud import bigquery

class AuditManager:
    """Manages different types of audit logging"""
    
    def __init__(self, project_id: str, dataset_id: str = "data_audit"):
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.bq_client = bigquery.Client()
    
    def write_file_ingestion_audit(self, validation_results: Dict, batch_id: str, table_name: str = "employee_data") -> Dict:
        """Write file ingestion audit to BigQuery"""
        table_id = f"{self.project_id}.{self.dataset_id}.file_ingestion_audit"
        
        bq_records = []
        for record in validation_results.get('audit_records', []):
            # Determine overall status from validation results
            overall_status = self._determine_file_status(record)
            
            bq_record = {
                'audit_id': str(uuid.uuid4()),
                'batch_id': batch_id,
                'table_name': table_name,
                'source_file_path': record['file_path'],
                'source_file_name': record['file_name'],
                'file_size': record['file_size'],
                'is_empty': 'EMPTY_FILE' in record.get('validation_errors', []),
                'is_valid_name': 'NAMING_CONVENTION_VIOLATION' not in record.get('validation_errors', []),
                'overall_status': overall_status,
                'created_timestamp': datetime.utcnow().isoformat()
            }
            bq_records.append(bq_record)
        
        # Insert to BigQuery
        errors = self.bq_client.insert_rows_json(table_id, bq_records)
        
        if errors:
            raise Exception(f"Failed to insert audit records: {errors}")
        
        print(f"Successfully inserted {len(bq_records)} file audit records to BigQuery")
        return {
            'bq_table': table_id,
            'records_inserted': len(bq_records),
            'batch_id': batch_id
        }
    
    def write_data_quality_audit(self, dq_results: List[Dict], batch_id: str, file_audit_id: str) -> Dict:
        """Write data quality audit records"""
        table_id = f"{self.project_id}.{self.dataset_id}.data_quality_audit"
        
        bq_records = []
        for dq_issue in dq_results:
            bq_record = {
                'dq_audit_id': str(uuid.uuid4()),
                'batch_id': batch_id,
                'file_audit_id': file_audit_id,
                'record_id': dq_issue.get('record_id'),
                'row_number': dq_issue.get('row_number', 0),
                'dq_rule_name': dq_issue.get('rule_name'),
                'dq_rule_type': dq_issue.get('rule_type'),
                'column_name': dq_issue.get('column_name'),
                'expected_value': str(dq_issue.get('expected_value', '')),
                'actual_value': str(dq_issue.get('actual_value', '')),
                'error_description': dq_issue.get('error_description'),
                'severity': dq_issue.get('severity', 'MEDIUM'),
                'record_status': dq_issue.get('record_status', 'FAILED'),
                'created_timestamp': datetime.utcnow().isoformat()
            }
            bq_records.append(bq_record)
        
        errors = self.bq_client.insert_rows_json(table_id, bq_records)
        
        if errors:
            raise Exception(f"Failed to insert DQ audit records: {errors}")
        
        print(f"Successfully inserted {len(bq_records)} DQ audit records to BigQuery")
        return {
            'bq_table': table_id,
            'records_inserted': len(bq_records),
            'batch_id': batch_id
        }
    
    def _determine_file_status(self, record: Dict) -> str:
        """Determine overall file status from validation results"""
        if record.get('is_valid', False):
            return 'VALID'
        elif 'EMPTY_FILE' in record.get('validation_errors', []):
            return 'EMPTY_FILE'
        elif 'NAMING_CONVENTION_VIOLATION' in record.get('validation_errors', []):
            return 'INVALID_NAME'
        else:
            return 'INVALID'

# Standalone audit functions for backward compatibility
def write_file_audit_to_bq(validation_results: Dict, batch_id: str, project_id: str, 
                          dataset_id: str = "data_audit", table_name: str = "employee_data") -> Dict:
    """Standalone function to write file audit"""
    audit_manager = AuditManager(project_id, dataset_id)
    return audit_manager.write_file_ingestion_audit(validation_results, batch_id, table_name)

def write_dq_audit_to_bq(dq_results: List[Dict], batch_id: str, file_audit_id: str, 
                        project_id: str, dataset_id: str = "data_audit") -> Dict:
    """Standalone function to write DQ audit"""
    audit_manager = AuditManager(project_id, dataset_id)
    return audit_manager.write_data_quality_audit(dq_results, batch_id, file_audit_id)