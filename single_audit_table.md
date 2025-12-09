# Single Audit Table Design

## PIPELINE_AUDIT (Single Universal Table)

```sql
CREATE TABLE pipeline_audit (
    audit_id STRING NOT NULL, -- UUID
    batch_id STRING NOT NULL,
    dag_id STRING NOT NULL,
    dag_run_id STRING NOT NULL,
    
    -- Audit Level (determines what this record represents)
    audit_level STRING NOT NULL, -- BATCH, FILE, RECORD, STAGE
    audit_type STRING NOT NULL, -- VALIDATION, PROCESSING, DQ_CHECK, MOVE
    
    -- Universal identifiers
    entity_name STRING, -- file_name, stage_name, record_id
    entity_path STRING, -- file_path, stage_path
    parent_audit_id STRING, -- Links to parent record
    
    -- Status and Results
    status STRING NOT NULL, -- RUNNING, SUCCESS, FAILED, INVALID
    error_code STRING,
    error_message STRING,
    
    -- Metrics (use based on audit_level)
    input_count BIGINT DEFAULT 0,
    output_count BIGINT DEFAULT 0,
    error_count BIGINT DEFAULT 0,
    
    -- Flexible data storage
    audit_data JSON, -- Store level-specific data
    
    -- Timestamps
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    created_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);
```

## Usage Examples:

### Batch Level Record:
```json
{
    "audit_level": "BATCH",
    "audit_type": "PROCESSING",
    "entity_name": "hourly_data_pipeline",
    "status": "RUNNING",
    "audit_data": {
        "pipeline_name": "hourly_data_pipeline",
        "source_name": "employee_data",
        "execution_date": "2025-11-28T13:00:00Z"
    }
}
```

### File Level Record:
```json
{
    "audit_level": "FILE",
    "audit_type": "VALIDATION",
    "entity_name": "employee_data.json",
    "entity_path": "gs://bucket/landing/employee_data.json",
    "parent_audit_id": "batch_audit_id",
    "status": "INVALID",
    "error_code": "EMPTY_FILE",
    "audit_data": {
        "file_size": 0,
        "file_extension": "json",
        "validation_errors": ["EMPTY_FILE", "NAMING_VIOLATION"]
    }
}
```

### Record Level DQ:
```json
{
    "audit_level": "RECORD",
    "audit_type": "DQ_CHECK",
    "entity_name": "row_123",
    "parent_audit_id": "file_audit_id",
    "status": "FAILED",
    "error_code": "NULL_VALUE",
    "audit_data": {
        "row_number": 123,
        "column_name": "employee_id",
        "dq_rule": "NOT_NULL",
        "expected_value": "NOT NULL",
        "actual_value": null,
        "severity": "CRITICAL"
    }
}
```

### Stage Level Record:
```json
{
    "audit_level": "STAGE",
    "audit_type": "PROCESSING",
    "entity_name": "spark_processing",
    "parent_audit_id": "batch_audit_id",
    "status": "SUCCESS",
    "input_count": 1000,
    "output_count": 950,
    "error_count": 50,
    "audit_data": {
        "stage_config": {"memory": "4g", "cores": 2},
        "processing_time_seconds": 120
    }
}
```

## Simplified Audit Utility:

```python
class SingleTableAuditor:
    def __init__(self, project_id: str, dataset_id: str = "data_audit"):
        self.client = bigquery.Client(project=project_id)
        self.table_id = f"{project_id}.{dataset_id}.pipeline_audit"
    
    def log_audit(self, batch_id: str, dag_id: str, dag_run_id: str,
                  audit_level: str, audit_type: str, entity_name: str,
                  status: str, parent_audit_id: str = None,
                  entity_path: str = None, error_code: str = None,
                  error_message: str = None, input_count: int = 0,
                  output_count: int = 0, error_count: int = 0,
                  audit_data: dict = None) -> str:
        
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
            raise Exception(f"Failed to insert audit: {errors}")
        
        return audit_id
```

## Benefits of Single Table:
- ✅ **Simple Schema**: One table to manage
- ✅ **Easy Queries**: All data in one place
- ✅ **Flexible**: JSON field for custom data
- ✅ **Hierarchical**: parent_audit_id links records
- ✅ **Universal**: Handles all audit types

## Trade-offs:
- ❌ **Large Table**: Can grow very large with record-level DQ
- ❌ **Mixed Data**: Different audit levels in same table
- ❌ **Query Performance**: May need partitioning for scale

**Recommendation**: Start with single table, partition by `batch_id` and `created_timestamp` for performance.