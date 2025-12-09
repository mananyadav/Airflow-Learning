# Generic Audit Table Design for Data Pipeline

## 1. PIPELINE_BATCH_AUDIT (Master Batch Tracking)

```sql
CREATE TABLE pipeline_batch_audit (
    batch_id STRING NOT NULL,
    dag_id STRING NOT NULL,
    dag_run_id STRING NOT NULL,
    pipeline_name STRING NOT NULL,
    source_name STRING NOT NULL,
    execution_date TIMESTAMP NOT NULL,
    batch_start_time TIMESTAMP NOT NULL,
    batch_end_time TIMESTAMP,
    batch_status STRING NOT NULL, -- RUNNING, SUCCESS, FAILED, PARTIAL_SUCCESS
    total_files_processed INT DEFAULT 0,
    valid_files_count INT DEFAULT 0,
    invalid_files_count INT DEFAULT 0,
    total_records_processed BIGINT DEFAULT 0,
    valid_records_count BIGINT DEFAULT 0,
    invalid_records_count BIGINT DEFAULT 0,
    error_message STRING,
    created_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
    updated_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);
```

## 2. FILE_AUDIT (File-Level Tracking)

```sql
CREATE TABLE file_audit (
    file_audit_id STRING NOT NULL, -- UUID
    batch_id STRING NOT NULL,
    file_path STRING NOT NULL,
    file_name STRING NOT NULL,
    file_size_bytes BIGINT NOT NULL,
    file_extension STRING,
    source_location STRING NOT NULL, -- landing, raw, processed, failed
    destination_location STRING,
    file_status STRING NOT NULL, -- VALID, INVALID, PROCESSED, FAILED
    validation_stage STRING NOT NULL, -- FILE_VALIDATION, DATA_QUALITY, PROCESSING
    validation_errors ARRAY<STRING>,
    total_records BIGINT DEFAULT 0,
    valid_records BIGINT DEFAULT 0,
    invalid_records BIGINT DEFAULT 0,
    processing_start_time TIMESTAMP,
    processing_end_time TIMESTAMP,
    created_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
    updated_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);
```

## 3. DATA_QUALITY_AUDIT (Record-Level DQ Issues)

```sql
CREATE TABLE data_quality_audit (
    dq_audit_id STRING NOT NULL, -- UUID
    batch_id STRING NOT NULL,
    file_audit_id STRING NOT NULL,
    record_id STRING, -- Optional: unique identifier from source record
    row_number BIGINT NOT NULL,
    dq_rule_name STRING NOT NULL,
    dq_rule_type STRING NOT NULL, -- NULL_CHECK, FORMAT_CHECK, RANGE_CHECK, DUPLICATE_CHECK
    column_name STRING,
    expected_value STRING,
    actual_value STRING,
    error_description STRING NOT NULL,
    severity STRING NOT NULL, -- CRITICAL, HIGH, MEDIUM, LOW
    record_status STRING NOT NULL, -- PASSED, FAILED, WARNING
    created_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);
```

## 4. PIPELINE_STAGE_AUDIT (Stage-Level Tracking)

```sql
CREATE TABLE pipeline_stage_audit (
    stage_audit_id STRING NOT NULL, -- UUID
    batch_id STRING NOT NULL,
    stage_name STRING NOT NULL, -- FILE_VALIDATION, FILE_MOVE, DATA_QUALITY, SPARK_PROCESSING
    stage_type STRING NOT NULL, -- VALIDATION, TRANSFORMATION, LOAD
    stage_status STRING NOT NULL, -- RUNNING, SUCCESS, FAILED, SKIPPED
    stage_start_time TIMESTAMP NOT NULL,
    stage_end_time TIMESTAMP,
    input_count BIGINT DEFAULT 0,
    output_count BIGINT DEFAULT 0,
    error_count BIGINT DEFAULT 0,
    stage_config JSON, -- Stage-specific configuration
    error_message STRING,
    created_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);
```

## 5. AUDIT_SUMMARY_VIEW (Reporting View)

```sql
CREATE VIEW audit_summary_view AS
SELECT 
    pba.batch_id,
    pba.dag_id,
    pba.pipeline_name,
    pba.source_name,
    pba.execution_date,
    pba.batch_status,
    pba.total_files_processed,
    pba.valid_files_count,
    pba.invalid_files_count,
    pba.total_records_processed,
    pba.valid_records_count,
    pba.invalid_records_count,
    
    -- File-level aggregations
    COUNT(DISTINCT fa.file_audit_id) as total_files_audited,
    COUNT(DISTINCT CASE WHEN fa.file_status = 'VALID' THEN fa.file_audit_id END) as files_passed_validation,
    COUNT(DISTINCT CASE WHEN fa.file_status = 'INVALID' THEN fa.file_audit_id END) as files_failed_validation,
    
    -- DQ aggregations
    COUNT(DISTINCT dqa.dq_audit_id) as total_dq_issues,
    COUNT(DISTINCT CASE WHEN dqa.severity = 'CRITICAL' THEN dqa.dq_audit_id END) as critical_dq_issues,
    COUNT(DISTINCT CASE WHEN dqa.severity = 'HIGH' THEN dqa.dq_audit_id END) as high_dq_issues,
    
    -- Stage aggregations
    COUNT(DISTINCT psa.stage_audit_id) as total_stages,
    COUNT(DISTINCT CASE WHEN psa.stage_status = 'SUCCESS' THEN psa.stage_audit_id END) as successful_stages,
    COUNT(DISTINCT CASE WHEN psa.stage_status = 'FAILED' THEN psa.stage_audit_id END) as failed_stages

FROM pipeline_batch_audit pba
LEFT JOIN file_audit fa ON pba.batch_id = fa.batch_id
LEFT JOIN data_quality_audit dqa ON fa.file_audit_id = dqa.file_audit_id
LEFT JOIN pipeline_stage_audit psa ON pba.batch_id = psa.batch_id
GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12;
```

## Design Benefits:

### ✅ **Hierarchical Structure**
- **Batch Level**: Overall pipeline execution
- **File Level**: Individual file processing
- **Record Level**: Data quality issues
- **Stage Level**: Pipeline step tracking

### ✅ **Separation of Concerns**
- **File validation** issues in FILE_AUDIT
- **Data quality** issues in DATA_QUALITY_AUDIT
- **Pipeline execution** in PIPELINE_STAGE_AUDIT

### ✅ **Flexible & Extensible**
- **JSON columns** for stage-specific config
- **ARRAY columns** for multiple errors
- **Generic status** fields for different use cases

### ✅ **Reporting Ready**
- **Summary view** for dashboards
- **Aggregated metrics** at all levels
- **Time-based** tracking for SLA monitoring

## Usage in Your Pipeline:

1. **Start**: Insert into PIPELINE_BATCH_AUDIT
2. **File Validation**: Insert/Update FILE_AUDIT
3. **Move Files**: Update FILE_AUDIT with destination
4. **Data Quality**: Insert into DATA_QUALITY_AUDIT
5. **Processing**: Insert into PIPELINE_STAGE_AUDIT
6. **End**: Update PIPELINE_BATCH_AUDIT with final status

This design provides complete traceability from batch → file → record level with flexible reporting capabilities.