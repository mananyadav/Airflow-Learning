-- BigQuery Table Schema for File Ingestion Audit

CREATE TABLE `cellular-client-476013-b5.data_audit.file_ingestion_audit` (
    audit_id STRING NOT NULL,
    batch_id STRING NOT NULL,
    table_name STRING NOT NULL,
    source_file_path STRING NOT NULL,
    source_file_name STRING NOT NULL,
    file_size INT64 NOT NULL,
    is_empty BOOLEAN NOT NULL,
    is_valid_name BOOLEAN NOT NULL,
    overall_status STRING NOT NULL,
    created_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(created_timestamp)
CLUSTER BY batch_id, overall_status;