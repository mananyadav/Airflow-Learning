"""
Create actual Excel file for pipeline configuration
"""
import pandas as pd

# Create config data
config_data = {
    'config_key': [
        'bucket_name',
        'source_name', 
        'landing_folder',
        'raw_folder',
        'processed_folder',
        'dataproc_cluster',
        'dataproc_region',
        'project_id',
        'pyspark_job_uri'
    ],
    'config_value': [
        'file-move-26112025',
        'employee_data',
        'landing',
        'raw',
        'processed',
        'demo-cluster',
        'us-central1',
        'cellular-client-476013-b5',
        'gs://manan-dataproc/jobs/json_read_write.py'
    ]
}

# Create DataFrame
df = pd.DataFrame(config_data)

# Save as Excel file
df.to_excel('include/pipeline_config_v1.xlsx', sheet_name='pipeline_config', index=False)

print("Excel config file created: include/pipeline_config.xlsx")
print(df)