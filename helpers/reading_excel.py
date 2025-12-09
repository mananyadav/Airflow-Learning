from google.cloud import storage


def read_config_and_build_paths(**context):
    """Read config from Excel and build dynamic paths with date/hour"""
    import pandas as pd
    import io
    from io import StringIO

    # Get date parameters
    year = context["params"]["year"]
    month = context["params"]["month"]
    day = context["params"]["day"]
    hour = context["params"]["hour"]
    # batch_id = context["ti"].xcom_pull(task_ids="generate_batch_id")

    batch_id = "abc"

    # Read Excel config
    config_bucket = context["params"]["config_bucket"]
    config_file = context["params"]["config_file"]
    config_sheet = context["params"]["config_sheet"]

    print(f"Reading Excel config from gs://{config_bucket}/{config_file}")

    client = storage.Client()
    bucket = client.bucket(config_bucket)
    blob = bucket.blob(config_file)

    # Download file to memory
    file_data = blob.download_as_bytes()

    print(f"Final file blob: {file_data}")

    # Try to read as Excel first, fallback to CSV
    try:
        # Read Excel using pandas
        df = pd.read_excel(io.BytesIO(file_data), sheet_name=config_sheet, engine='openpyxl')
        print("Successfully read as Excel file")
    except Exception as excel_error:
        print(f"Excel read failed: {excel_error}")
        print("Attempting to read as CSV file...")
        # Fallback to CSV
        file_content = file_data.decode('utf-8')
        df = pd.read_csv(io.StringIO(file_content))
        print("Successfully read as CSV file")

    print(f"DataFrame read as : {df}")
    # Convert first row to config dict (assuming key-value pairs)
    config = {}

    print(f"Dataframe iterated as : {df.iterrows()}")

    for _, row in df.iterrows():
        config[row['config_key']] = row['config_value']

    print(f"Loaded config: {config}")

    # Build paths
    bucket_name = config["bucket_name"]
    source_name = config["source_name"]

    landing_path = f"{config['landing_folder']}/source={source_name}/Year={year}/Month={month}/Day={day}/Hour={hour}/"
    raw_path = f"{config['raw_folder']}/source={source_name}/Year={year}/Month={month}/Day={day}/Hour={hour}/"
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

# if __name__ == "__main__":
#     # Example usage
#     context = {
#         "params": {
#             "year": "2023",
#             "month": "05",
#             "day": "15",
#             "hour": "12",
#             "config_bucket": "us-central1-composer-env-98473eb8-bucket",
#             "config_file": "data/pipeline_config_v1.xlsx",
#             "config_sheet": "pipeline_config"
#         }
#     }
#
#     paths = read_config_and_build_paths(**context)
#     print(f"Paths returned: {paths}")