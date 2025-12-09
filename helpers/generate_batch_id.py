def generate_batch_id(**context):
    """Task 1: Generate BatchID = daguniqueidentifier_uuid"""
    dag_id = context["dag"].dag_id
    run_id = context["dag_run"].run_id
    batch_uuid = str(uuid.uuid4())[:8]

    batch_id = f"{dag_id}_{run_id}_{batch_uuid}"
    print(f"Generated Batch ID: {batch_id}")

    return batch_id