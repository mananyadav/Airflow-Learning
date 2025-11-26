from airflow.sdk import dag
from airflow.providers.standard.operators.python import PythonOperator
from pendulum import datetime


def process_workflow(**context):
    workflow_name = context["params"]["workflow_name"]
    batch_size = context["params"]["batch_size"]

    print(f"Processing: {workflow_name} with batch size: {batch_size}")
    return {"workflow": workflow_name, "processed": True}


@dag(
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    tags=["production"],
    params={
        "workflow_name": "default_workflow",  # Default value
        "batch_size": 100  # Default batch size
    }
)
def batch_generation():
    workflow_task = PythonOperator(
        task_id="process_workflow",
        python_callable=process_workflow,
    )
    return workflow_task


batch_generation()
