Overview
========

Welcome to Astronomer! This project was generated after you ran 'astro dev init' using the Astronomer CLI. This readme describes the contents of the project, as well as how to run Apache Airflow on your local machine.

Project Contents
================

Your Astro project contains the following files and folders:

- dags: This folder contains the Python files for your Airflow DAGs. By default, this directory includes one example DAG:
    - `example_astronauts`: This DAG shows a simple ETL pipeline example that queries the list of astronauts currently in space from the Open Notify API and prints a statement for each astronaut. The DAG uses the TaskFlow API to define tasks in Python, and dynamic task mapping to dynamically print a statement for each astronaut. For more on how this DAG works, see our [Getting started tutorial](https://www.astronomer.io/docs/learn/get-started-with-airflow).
- Dockerfile: This file contains a versioned Astro Runtime Docker image that provides a differentiated Airflow experience. If you want to execute other commands or overrides at runtime, specify them here.
- include: This folder contains any additional files that you want to include as part of your project. It is empty by default.
- packages.txt: Install OS-level packages needed for your project by adding them to this file. It is empty by default.
- requirements.txt: Install Python packages needed for your project by adding them to this file. It is empty by default.
- plugins: Add custom or community plugins for your project to this file. It is empty by default.
- airflow_settings.yaml: Use this local-only file to specify Airflow Connections, Variables, and Pools instead of entering them in the Airflow UI as you develop DAGs in this project.

Deploy Your Project Locally
===========================

Start Airflow on your local machine by running 'astro dev start'.

This command will spin up five Docker containers on your machine, each for a different Airflow component:

- Postgres: Airflow's Metadata Database
- Scheduler: The Airflow component responsible for monitoring and triggering tasks
- DAG Processor: The Airflow component responsible for parsing DAGs
- API Server: The Airflow component responsible for serving the Airflow UI and API
- Triggerer: The Airflow component responsible for triggering deferred tasks

When all five containers are ready the command will open the browser to the Airflow UI at http://localhost:8080/. You should also be able to access your Postgres Database at 'localhost:5432/postgres' with username 'postgres' and password 'postgres'.

Note: If you already have either of the above ports allocated, you can either [stop your existing Docker containers or change the port](https://www.astronomer.io/docs/astro/cli/troubleshoot-locally#ports-are-not-available-for-my-local-airflow-webserver).

Deploy Your Project to Astronomer
=================================

If you have an Astronomer account, pushing code to a Deployment on Astronomer is simple. For deploying instructions, refer to Astronomer documentation: https://www.astronomer.io/docs/astro/deploy-code/

Contact
=======

The Astronomer CLI is maintained with love by the Astronomer team. To report a bug or suggest a change, reach out to our support.

C:\PysparkProject\Git_Repositories\Airflow-Learning\dags\dataproc_dag.py
gsutil cp dags/dataproc_dag.py gs://us-central1-composer-env-c764de25-bucket/dags

 

gsutil cp dags/gcs_file_move_composer.py gs://us-central1-composer-env-c764de25-bucket/dags

C:\PysparkProject\Git_Repositories\Airflow-Learning\dags\gcs_file_move_composer.py

gsutil cp gs://file-move-26112025/landing/* gs://file-move-26112025/landing/workflow/Year=2025/MM=11/DD=26


gsutil cp gs://file-move-26112025/landing/workflow/Year=2025/MM=11/DD=26 gs://file-move-26112025/landing/source=employee_data/Year=2025/MM=11/Day=28/Hour=18
employee_data

# Upload the DAG
gsutil cp dags/gcs_file_move_csv_config.py gs://us-central1-composer-env-c764de25-bucket/dags/

# Upload the CSV config file
gsutil cp include/file_move_config.csv gs://us-central1-composer-env-c764de25-bucket/data/


C:\PysparkProject\Git_Repositories\Airflow-Learning\dags\hourly_data_pipeline.py


gsutil cp dags/hourly_data_pipeline.py gs://us-central1-composer-env-98473eb8-bucket/dags/


C:\PysparkProject\Git_Repositories\Airflow-Learning\include\pipeline_config.json
gsutil cp include/pipeline_config.json gs://us-central1-composer-env-98473eb8-bucket/data/




file-move-26112025/landing/source=employee_data/Year=2025/MM=11/Day=28/Hour=18


gsutil cp gs://file-move-26112025/landing/source=employee_data/Year=2025/MM=11/ gs://file-move-26112025/landing/source=employee_data/Year=2025/Month=11/


# Upload Excel config to Composer
gsutil cp include/pipeline_config.xlsx gs://us-central1-composer-env-98473eb8-bucket/data/

# Upload updated DAG
gsutil cp dags/hourly_data_pipeline.py gs://us-central1-composer-env-98473eb8-bucket/dags/


C:\PysparkProject\Git_Repositories\Airflow-Learning\dags\template_basic_validation.py

gsutil cp dags/template_basic_validation.py gs:// us-central1-composer-env-82a2d2b0-bucket/dags/


"C:\PysparkProject\Git_Repositories\Airflow-Learning\include\pipeline_config_v2.xlsx"

gsutil cp include/pipeline_config_v2.xlsx gs://us-central1-composer-env-82a2d2b0-bucket/data/
