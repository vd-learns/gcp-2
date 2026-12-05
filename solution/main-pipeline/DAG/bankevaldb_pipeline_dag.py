
from datetime import datetime

from airflow import DAG

from airflow.providers.google.cloud.operators.dataproc import (
    DataprocSubmitJobOperator,
)

from airflow.providers.google.cloud.operators.cloud_run import (
    CloudRunExecuteJobOperator,
)


# ==================================================
# GCP CONFIGURATION
# ==================================================

PROJECT_ID = "vd-learns-hackathon"
REGION = "us-central1"

# Dataproc
DATAPROC_CLUSTER = "spark-learning-cluster"

# GCS ingestion artifacts
PYSPARK_SCRIPT = (
    "gs://source-vd-learns/pipeline-artifacts/"
    "pyspark/bankevaldb_ingestion.py"
)

INGESTION_CONFIG = (
    "gs://source-vd-learns/pipeline-artifacts/"
    "config/day0_ingestion_config.json"
)

# Cloud Run
DBT_CLOUD_RUN_JOB = "bankevaldb-dbt-job"


# ==================================================
# DAG DEFINITION
# ==================================================

with DAG(
    dag_id="bankevaldb_pipeline",
    description="BankEvalDB PySpark ingestion and dbt pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["bankevaldb", "pyspark", "dbt"],
) as dag:

    # ----------------------------------------------
    # TASK 1: BRONZE INGESTION - DATAPROC
    # ----------------------------------------------

    ingestion_job = {
        "placement": {
            "cluster_name": DATAPROC_CLUSTER
        },
        "pyspark_job": {
            "main_python_file_uri": PYSPARK_SCRIPT,
            "args": [
                "--config",
                INGESTION_CONFIG
            ],
        },
    }

    bronze_ingestion = DataprocSubmitJobOperator(
        task_id="bronze_ingestion",
        project_id=PROJECT_ID,
        region=REGION,
        job=ingestion_job,
        gcp_conn_id="google_cloud_default",
        retries=0,
    )

    # ----------------------------------------------
    # TASK 2: COMPLETE DBT PIPELINE - CLOUD RUN
    # ----------------------------------------------

    dbt_pipeline = CloudRunExecuteJobOperator(
        task_id="dbt_pipeline",
        project_id=PROJECT_ID,
        region=REGION,
        job_name=DBT_CLOUD_RUN_JOB,
        gcp_conn_id="google_cloud_default",
        overrides={
            "container_overrides": [
                {
                    "env": [
                        {
                            "name": "GCP_PROJECT_ID",
                            "value": PROJECT_ID,
                        },
                        {
                            "name": "DBT_ACTION",
                            "value": "pipeline",
                        },
                    ],
                }
            ]
        },
        deferrable=False,
        retries=0,
    )

    # ----------------------------------------------
    # TASK DEPENDENCY
    # ----------------------------------------------

    bronze_ingestion >> dbt_pipeline
