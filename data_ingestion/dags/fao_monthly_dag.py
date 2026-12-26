
from datetime import timedelta
from pathlib import Path
import subprocess
import sys

import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator


# Path inside the Airflow container
FAO_SCRIPT = Path(
    "/opt/airflow/data_ingestion/download_fao.py"
)


def run_fao_pipeline():

    if not FAO_SCRIPT.exists():
        raise FileNotFoundError(
            f"FAO script not found: {FAO_SCRIPT}"
        )

    subprocess.run(
        [sys.executable, str(FAO_SCRIPT)],
        cwd=str(FAO_SCRIPT.parent),
        check=True
    )


default_args = {
    "owner": "Marsad",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="fao_monthly_ingestion",
    description="Monthly FAO Food Price Index ingestion",
    default_args=default_args,

    # Every month, on day 5, at 8 AM
    schedule="0 8 5 * *",

    start_date=pendulum.datetime(
        2026, 12, 1, tz="Africa/Cairo"
    ),

    catchup=False,
    max_active_runs=1,
    tags=["marsad", "fao", "data-ingestion"],

) as dag:

    download_fao = PythonOperator(
        task_id="download_fao_data",
        python_callable=run_fao_pipeline,
    )
