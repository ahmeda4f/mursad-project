
from datetime import timedelta
from pathlib import Path
import subprocess
import sys

import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator


# =====================================
# 1. SCRIPT PATH
# =====================================

WORLD_BANK_SCRIPT = Path(
    "/opt/airflow/data_ingestion/download_worldbank.py"
)


# =====================================
# 2. PIPELINE FUNCTION
# =====================================

def run_worldbank_pipeline():

    if not WORLD_BANK_SCRIPT.exists():
        raise FileNotFoundError(
            f"World Bank script not found: {WORLD_BANK_SCRIPT}"
        )

    subprocess.run(
        [sys.executable, str(WORLD_BANK_SCRIPT)],
        cwd=str(WORLD_BANK_SCRIPT.parent),
        check=True
    )


# =====================================
# 3. DEFAULT ARGUMENTS
# =====================================

default_args = {
    "owner": "Marsad",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


# =====================================
# 4. DAG DEFINITION
# =====================================

with DAG(
    dag_id="worldbank_commodity_ingestion",

    description="Download World Bank Commodity Prices (Pink Sheet)",

    default_args=default_args,

    # Run on the 5th of every month at 8 AM
    schedule="0 8 5 * *",

    start_date=pendulum.datetime(
        2026, 12, 1, tz="Africa/Cairo"
    ),

    catchup=False,

    max_active_runs=1,

    tags=[
        "marsad",
        "worldbank",
        "commodities",
        "data-ingestion"
    ],

) as dag:

    download_worldbank = PythonOperator(
        task_id="download_worldbank_commodity_data",
        python_callable=run_worldbank_pipeline,
    )
