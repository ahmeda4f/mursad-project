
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

UNCOMTRADE_SCRIPT = Path(
    "/opt/airflow/data_ingestion/download_uncomtrade.py"
)


# =====================================
# 2. PIPELINE FUNCTION
# =====================================

def run_uncomtrade_pipeline():

    if not UNCOMTRADE_SCRIPT.exists():
        raise FileNotFoundError(
            f"UN Comtrade script not found: {UNCOMTRADE_SCRIPT}"
        )

    subprocess.run(
        [sys.executable, str(UNCOMTRADE_SCRIPT)],
        cwd=str(UNCOMTRADE_SCRIPT.parent),
        check=True
    )


# =====================================
# 3. DEFAULT ARGUMENTS
# =====================================

default_args = {
    "owner": "Marsad",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=10),
}


# =====================================
# 4. DAG DEFINITION
# =====================================

with DAG(
    dag_id="uncomtrade_monthly_ingestion",

    description="Monthly UN Comtrade trade data ingestion",

    default_args=default_args,

    # Every month on day 5 at 8 AM
    schedule="0 8 5 * *",

    start_date=pendulum.datetime(
        2026, 12, 1, tz="Africa/Cairo"
    ),

    catchup=False,

    max_active_runs=1,

    tags=[
        "marsad",
        "uncomtrade",
        "trade-data",
        "data-ingestion"
    ],

) as dag:

    download_uncomtrade = PythonOperator(
        task_id="download_uncomtrade_data",
        python_callable=run_uncomtrade_pipeline,
    )
