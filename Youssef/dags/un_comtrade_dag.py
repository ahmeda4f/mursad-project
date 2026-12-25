
import os
import sys
import subprocess
from pathlib import Path
from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

PROJECT_DIR = Path(os.environ["PROJECT_ROOT"])
SCRIPT_DIR = PROJECT_DIR / "UN_Comtrade"

PYTHON = sys.executable

AVAILABILITY_SCRIPT = SCRIPT_DIR / "global_availability.py"
INCREMENTAL_SCRIPT = SCRIPT_DIR / "un_comtrade_incremental.py"


def run_command(command):
    result = subprocess.run(
        [PYTHON, *map(str, command)],
        cwd=str(SCRIPT_DIR),
        text=True,
        capture_output=True,
    )

    print(result.stdout)

    if result.stderr:
        print(result.stderr)

    if result.returncode != 0:
        raise RuntimeError(
            f"Command failed ({result.returncode}): {' '.join(map(str, command))}"
        )


def initialize_baseline():
    run_command([INCREMENTAL_SCRIPT, "initialize"])


def refresh_availability():
    run_command([AVAILABILITY_SCRIPT])


def run_incremental_update():
    run_command([INCREMENTAL_SCRIPT, "update"])


with DAG(
    dag_id="un_comtrade_incremental_10_countries",
    description="Refresh availability, detect changed reporter-years, and safely update the 10-country UN Comtrade dataset.",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["un-comtrade", "incremental", "data-ingestion"],
) as dag:

    baseline = PythonOperator(
        task_id="initialize_baseline_if_missing",
        python_callable=initialize_baseline,
    )

    availability = PythonOperator(
        task_id="refresh_global_availability",
        python_callable=refresh_availability,
    )

    incremental = PythonOperator(
        task_id="incremental_extract_and_safe_merge",
        python_callable=run_incremental_update,
    )

    baseline >> availability >> incremental
