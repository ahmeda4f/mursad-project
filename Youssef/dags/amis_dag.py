
import os
import sys
import shlex
from pathlib import Path
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

PROJECT_DIR = Path(os.environ["PROJECT_ROOT"])
AMIS_SCRIPT = PROJECT_DIR / "AMIS" / "amis_extractor.py"
PYTHON_EXECUTABLE = sys.executable

default_args = {
    "owner": "youssef",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="amis_extraction",
    description="Extract the full AMIS market database",
    default_args=default_args,
    start_date=datetime(2026, 12, 25),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["amis", "agriculture", "extraction"],
) as dag:

    extract_amis = BashOperator(
        task_id="extract_amis",
        bash_command=(
            f"{shlex.quote(PYTHON_EXECUTABLE)} "
            f"{shlex.quote(str(AMIS_SCRIPT))}"
        ),
    )
