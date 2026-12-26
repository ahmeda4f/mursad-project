
import os
import sys
import shlex
from pathlib import Path
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

PROJECT_DIR = Path(os.environ["PROJECT_ROOT"])
IFASTAT_SCRIPT = PROJECT_DIR / "IFASTAT" / "ifastat_extractor.py"
PYTHON_EXECUTABLE = sys.executable

default_args = {
    "owner": "youssef",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="ifastat_extraction",
    description="Extract IFASTAT fertilizer consumption data",
    default_args=default_args,
    start_date=datetime(2026, 12, 25),
    schedule=None,
    catchup=False,
    tags=["ifastat", "agriculture", "extraction"],
) as dag:

    extract_ifastat = BashOperator(
        task_id="extract_ifastat",
        bash_command=(
            f"{shlex.quote(PYTHON_EXECUTABLE)} "
            f"{shlex.quote(str(IFASTAT_SCRIPT))}"
        ),
    )
