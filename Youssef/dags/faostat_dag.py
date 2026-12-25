
import os
import sys
import shlex
from pathlib import Path
from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

PROJECT_DIR = Path(os.environ["PROJECT_ROOT"])
FAOSTAT_SCRIPT = PROJECT_DIR / "FAOSTAT" / "faostat_extractor.py"
PYTHON_EXECUTABLE = sys.executable

with DAG(
    dag_id="faostat_extraction",
    description="Extract all FAOSTAT agricultural datasets",
    start_date=datetime(2026, 12, 25),
    schedule=None,
    catchup=False,
    tags=["faostat", "agriculture", "extraction"],
) as dag:

    extract_all = BashOperator(
        task_id="extract_all",
        bash_command=(
            f"{shlex.quote(PYTHON_EXECUTABLE)} "
            f"{shlex.quote(str(FAOSTAT_SCRIPT))} "
            "--dataset all"
        ),
    )
