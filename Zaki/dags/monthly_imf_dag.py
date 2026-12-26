from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

VENV_PYTHON = "/home/ahmed_zaki/airflow-lab/.venv/bin/python"
PROJECT_ZAKI = "/mnt/c/Users/Ahmed Zaki/Desktop/mursad-project/Zaki"

default_args = {
    "owner": "ahmed_zaki",
    "retries": 3,
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="monthly_imf_commodities_scraper",
    default_args=default_args,
    description="Monthly IMF PCPS commodity prices scraper",
    schedule="0 8 10,18 * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["mursad", "monthly", "imf"],
) as dag:

    scrape_imf = BashOperator(
        task_id="scrape_imf_commodities",
        bash_command=(
            f'{VENV_PYTHON} "{PROJECT_ZAKI}/Commodity_Prices.py"'
        ),
    )
