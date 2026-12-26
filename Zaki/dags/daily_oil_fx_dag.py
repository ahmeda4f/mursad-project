from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

VENV_PYTHON = "/home/ahmed_zaki/airflow-lab/.venv/bin/python"
PROJECT_ZAKI = "/mnt/c/Users/Ahmed Zaki/Desktop/mursad-project/Zaki"

default_args = {
    "owner": "ahmed_zaki",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="daily_oil_and_fx_scraper",
    default_args=default_args,
    description="Daily EOD Close scraper for Oil and Strategic FX vs EGP",
    schedule="30 22 * * 1-5",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["mursad", "daily", "yahoo_finance"],
) as dag:

    scrape_oil = BashOperator(
        task_id="scrape_global_oil",
        bash_command=(
            f'{VENV_PYTHON} "{PROJECT_ZAKI}/Global-oil-prices.py"'
        ),
    )

    scrape_fx = BashOperator(
        task_id="scrape_strategic_fx",
        bash_command=(
            f'{VENV_PYTHON} "{PROJECT_ZAKI}/Currencies.py"'
        ),
    )

    [scrape_oil, scrape_fx]
