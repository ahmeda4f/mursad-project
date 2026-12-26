"""
UN Comtrade Pharmaceuticals extraction DAG
--------------------------------------------
Extracts HS Chapter 30 annual trade data for all reporter countries,
for 1988-2025, then creates yearly and all-years combined CSV files.

Airflow dependencies:
    pip install pandas requests

Configure the API key as an Airflow Variable named:
    UN_COMTRADE_API_KEY

Output:
    $AIRFLOW_HOME/data/UN_Comtrade_Pharmaceuticals/
        raw/
            reporters_reference.csv
            <year>/batch_001.csv
            <year>/batch_002.csv
            ...
        combined/
            comtrade_<year>.csv
            UN_Comtrade_Pharmaceuticals_ALL.csv
        logs/
            failed_requests.csv
"""

import logging
import os
import time
from pathlib import Path

import pandas as pd
import requests

import pendulum
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago


# =====================================================
# CONFIGURATION
# =====================================================

START_YEAR = 1988
END_YEAR = 2025

COMMODITY_CODE = "30"  # HS Chapter 30: Pharmaceuticals
BATCH_SIZE = 50
MAX_RECORDS = 100000
SLEEP_SECONDS = 1.2

BASE_URL = "https://comtradeapi.un.org/data/v1/get/C/A/HS"
REFERENCE_URL = (
    "https://comtradeapi.un.org/files/v1/app/reference/Reporters.json"
)

AIRFLOW_HOME = Path(os.environ.get("AIRFLOW_HOME", "/opt/airflow"))
OUTPUT_DIR = AIRFLOW_HOME / "data" / "UN_Comtrade_Pharmaceuticals"

RAW_DIR = OUTPUT_DIR / "raw"
COMBINED_DIR = OUTPUT_DIR / "combined"
LOG_DIR = OUTPUT_DIR / "logs"

REPORTERS_FILE = RAW_DIR / "reporters_reference.csv"
FAILURES_FILE = LOG_DIR / "failed_requests.csv"
FINAL_FILE = COMBINED_DIR / "UN_Comtrade_Pharmaceuticals_ALL.csv"


def create_directories():
    for folder in (RAW_DIR, COMBINED_DIR, LOG_DIR):
        folder.mkdir(parents=True, exist_ok=True)


def get_api_key():
    """Read the API key from an Airflow Variable or environment variable."""
    try:
        api_key = Variable.get(
            "UN_COMTRADE_API_KEY",
            default_var=os.environ.get("UN_COMTRADE_API_KEY", ""),
        )
    except Exception:
        api_key = os.environ.get("UN_COMTRADE_API_KEY", "")

    return api_key.strip() if api_key else ""


def create_session():
    session = requests.Session()
    api_key = get_api_key()

    if api_key:
        session.headers.update(
            {"Ocp-Apim-Subscription-Key": api_key}
        )

    return session


# =====================================================
# GET REPORTER COUNTRIES
# =====================================================

def get_reporters():
    logging.info("Downloading UN Comtrade reporter reference list...")

    response = requests.get(REFERENCE_URL, timeout=60)
    response.raise_for_status()

    data = response.json()["results"]
    reporters = []

    for item in data:
        if item.get("isGroup") is True:
            continue

        code = item.get("reporterCode")
        if code is None:
            continue

        reporters.append(
            {
                "reporterCode": int(code),
                "reporterDesc": item.get("reporterDesc"),
                "iso3": item.get("reporterCodeIsoAlpha3"),
                "entryEffectiveDate": item.get("entryEffectiveDate"),
                "entryExpiredDate": item.get("entryExpiredDate"),
            }
        )

    reporters_df = pd.DataFrame(reporters)
    reporters_df = reporters_df.drop_duplicates(
        subset=["reporterCode"]
    )

    create_directories()
    reporters_df.to_csv(
        REPORTERS_FILE,
        index=False,
        encoding="utf-8-sig",
    )

    logging.info("Total reporters: %s", len(reporters_df))

    egypt = reporters_df[
        reporters_df["reporterCode"] == 818
    ]
    logging.info("Egypt included: %s", not egypt.empty)

    return reporters_df["reporterCode"].tolist()


# =====================================================
# SPLIT REPORTERS INTO BATCHES
# =====================================================

def make_batches(items, batch_size):
    return [
        items[i:i + batch_size]
        for i in range(0, len(items), batch_size)
    ]


# =====================================================
# API REQUEST WITH RETRIES
# =====================================================

def request_comtrade(session, params):
    for attempt in range(5):
        try:
            response = session.get(
                BASE_URL,
                params=params,
                timeout=180,
            )

            if response.status_code == 429:
                wait = 15 * (attempt + 1)
                logging.warning(
                    "Rate limited. Waiting %s seconds...", wait
                )
                time.sleep(wait)
                continue

            if response.status_code in (401, 403):
                raise RuntimeError(
                    "Authentication/permission error: "
                    f"{response.status_code} {response.text[:1000]}"
                )

            if response.status_code == 400:
                raise RuntimeError(
                    f"Invalid request: {response.text[:2000]}"
                )

            response.raise_for_status()
            return response.json()

        except requests.exceptions.RequestException:
            if attempt == 4:
                raise

            wait = 5 * (attempt + 1)
            logging.warning(
                "Request failed. Retrying in %s seconds...",
                wait,
            )
            time.sleep(wait)

    raise RuntimeError("Maximum retries exceeded")


# =====================================================
# FETCH ONE YEAR + REPORTER BATCH
# =====================================================

def fetch_batch(session, year, reporter_codes):
    records = []
    offset = 0

    reporter_string = ",".join(
        str(code) for code in reporter_codes
    )

    while True:
        params = {
            "reporterCode": reporter_string,
            "period": str(year),
            "partnerCode": "0",
            "partner2Code": "0",
            "cmdCode": COMMODITY_CODE,
            "flowCode": "X,M",
            "maxRecords": MAX_RECORDS,
            "offset": offset,
        }

        result = request_comtrade(session, params)
        data = result.get("data", [])

        if not data:
            break

        records.extend(data)

        total_count = result.get("count", 0)
        offset += len(data)

        if offset >= total_count:
            break

        if len(data) < MAX_RECORDS:
            break

    return records


# =====================================================
# TASK 1: DOWNLOAD ALL YEARS
# =====================================================

def download_all():
    create_directories()

    reporters = get_reporters()
    batches = make_batches(reporters, BATCH_SIZE)
    session = create_session()

    logging.info("======================================")
    logging.info("UN COMTRADE PHARMACEUTICAL EXTRACTION")
    logging.info("======================================")
    logging.info("Commodity: %s", COMMODITY_CODE)
    logging.info("Years: %s-%s", START_YEAR, END_YEAR)
    logging.info("Reporters: %s", len(reporters))
    logging.info("Batches per year: %s", len(batches))
    logging.info(
        "Total batches: %s",
        len(batches) * (END_YEAR - START_YEAR + 1),
    )

    failures = []

    for year in range(START_YEAR, END_YEAR + 1):
        year_dir = RAW_DIR / str(year)
        year_dir.mkdir(parents=True, exist_ok=True)

        logging.info("========== YEAR %s ==========", year)

        for batch_number, batch in enumerate(batches, start=1):
            output_file = year_dir / (
                f"batch_{batch_number:03d}.csv"
            )
            empty_marker = year_dir / (
                f"batch_{batch_number:03d}.empty"
            )

            # Resume: skip batches already completed.
            if output_file.exists() or empty_marker.exists():
                logging.info(
                    "%s | Batch %s already completed; skipping.",
                    year,
                    batch_number,
                )
                continue

            try:
                records = fetch_batch(session, year, batch)

                if records:
                    df = pd.DataFrame(records)
                    df.to_csv(
                        output_file,
                        index=False,
                        encoding="utf-8-sig",
                    )

                    logging.info(
                        "%s | Batch %s | %s records",
                        year,
                        batch_number,
                        f"{len(df):,}",
                    )
                else:
                    empty_marker.touch()
                    logging.info(
                        "%s | Batch %s | No records",
                        year,
                        batch_number,
                    )

            except Exception as exc:
                logging.exception(
                    "FAILED | Year %s | Batch %s",
                    year,
                    batch_number,
                )

                failures.append(
                    {
                        "year": year,
                        "batch": batch_number,
                        "reporter_codes": ",".join(
                            map(str, batch)
                        ),
                        "error": str(exc),
                    }
                )

            time.sleep(SLEEP_SECONDS)

    # Save failures from this extraction run.
    failures_df = pd.DataFrame(
        failures,
        columns=[
            "year",
            "batch",
            "reporter_codes",
            "error",
        ],
    )
    failures_df.to_csv(
        FAILURES_FILE,
        index=False,
        encoding="utf-8-sig",
    )

    logging.info(
        "Extraction finished. Failed batches in this run: %s",
        len(failures),
    )


# =====================================================
# TASK 2: COMBINE DOWNLOADED DATA
# =====================================================

def combine_all():
    create_directories()

    logging.info("Combining downloaded batch files...")

    # Combine each year's batches.
    for year in range(START_YEAR, END_YEAR + 1):
        year_dir = RAW_DIR / str(year)

        files = sorted(year_dir.glob("batch_*.csv"))

        if not files:
            logging.warning(
                "No downloaded CSV files found for %s.",
                year,
            )
            continue

        dfs = [
            pd.read_csv(file, low_memory=False)
            for file in files
        ]

        yearly_df = pd.concat(
            dfs,
            ignore_index=True,
        )

        yearly_file = COMBINED_DIR / f"comtrade_{year}.csv"

        yearly_df.to_csv(
            yearly_file,
            index=False,
            encoding="utf-8-sig",
        )

        logging.info(
            "%s: %s records saved to %s",
            year,
            f"{len(yearly_df):,}",
            yearly_file,
        )

    # Combine all yearly files.
    yearly_files = sorted(
        COMBINED_DIR.glob("comtrade_*.csv")
    )

    if not yearly_files:
        raise RuntimeError(
            "No yearly CSV files found. Nothing to combine."
        )

    all_dfs = [
        pd.read_csv(file, low_memory=False)
        for file in yearly_files
    ]

    final_df = pd.concat(
        all_dfs,
        ignore_index=True,
    )

    final_df.to_csv(
        FINAL_FILE,
        index=False,
        encoding="utf-8-sig",
    )

    logging.info("======================================")
    logging.info("EXTRACTION SUMMARY")
    logging.info("======================================")
    logging.info("Total records: %s", f"{len(final_df):,}")

    if "reporterCode" in final_df.columns:
        logging.info(
            "Unique reporters: %s",
            final_df["reporterCode"].nunique(),
        )

        egypt_df = final_df[
            final_df["reporterCode"] == 818
        ]
        logging.info("Egypt records: %s", len(egypt_df))

    if "period" in final_df.columns:
        logging.info(
            "Years: %s",
            sorted(final_df["period"].astype(str).unique()),
        )

    if "flowCode" in final_df.columns:
        logging.info(
            "Trade flows:\n%s",
            final_df["flowCode"].value_counts(),
        )

    logging.info("Final file: %s", FINAL_FILE)

    if FAILURES_FILE.exists():
        failures_df = pd.read_csv(FAILURES_FILE)
        logging.info(
            "Failed batches in latest extraction run: %s",
            len(failures_df),
        )


# =====================================================
# DAG DEFINITION
# =====================================================

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
}

with DAG(
    dag_id="un_comtrade_pharmaceuticals",
    description=(
        "Download UN Comtrade pharmaceutical trade data "
        "for all reporters from 1988 to 2025."
    ),
    default_args=default_args,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,  # Manual historical extraction
    catchup=False,
    max_active_runs=1,
    tags=["un-comtrade", "pharmaceuticals", "data-extraction"],
) as dag:

    extract_data = PythonOperator(
        task_id="download_all_years",
        python_callable=download_all,
    )

    combine_data = PythonOperator(
        task_id="combine_yearly_and_final_csvs",
        python_callable=combine_all,
    )

    extract_data >> combine_data
