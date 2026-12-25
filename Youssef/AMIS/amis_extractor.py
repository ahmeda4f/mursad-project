
import argparse
import csv
import json
import logging
import time
import tempfile
from datetime import datetime
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# ==========================================
# Project Paths
# ==========================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "amis"
TEMP_DIR = PROJECT_DIR / "temp" / "amis"
LOG_DIR = PROJECT_DIR / "logs"
METADATA_DIR = PROJECT_DIR / "metadata"

OUTPUT_FILE = RAW_DIR / "amis_market_database.csv"
REPORT_FILE = METADATA_DIR / "amis_extraction_report.json"
LOG_FILE = LOG_DIR / "amis_extractor.log"

API_URL = "https://amis-9189b.appspot.com/fetch"

PAGE_SIZE = 50000


# ==========================================
# Dataset Columns
# ==========================================

COLUMNS = [
    "database_label",
    "region_name",
    "product_name",
    "element_name",
    "season",
    "value",
    "units",
]


# ==========================================
# Original AMIS SQL Query
# ==========================================

BASE_QUERY = """
SELECT
    `fao-maps.fao_amis.amis_database`.database_label,
    `fao-maps.fao_amis.amis_country`.region_name,
    `fao-maps.fao_amis.amis_product`.product_name,
    `fao-maps.fao_amis.amis_element`.element_name,
    season,
    value,
    units
FROM `fao-maps.fao_amis.amis_data`

INNER JOIN `fao-maps.fao_amis.amis_element`
    ON `fao-maps.fao_amis.amis_data`.element_code =
       `fao-maps.fao_amis.amis_element`.element_code

INNER JOIN `fao-maps.fao_amis.amis_product`
    ON `fao-maps.fao_amis.amis_data`.product_code =
       `fao-maps.fao_amis.amis_product`.product_code

INNER JOIN `fao-maps.fao_amis.amis_country`
    ON `fao-maps.fao_amis.amis_data`.region_code =
       `fao-maps.fao_amis.amis_country`.region_code

INNER JOIN `fao-maps.fao_amis.amis_database`
    ON `fao-maps.fao_amis.amis_data`.database_type =
       `fao-maps.fao_amis.amis_database`.database_code

WHERE max_lastupdate = 1
AND `fao-maps.fao_amis.amis_country`.amis_country = true

ORDER BY
    database_label,
    region_name,
    product_name,
    element_name,
    season ASC
"""


# ==========================================
# Logging
# ==========================================

def setup_logging():

    LOG_DIR.mkdir(parents=True, exist_ok=True)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[
            logging.FileHandler(LOG_FILE, encoding="utf-8"),
            logging.StreamHandler()
        ],
        force=True
    )


# ==========================================
# HTTP Session
# ==========================================

def create_session():

    session = requests.Session()

    retry_strategy = Retry(
        total=5,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["POST"],
        raise_on_status=False
    )

    adapter = HTTPAdapter(max_retries=retry_strategy)

    session.mount("https://", adapter)

    session.headers.update({
        "Content-Type": "application/json",
        "Accept": "application/json",
        "Origin": "https://app.amis-outlook.org",
        "Referer": "https://app.amis-outlook.org/",
        "User-Agent": "Mozilla/5.0"
    })

    return session


# ==========================================
# Fetch One Page
# ==========================================

def fetch_page(session, offset):

    query = f"""
    {BASE_QUERY}
    LIMIT {PAGE_SIZE} OFFSET {offset}
    """

    response = session.post(
        API_URL,
        json={"query": query},
        timeout=180
    )

    response.raise_for_status()

    try:
        data = response.json()

    except ValueError as exc:
        raise RuntimeError(
            "API response is not valid JSON."
        ) from exc

    if not isinstance(data, list):
        raise RuntimeError(
            f"Unexpected API response type: {type(data).__name__}. "
            f"Response preview: {str(data)[:500]}"
        )

    for row in data:

        if not isinstance(row, dict):
            raise RuntimeError("Unexpected record format.")

        missing_columns = [
            column for column in COLUMNS
            if column not in row
        ]

        if missing_columns:
            raise RuntimeError(
                f"Missing columns in API response: {missing_columns}"
            )

    return data


# ==========================================
# Save Extraction Report
# ==========================================

def save_report(report):

    temporary_report = REPORT_FILE.with_suffix(".tmp")

    with open(
        temporary_report,
        "w",
        encoding="utf-8"
    ) as report_file:

        json.dump(
            report,
            report_file,
            indent=4,
            ensure_ascii=False
        )

    temporary_report.replace(REPORT_FILE)


# ==========================================
# Extract Full Dataset
# ==========================================

def extract_data(output_file):

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    TEMP_DIR.mkdir(parents=True, exist_ok=True)
    METADATA_DIR.mkdir(parents=True, exist_ok=True)

    session = create_session()

    total_rows = 0
    page_number = 0
    offset = 0

    start_time = time.time()
    temporary_file = None

    logging.info("Starting AMIS full market extraction.")
    logging.info("API: %s", API_URL)
    logging.info("Page size: %s", PAGE_SIZE)
    logging.info("Final output: %s", output_file)

    try:

        # Create a temporary CSV in the shared temp folder.
        with tempfile.NamedTemporaryFile(
            mode="w",
            newline="",
            encoding="utf-8",
            suffix=".csv",
            prefix="amis_",
            dir=TEMP_DIR,
            delete=False
        ) as csv_file:

            temporary_file = Path(csv_file.name)

            writer = csv.DictWriter(
                csv_file,
                fieldnames=COLUMNS
            )

            writer.writeheader()

            while True:

                page_number += 1

                logging.info(
                    "Fetching page %s | OFFSET %s",
                    page_number,
                    offset
                )

                data = fetch_page(session, offset)

                rows_count = len(data)

                if rows_count == 0:
                    logging.info("No more records returned.")
                    break

                writer.writerows(data)

                total_rows += rows_count

                csv_file.flush()

                logging.info(
                    "Page %s completed: %s records | Total: %s",
                    page_number,
                    rows_count,
                    total_rows
                )

                # A shorter page means this is the final page.
                if rows_count < PAGE_SIZE:
                    break

                offset += PAGE_SIZE

        if total_rows == 0:
            raise RuntimeError(
                "AMIS API returned no records. "
                "The final output file was not replaced."
            )

        # Publish the completed CSV only after extraction succeeds.
        temporary_file.replace(output_file)
        temporary_file = None

        elapsed = round(time.time() - start_time, 2)
        file_size = output_file.stat().st_size

        report = {
            "source": "AMIS",
            "dataset": "Full Market Database",
            "api_url": API_URL,
            "extraction_date": datetime.now().isoformat(),
            "total_records": total_rows,
            "total_pages": page_number,
            "page_size": PAGE_SIZE,
            "columns": COLUMNS,
            "file_name": output_file.name,
            "file_path": str(output_file),
            "file_size_bytes": file_size,
            "file_size_mb": round(
                file_size / (1024 * 1024), 2
            ),
            "duration_seconds": elapsed,
            "status": "completed"
        }

        save_report(report)

        logging.info("AMIS extraction completed successfully.")
        logging.info("Total records: %s", total_rows)
        logging.info("Total pages: %s", page_number)
        logging.info(
            "File size: %.2f MB",
            file_size / (1024 * 1024)
        )
        logging.info("Duration: %s seconds", elapsed)
        logging.info("Output: %s", output_file)
        logging.info("Report: %s", REPORT_FILE)

    except Exception:

        logging.exception("AMIS extraction failed.")
        raise

    finally:

        session.close()

        # Remove incomplete temporary files after failure.
        if temporary_file and temporary_file.exists():
            temporary_file.unlink()


# ==========================================
# Main
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="Extract the full AMIS Market Database."
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=OUTPUT_FILE,
        help="Destination CSV file path."
    )

    args = parser.parse_args()

    setup_logging()

    extract_data(args.output)


if __name__ == "__main__":
    main()
