
import os
import json
import time
import logging
from pathlib import Path
from datetime import datetime

import requests
from dotenv import load_dotenv


# --------------------------------------------------
# 1. PROJECT PATHS AND CONFIGURATION
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent

CONFIG_PATH = BASE_DIR / "config" / "uncomtrade_sources.json"

BRONZE_DIR = BASE_DIR / "data" / "bronze" / "uncomtrade"

AVAILABILITY_DIR = BRONZE_DIR / "availability"
ANNUAL_DIR = BRONZE_DIR / "annual"

LOG_DIR = BASE_DIR / "logs"

for folder in [
    AVAILABILITY_DIR,
    ANNUAL_DIR,
    LOG_DIR
]:
    folder.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# 2. LOGGING
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(
            LOG_DIR / "uncomtrade.log",
            encoding="utf-8"
        ),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# 3. LOAD CONFIGURATION
# --------------------------------------------------

load_dotenv(BASE_DIR / ".env")

API_KEY = os.getenv("UNCOMTRADE_API_KEY")

if not API_KEY:
    raise ValueError("UNCOMTRADE_API_KEY is missing from .env")

with open(CONFIG_PATH, "r", encoding="utf-8") as file:
    config = json.load(file)


BASE_URL = config["base_url"]

DATA_TYPE = config["data_type"]
FREQUENCY = config["frequency"]
CLASSIFICATION = config["classification"]

START_YEAR = config["start_year"]
END_YEAR = config["end_year"]

MAX_RECORDS = config["max_records"]
REQUEST_DELAY = config["request_delay"]

MAX_REQUESTS = config.get("max_requests_per_run", 400)


# --------------------------------------------------
# 4. API SESSION
# --------------------------------------------------

session = requests.Session()

session.headers.update({
    "Ocp-Apim-Subscription-Key": API_KEY,
    "Accept": "application/json",
    "User-Agent": "Mursad-Data-Ingestion/1.0"
})


# --------------------------------------------------
# 5. API REQUEST WITH RETRIES
# --------------------------------------------------

def api_request(url, params=None, retries=5):

    for attempt in range(retries):

        try:

            response = session.get(
                url,
                params=params,
                timeout=120
            )

            if response.status_code == 429:
                wait_time = int(
                    response.headers.get("Retry-After", 30)
                )

                logger.warning(
                    f"Rate limited. Waiting {wait_time} seconds."
                )

                time.sleep(wait_time)
                continue

            response.raise_for_status()

            return response.json()

        except requests.RequestException as error:

            wait_time = 2 ** attempt

            logger.error(
                f"Request failed: {error}. "
                f"Retrying in {wait_time} seconds."
            )

            if attempt == retries - 1:
                raise

            time.sleep(wait_time)

    raise RuntimeError("API request failed after retries")


# --------------------------------------------------
# 6. DISCOVER DATA AVAILABILITY
# --------------------------------------------------

def get_availability():

    url = (
        f"{BASE_URL}/public/v1/getDA/"
        f"{DATA_TYPE}/{FREQUENCY}/{CLASSIFICATION}"
    )

    logger.info("Discovering available UN Comtrade datasets...")

    result = api_request(url)

    output_file = (
        AVAILABILITY_DIR / "services_annual_availability.json"
    )

    with open(output_file, "w", encoding="utf-8") as file:

        json.dump(
            result,
            file,
            indent=4,
            ensure_ascii=False
        )

    available_datasets = result.get("data", [])

    logger.info(
        f"Discovered {len(available_datasets)} dataset entries."
    )

    return available_datasets


# --------------------------------------------------
# 7. DOWNLOAD ONE REPORTER/YEAR
# --------------------------------------------------

def download_dataset(reporter_code, year, request_counter):

    url = (
        f"{BASE_URL}/data/v1/get/"
        f"{DATA_TYPE}/{FREQUENCY}/{CLASSIFICATION}"
    )

    offset = 0
    page = 1

    while True:

        output_file = (
            ANNUAL_DIR /
            f"reporter_{reporter_code}_year_{year}_page_{page}.json"
        )

        # Resume support: do not download existing pages
        if output_file.exists():

            logger.info(f"Already downloaded: {output_file.name}")

            try:
                with open(output_file, "r", encoding="utf-8") as file:
                    existing = json.load(file)

                existing_data = existing.get("data", [])

                if len(existing_data) < MAX_RECORDS:
                    break

                offset += MAX_RECORDS
                page += 1
                continue

            except (json.JSONDecodeError, OSError):
                logger.warning(
                    f"Invalid existing file: {output_file.name}"
                )

        if request_counter[0] >= MAX_REQUESTS:

            logger.warning("Daily run request budget reached.")

            return False

        
        params = {
        "reporterCode": reporter_code,
        "period": year,

        # Omit partnerCode to retrieve all available partners
        # Omit cmdCode to retrieve all available services

        "flowCode": ",".join(config["trade_flows"]),

        "maxRecords": MAX_RECORDS,
        "offset": offset,
        "includeDesc": "true"
        }


        logger.info(
            f"Downloading reporter={reporter_code}, "
            f"year={year}, page={page}"
        )

        try:

            result = api_request(url, params)

            with open(
                output_file,
                "w",
                encoding="utf-8"
            ) as file:

                json.dump(
                    result,
                    file,
                    indent=4,
                    ensure_ascii=False
                )

            request_counter[0] += 1

            records = result.get("data", [])

            logger.info(
                f"Saved {len(records)} records "
                f"to {output_file.name}"
            )

            if len(records) < MAX_RECORDS:
                break

            offset += MAX_RECORDS
            page += 1

            time.sleep(REQUEST_DELAY)

        except Exception as error:

            logger.exception(
                f"Failed reporter={reporter_code}, year={year}: {error}"
            )

            return False

    return True


# --------------------------------------------------
# 8. MAIN INGESTION PIPELINE
# --------------------------------------------------

def main():

    logger.info("=" * 60)
    logger.info("MURSAD - UN COMTRADE INGESTION STARTED")
    logger.info("=" * 60)

    datasets = get_availability()

    request_counter = [0]

    successful = 0
    failed = 0
    skipped = 0

    for dataset in datasets:

        reporter = dataset.get("reporterCode")
        year = dataset.get("period")

        if reporter is None or year is None:
            continue

        year = int(year)

        if not START_YEAR <= year <= END_YEAR:
            continue

        if int(dataset.get("totalRecords", 0)) == 0:
            skipped += 1
            continue

        if request_counter[0] >= MAX_REQUESTS:
            logger.warning("Request budget reached. Stop this run.")
            break

        success = download_dataset(
            reporter,
            year,
            request_counter
        )

        if success:
            successful += 1
        else:
            failed += 1

        time.sleep(REQUEST_DELAY)

    logger.info("=" * 60)
    logger.info("INGESTION FINISHED")
    logger.info(f"Successful datasets: {successful}")
    logger.info(f"Failed datasets: {failed}")
    logger.info(f"Skipped datasets: {skipped}")
    logger.info(f"API requests: {request_counter[0]}")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
