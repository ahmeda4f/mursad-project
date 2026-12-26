
import os
import json
import time
import logging
from pathlib import Path

import requests
from dotenv import load_dotenv


# ==================================================
# 1. PATHS AND CONFIGURATION
# ==================================================

BASE_DIR = Path(__file__).resolve().parent

CHECKPOINT_FILE = (
    BASE_DIR / "data" / "bronze" / "uncomtrade" / "checkpoint.json"
)

CONFIG_PATH = BASE_DIR / "config" / "uncomtrade_sources.json"

BRONZE_DIR = BASE_DIR / "data" / "bronze" / "uncomtrade"

AVAILABILITY_DIR = BRONZE_DIR / "availability"
ANNUAL_DIR = BRONZE_DIR / "annual"

LOG_DIR = BASE_DIR / "logs"

for folder in [AVAILABILITY_DIR, ANNUAL_DIR, LOG_DIR]:
    folder.mkdir(parents=True, exist_ok=True)


# ==================================================
# 2. LOGGING
# ==================================================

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

logger = logging.getLogger("MURSAD")


# ==================================================
# 3. LOAD CONFIGURATION
# ==================================================

load_dotenv(BASE_DIR / ".env")

API_KEY = os.getenv("UNCOMTRADE_API_KEY")

if not API_KEY:
    raise ValueError("UNCOMTRADE_API_KEY is missing from .env")

with open(CONFIG_PATH, "r", encoding="utf-8") as file:
    config = json.load(file)


BASE_URL = config["base_url"].rstrip("/")

DATA_TYPE = config["data_type"]
FREQUENCY = config["frequency"]
CLASSIFICATION = config["classification"]

START_YEAR = int(config["start_year"])
END_YEAR = int(config["end_year"])

MAX_RECORDS = int(config["max_records"])
REQUEST_DELAY = float(config["request_delay"])

MAX_REQUESTS = int(config.get("max_requests_per_run", 400))

TRADE_FLOWS = config["trade_flows"]


# ==================================================
# 4. API SESSION
# ==================================================

session = requests.Session()

session.headers.update({
    "Ocp-Apim-Subscription-Key": API_KEY,
    "Accept": "application/json",
    "User-Agent": "Mursad-Data-Ingestion/2.0"
})


# ==================================================
# 5. API REQUEST WITH RETRIES
# ==================================================

def api_request(url, params=None, retries=5):

    for attempt in range(retries):

        try:
            response = session.get(
                url,
                params=params,
                timeout=120
            )

            # Rate limit
            if response.status_code == 429:

                retry_after = response.headers.get(
                    "Retry-After", "30"
                )

                try:
                    wait_time = int(retry_after)
                except ValueError:
                    wait_time = 30

                logger.warning(
                    f"Rate limited. Waiting {wait_time} seconds."
                )

                if attempt == retries - 1:
                    response.raise_for_status()

                time.sleep(wait_time)
                continue

            # Retry temporary server errors
            if response.status_code >= 500:

                if attempt == retries - 1:
                    response.raise_for_status()

                wait_time = 2 ** attempt

                logger.warning(
                    f"Server error {response.status_code}. "
                    f"Retrying in {wait_time} seconds."
                )

                time.sleep(wait_time)
                continue

            # Other HTTP errors
            if response.status_code >= 400:
                logger.error(
                    f"HTTP {response.status_code}: "
                    f"{response.text[:1000]}"
                )

                response.raise_for_status()

            return response.json()

        except requests.RequestException as error:

            if attempt == retries - 1:
                logger.exception(
                    f"API request failed after {retries} attempts: {error}"
                )
                raise

            wait_time = 2 ** attempt

            logger.warning(
                f"Request error: {error}. "
                f"Retrying in {wait_time} seconds."
            )

            time.sleep(wait_time)

    raise RuntimeError("API request failed after retries")


# ==================================================
# 6. DISCOVER DATA AVAILABILITY
# ==================================================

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

    datasets = result.get("data", [])

    logger.info(
        f"Discovered {len(datasets)} availability entries."
    )

    return datasets
def get_availability_hash(datasets):
    content = json.dumps(
        datasets,
        sort_keys=True,
        ensure_ascii=False,
        default=str
    )
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def load_checkpoint(datasets):
    current_hash = get_availability_hash(datasets)

    if not CHECKPOINT_FILE.exists():
        logger.info("No checkpoint found. Starting from entry 1.")
        return 0, current_hash

    try:
        with open(CHECKPOINT_FILE, "r", encoding="utf-8") as file:
            checkpoint = json.load(file)

        if checkpoint.get("availability_hash") != current_hash:
            logger.warning("Availability changed. Starting from entry 1.")
            return 0, current_hash

        next_index = int(checkpoint["next_entry_index"])

        logger.info(
            f"Resuming from availability entry {next_index + 1}"
        )
        return next_index, current_hash

    except (OSError, ValueError, KeyError, TypeError,
            json.JSONDecodeError) as error:
        logger.warning(f"Invalid checkpoint: {error}. Starting from entry 1.")
        return 0, current_hash


def save_checkpoint(next_index, availability_hash):
    CHECKPOINT_FILE.parent.mkdir(parents=True, exist_ok=True)

    checkpoint = {
        "next_entry_index": next_index,
        "availability_hash": availability_hash,
        "updated_at": datetime.now().isoformat()
    }

    temp_file = CHECKPOINT_FILE.with_suffix(".tmp")

    with open(temp_file, "w", encoding="utf-8") as file:
        json.dump(checkpoint, file, indent=4)

    temp_file.replace(CHECKPOINT_FILE)


# ==================================================
# 7. CHECK EXISTING PAGE
# ==================================================

def read_existing_page(output_file):

    if not output_file.exists():
        return None

    try:
        with open(output_file, "r", encoding="utf-8") as file:
            existing = json.load(file)

        records = existing.get("data")

        if not isinstance(records, list):
            raise ValueError("Missing or invalid data list")

        return records

    except (json.JSONDecodeError, OSError, ValueError) as error:

        logger.warning(
            f"Existing file is invalid and will be downloaded again: "
            f"{output_file.name}. Reason: {error}"
        )

        return None


# ==================================================
# 8. DOWNLOAD ONE REPORTER/YEAR
# ==================================================

def download_dataset(reporter_code, year, request_counter):

    url = (
        f"{BASE_URL}/data/v1/get/"
        f"{DATA_TYPE}/{FREQUENCY}/{CLASSIFICATION}"
    )

    offset = 0
    page = 1

    new_pages = 0
    new_records = 0

    while True:

        output_file = (
            ANNUAL_DIR /
            f"reporter_{reporter_code}_year_{year}_page_{page}.json"
        )

        # ------------------------------------------
        # RESUME: CHECK EXISTING PAGE
        # ------------------------------------------

        if output_file.exists():

            existing_records = read_existing_page(output_file)

            if existing_records is not None:

                logger.info(
                    f"Existing page found: {output_file.name} "
                    f"({len(existing_records)} records)"
                )

                offset += len(existing_records)

                # A short page means this dataset is complete
                if len(existing_records) < MAX_RECORDS:

                    return {
                        "status": "completed",
                        "new_pages": new_pages,
                        "new_records": new_records,
                        "already_complete": new_pages == 0
                    }

                page += 1
                continue

        # ------------------------------------------
        # REQUEST LIMIT
        # ------------------------------------------

        if request_counter[0] >= MAX_REQUESTS:

            logger.warning(
                f"Request limit reached while processing "
                f"reporter={reporter_code}, year={year}."
            )

            return {
                "status": "paused",
                "new_pages": new_pages,
                "new_records": new_records,
                "already_complete": False
            }

        # ------------------------------------------
        # API PARAMETERS
        # ------------------------------------------

        params = {
            "reporterCode": reporter_code,
            "period": year,
            "flowCode": ",".join(TRADE_FLOWS),
            "maxRecords": MAX_RECORDS,
            "offset": offset,
            "includeDesc": "true"
        }

        logger.info(
            f"Downloading reporter={reporter_code}, "
            f"year={year}, page={page}, offset={offset}"
        )

        try:

            result = api_request(url, params)

            records = result.get("data", [])

            if not isinstance(records, list):
                raise ValueError("API response data is not a list")

            # --------------------------------------
            # SAVE RAW JSON TO BRONZE
            # --------------------------------------

            with open(output_file, "w", encoding="utf-8") as file:

                json.dump(
                    result,
                    file,
                    indent=4,
                    ensure_ascii=False
                )

            request_counter[0] += 1

            new_pages += 1
            new_records += len(records)

            logger.info(
                f"Saved {len(records)} records to "
                f"{output_file.name}"
            )

            # --------------------------------------
            # CHECK PAGINATION
            # --------------------------------------

            if len(records) < MAX_RECORDS:

                logger.info(
                    f"Dataset completed: "
                    f"reporter={reporter_code}, year={year}"
                )

                return {
                    "status": "completed",
                    "new_pages": new_pages,
                    "new_records": new_records,
                    "already_complete": False
                }

            # Continue to next page
            offset += len(records)
            page += 1

            time.sleep(REQUEST_DELAY)

        except Exception as error:

            logger.exception(
                f"Failed reporter={reporter_code}, "
                f"year={year}: {error}"
            )

            return {
                "status": "failed",
                "new_pages": new_pages,
                "new_records": new_records,
                "already_complete": False
            }


# ==================================================
# 9. MAIN INGESTION PIPELINE
# ==================================================

# def main():

#     logger.info("=" * 65)
#     logger.info("MURSAD - UN COMTRADE INGESTION STARTED")
#     logger.info("=" * 65)

#     datasets = get_availability()

#     request_counter = [0]

#     completed = 0
#     already_complete = 0
#     failed = 0
#     paused = 0
#     skipped = 0

#     total_new_pages = 0
#     total_new_records = 0

#     for index, dataset in enumerate(datasets, start=1):

#         reporter = dataset.get("reporterCode")
#         year = dataset.get("period")

#         if reporter is None or year is None:
#             continue

#         year = int(year)

#         # ------------------------------------------
#         # YEAR FILTER
#         # ------------------------------------------

#         if not START_YEAR <= year <= END_YEAR:
#             continue

#         # ------------------------------------------
#         # EMPTY DATASETS
#         # ------------------------------------------

#         if int(dataset.get("totalRecords", 0)) == 0:

#             skipped += 1
#             continue

#         # ------------------------------------------
#         # REQUEST BUDGET
#         # ------------------------------------------

#         if request_counter[0] >= MAX_REQUESTS:

#             logger.warning(
#                 "Request budget reached. "
#                 "Stopping this run safely."
#             )

#             break

#         logger.info(
#             f"Processing availability entry "
#             f"{index}/{len(datasets)}"
#         )

#         result = download_dataset(
#             reporter,
#             year,
#             request_counter
#         )

#         total_new_pages += result["new_pages"]
#         total_new_records += result["new_records"]

#         if result["status"] == "completed":

#             completed += 1

#             if result["already_complete"]:
#                 already_complete += 1

#         elif result["status"] == "failed":

#             failed += 1

#         elif result["status"] == "paused":

#             paused += 1

#             # Stop the main loop when the budget is reached
#             break

#         time.sleep(REQUEST_DELAY)

#     # ==================================================
#     # 10. FINAL SUMMARY
#     # ==================================================

#     logger.info("=" * 65)
#     logger.info("INGESTION RUN FINISHED")
#     logger.info("=" * 65)

#     logger.info(f"Completed datasets: {completed}")
#     logger.info(f"Already complete datasets: {already_complete}")
#     logger.info(f"Failed datasets: {failed}")
#     logger.info(f"Paused datasets: {paused}")
#     logger.info(f"Skipped empty datasets: {skipped}")

#     logger.info(f"New pages downloaded: {total_new_pages}")
#     logger.info(f"New records downloaded: {total_new_records}")

#     logger.info(
#         f"Successful data API requests: {request_counter[0]}"
#     )

#     logger.info(f"Maximum requests per run: {MAX_REQUESTS}")

#     logger.info("=" * 65)

#     if request_counter[0] >= MAX_REQUESTS:
#         logger.info(
#             "Run stopped at its request limit. "
#             "Run the script again to continue."
#         )
#     else:
#         logger.info(
#             "All eligible availability entries were processed "
#             "in this run."
#         )


# if __name__ == "__main__":
#     main()


def main():

    logger.info("=" * 65)
    logger.info("MURSAD - UN COMTRADE INGESTION STARTED")
    logger.info("=" * 65)

    datasets = get_availability()

    if not datasets:
        logger.error("No availability data found.")
        return

    # Load saved checkpoint
    start_index, availability_hash = load_checkpoint(datasets)

    request_counter = [0]

    completed = 0
    already_complete = 0
    failed = 0
    paused = 0
    skipped = 0

    total_new_pages = 0
    total_new_records = 0

    # Resume directly from the saved position
    for index in range(start_index, len(datasets)):

        dataset = datasets[index]

        reporter = dataset.get("reporterCode")
        year = dataset.get("period")

        logger.info(
            f"Processing availability entry "
            f"{index + 1}/{len(datasets)}"
        )

        # Invalid entries
        if reporter is None or year is None:
            skipped += 1
            save_checkpoint(index + 1, availability_hash)
            continue

        year = int(year)

        # Year filter
        if not START_YEAR <= year <= END_YEAR:
            skipped += 1
            save_checkpoint(index + 1, availability_hash)
            continue

        # Empty datasets
        if int(dataset.get("totalRecords", 0)) == 0:
            skipped += 1
            save_checkpoint(index + 1, availability_hash)
            continue

        result = download_dataset(
            reporter,
            year,
            request_counter
        )

        total_new_pages += result["new_pages"]
        total_new_records += result["new_records"]

        if result["status"] == "completed":

            completed += 1

            if result["already_complete"]:
                already_complete += 1

            # Save progress only after the dataset is complete
            save_checkpoint(index + 1, availability_hash)

        elif result["status"] == "failed":

            failed += 1

            logger.error(
                "Dataset failed. Checkpoint not advanced. "
                "It will be retried next run."
            )
            break

        elif result["status"] == "paused":

            paused += 1

            logger.warning(
                "Request limit reached. "
                "Checkpoint preserved for the current dataset."
            )
            break

    logger.info("=" * 65)
    logger.info("INGESTION RUN FINISHED")
    logger.info("=" * 65)

    logger.info(f"Completed datasets: {completed}")
    logger.info(f"Already complete datasets: {already_complete}")
    logger.info(f"Failed datasets: {failed}")
    logger.info(f"Paused datasets: {paused}")
    logger.info(f"Skipped entries: {skipped}")

    logger.info(f"New pages downloaded: {total_new_pages}")
    logger.info(f"New records downloaded: {total_new_records}")

    logger.info(
        f"Successful data API requests: {request_counter[0]}"
    )

    logger.info(f"Maximum requests per run: {MAX_REQUESTS}")

    logger.info("=" * 65)


if __name__ == "__main__":
    main()

