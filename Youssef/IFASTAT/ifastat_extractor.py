
import argparse
import csv
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import requests


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "ifastat"
TEMP_DIR = PROJECT_DIR / "temp" / "ifastat"
LOG_DIR = PROJECT_DIR / "logs"
METADATA_DIR = PROJECT_DIR / "metadata"

DATA_URL = (
    "https://cms.ifastat.org/media/e0qkyr1d/"
    "1961-2024-fertilizer-consumption-nutrient-totals-nutrient-tonnes-country.csv"
)

FILE_NAME = "IFASTAT_fertilizer_consumption.csv"

DATA_FILE = RAW_DIR / FILE_NAME
TEMP_FILE = TEMP_DIR / f"{FILE_NAME}.part"

LOG_FILE = LOG_DIR / "ifastat_extractor.log"
MANIFEST_FILE = METADATA_DIR / "ifastat_manifest.json"

EXPECTED_COLUMNS = [
    "Nutrient",
    "Region",
    "Country",
    "Country Alpha-3 code",
    "Year",
    "Granularity",
    "Unit",
    "Indicator",
    "Value",
]

CHUNK_SIZE = 100_000


# ==========================================
# DIRECTORY SETUP
# ==========================================

def setup_directories():

    for folder in [
        RAW_DIR,
        TEMP_DIR,
        LOG_DIR,
        METADATA_DIR,
    ]:
        folder.mkdir(parents=True, exist_ok=True)


# ==========================================
# LOGGING
# ==========================================

logger = logging.getLogger("ifastat_extractor")


def setup_logging():

    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    formatter = logging.Formatter(
        "%(asctime)s - %(levelname)s - %(message)s"
    )

    file_handler = logging.FileHandler(
        LOG_FILE,
        encoding="utf-8"
    )

    console_handler = logging.StreamHandler()

    file_handler.setFormatter(formatter)
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)


# ==========================================
# HTTP SESSION
# ==========================================

def create_session():

    session = requests.Session()

    session.headers.update({
        "User-Agent": "Mozilla/5.0 IFASTATDataCollector/1.0"
    })

    return session


# ==========================================
# MANIFEST MANAGEMENT
# ==========================================

def load_manifest():

    if not MANIFEST_FILE.exists():
        return {}

    try:

        with open(
            MANIFEST_FILE,
            "r",
            encoding="utf-8"
        ) as file:

            return json.load(file)

    except (json.JSONDecodeError, OSError):

        logger.warning(
            "Manifest could not be read. Starting a new manifest."
        )

        return {}


def save_manifest(manifest):

    temporary_manifest = MANIFEST_FILE.with_suffix(".json.tmp")

    with open(
        temporary_manifest,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            manifest,
            file,
            indent=4,
            ensure_ascii=False
        )

    temporary_manifest.replace(MANIFEST_FILE)


# ==========================================
# DATA VALIDATION
# ==========================================

def validate_dataset(file_path):

    if not file_path.exists():
        raise FileNotFoundError(
            f"Dataset not found: {file_path}"
        )

    if file_path.stat().st_size == 0:
        raise ValueError("Dataset is empty.")

    total_rows = 0
    min_year = None
    max_year = None
    countries = set()

    try:

        with open(
            file_path,
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.reader(file)

            header = next(reader, None)

            if header != EXPECTED_COLUMNS:
                raise ValueError(
                    "Unexpected dataset columns. "
                    f"Found: {header}"
                )

            for row in reader:

                if len(row) != len(EXPECTED_COLUMNS):
                    raise ValueError(
                        f"Invalid number of columns at row "
                        f"{total_rows + 2}"
                    )

                total_rows += 1

                year = row[4].strip()
                country = row[2].strip()

                if year:
                    try:
                        year_value = int(float(year))
                    except ValueError:
                        raise ValueError(
                            f"Invalid year value: {year}"
                        )

                    min_year = (
                        year_value if min_year is None
                        else min(min_year, year_value)
                    )

                    max_year = (
                        year_value if max_year is None
                        else max(max_year, year_value)
                    )

                if country:
                    countries.add(country)

    except (UnicodeDecodeError, csv.Error) as error:

        raise ValueError(
            f"CSV validation failed: {error}"
        ) from error

    if total_rows == 0:
        raise ValueError("Dataset contains no data rows.")

    if min_year is None or max_year is None:
        raise ValueError("Dataset has no valid year values.")

    if not countries:
        raise ValueError("Dataset has no country values.")

    result = {
        "rows": total_rows,
        "columns": len(EXPECTED_COLUMNS),
        "min_year": min_year,
        "max_year": max_year,
        "countries": len(countries),
        "file_size_bytes": file_path.stat().st_size,
    }

    logger.info("Dataset validation successful.")
    logger.info("Rows: %s", total_rows)
    logger.info("Columns: %s", len(EXPECTED_COLUMNS))
    logger.info("Year range: %s - %s", min_year, max_year)
    logger.info("Countries: %s", len(countries))
    logger.info(
        "File size: %.2f MB",
        result["file_size_bytes"] / (1024 ** 2)
    )

    return result


# ==========================================
# DOWNLOAD DATASET
# ==========================================

def download_dataset(session):

    logger.info("Starting IFASTAT dataset download.")

    downloaded_size = 0

    try:

        with session.get(
            DATA_URL,
            stream=True,
            timeout=(15, 300)
        ) as response:

            response.raise_for_status()

            content_type = response.headers.get(
                "Content-Type", ""
            ).lower()

            if "text/html" in content_type:
                raise ValueError(
                    "Expected CSV but received HTML."
                )

            with open(TEMP_FILE, "wb") as file:

                for chunk in response.iter_content(
                    chunk_size=1024 * 1024
                ):

                    if chunk:

                        file.write(chunk)
                        downloaded_size += len(chunk)

        if downloaded_size == 0:
            raise ValueError("Downloaded file is empty.")

        logger.info(
            "Download completed. Size: %s bytes",
            downloaded_size
        )

    except Exception:

        TEMP_FILE.unlink(missing_ok=True)

        logger.exception("Dataset download failed.")

        raise


# ==========================================
# INCREMENTAL EXTRACTION
# ==========================================

def process_dataset(force=False):

    manifest = load_manifest()

    previous_record = manifest.get("fertilizer_consumption", {})

    # Skip only if the existing file is valid and recorded.
    if not force and DATA_FILE.exists():

        try:

            validation = validate_dataset(DATA_FILE)

            if (
                previous_record.get("source_url") == DATA_URL
                and previous_record.get("filename") == FILE_NAME
            ):

                logger.info(
                    "Valid IFASTAT dataset already exists. "
                    "No download required. Skipping."
                )

                return

            logger.info(
                "Existing dataset is valid but not registered "
                "in the manifest. Registering it without download."
            )

            manifest["fertilizer_consumption"] = {
                "filename": FILE_NAME,
                "source_url": DATA_URL,
                "last_extracted": datetime.now(
                    timezone.utc
                ).isoformat(),
                "validation": validation,
                "status": "registered_existing_file",
            }

            save_manifest(manifest)

            return

        except Exception:

            logger.warning(
                "Existing dataset failed validation. "
                "A new download is required."
            )

    session = create_session()

    try:

        download_dataset(session)

        validation = validate_dataset(TEMP_FILE)

        # Replace old file only after successful validation.
        TEMP_FILE.replace(DATA_FILE)

        manifest["fertilizer_consumption"] = {
            "filename": FILE_NAME,
            "source_url": DATA_URL,
            "last_extracted": datetime.now(
                timezone.utc
            ).isoformat(),
            "validation": validation,
            "status": "success",
        }

        save_manifest(manifest)

        logger.info(
            "IFASTAT dataset saved successfully: %s",
            DATA_FILE
        )

    finally:

        session.close()
        TEMP_FILE.unlink(missing_ok=True)


# ==========================================
# MAIN
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="Extract IFASTAT fertilizer consumption data."
    )

    parser.add_argument(
        "--force",
        action="store_true",
        help="Force dataset download even if a valid file exists."
    )

    args = parser.parse_args()

    setup_directories()
    setup_logging()

    logger.info("Starting IFASTAT extraction.")

    try:

        process_dataset(force=args.force)

        logger.info(
            "IFASTAT extraction completed successfully."
        )

    except Exception:

        logger.exception("IFASTAT extraction failed.")

        raise


if __name__ == "__main__":
    main()
