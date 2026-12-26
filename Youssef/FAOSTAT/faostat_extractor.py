
import argparse
import csv
import json
import logging
import zipfile
from pathlib import Path

import requests


# =========================
# Configuration
# =========================

CATALOGUE_URL = (
    "https://bulks-faostat.fao.org/production/datasets_E.json"
)

# Current structure:
# Youssef/FAOSTAT/faostat_extractor.py
PROJECT_DIR = Path(__file__).resolve().parents[1]

OUTPUT_DIR = PROJECT_DIR / "data" / "raw" / "faostat"
TEMP_DIR = PROJECT_DIR / "temp" / "faostat"
LOG_DIR = PROJECT_DIR / "logs"
METADATA_DIR = PROJECT_DIR / "metadata"

MANIFEST_FILE = METADATA_DIR / "faostat_manifest.json"
LOG_FILE = LOG_DIR / "faostat.log"

DATASETS = {
    "production": {
        "code": "QCL",
        "filename": "FAOSTAT_production.csv",
    },
    "trade": {
        "code": "TM",
        "filename": "FAOSTAT_trade.csv",
    },
    "food_balances": {
        "code": "FBS",
        "filename": "FAOSTAT_food_balances.csv",
    },
}


# =========================
# Setup & Logging
# =========================

logger = logging.getLogger(__name__)


def setup():
    for folder in [
        OUTPUT_DIR,
        TEMP_DIR,
        LOG_DIR,
        METADATA_DIR,
    ]:
        folder.mkdir(parents=True, exist_ok=True)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        handlers=[
            logging.FileHandler(LOG_FILE, encoding="utf-8"),
            logging.StreamHandler(),
        ],
        force=True,
    )


# =========================
# Manifest
# =========================

def load_manifest():
    if not MANIFEST_FILE.exists():
        return {}

    try:
        with open(MANIFEST_FILE, "r", encoding="utf-8") as file:
            return json.load(file)

    except (json.JSONDecodeError, OSError):
        logger.warning(
            "Manifest could not be read. Starting a new one."
        )
        return {}


def save_manifest(manifest):
    temporary_file = MANIFEST_FILE.with_suffix(".json.tmp")

    with open(temporary_file, "w", encoding="utf-8") as file:
        json.dump(manifest, file, indent=4)

    temporary_file.replace(MANIFEST_FILE)


# =========================
# Catalogue
# =========================

def get_catalogue():
    logger.info("Fetching FAOSTAT catalogue...")

    response = requests.get(
        CATALOGUE_URL,
        timeout=60,
    )
    response.raise_for_status()

    datasets = response.json()["Datasets"]["Dataset"]

    return {
        dataset["DatasetCode"]: dataset
        for dataset in datasets
    }


# =========================
# Validation
# =========================

def validate_csv(file_path):
    if not file_path.exists() or file_path.stat().st_size == 0:
        return False

    try:
        with open(
            file_path,
            "r",
            encoding="utf-8-sig",
            newline="",
        ) as file:
            reader = csv.reader(file)
            header = next(reader, None)

        return (
            header is not None
            and len(header) > 1
            and any(column.strip() for column in header)
        )

    except (OSError, UnicodeDecodeError, csv.Error):
        return False


# =========================
# Download
# =========================

def download_dataset(dataset):
    code = dataset["DatasetCode"]
    url = dataset["FileLocation"]

    zip_path = TEMP_DIR / f"{code}.zip"
    partial_path = TEMP_DIR / f"{code}.zip.part"

    logger.info(
        "Downloading %s...",
        dataset["DatasetName"],
    )
    logger.info(
        "Expected compressed size: %s",
        dataset.get("FileSize"),
    )

    try:
        with requests.get(
            url,
            stream=True,
            timeout=(30, 300),
        ) as response:

            response.raise_for_status()

            with open(partial_path, "wb") as file:
                for chunk in response.iter_content(
                    chunk_size=1024 * 1024
                ):
                    if chunk:
                        file.write(chunk)

        partial_path.replace(zip_path)

        logger.info("Download completed: %s", zip_path)

        return zip_path

    except Exception:
        if partial_path.exists():
            partial_path.unlink()

        raise


# =========================
# Extraction
# =========================

def extract_dataset(zip_path, output_path):
    logger.info("Validating ZIP archive...")

    with zipfile.ZipFile(zip_path, "r") as archive:

        corrupted_file = archive.testzip()

        if corrupted_file:
            raise RuntimeError(
                f"Corrupted file inside ZIP: {corrupted_file}"
            )

        csv_files = [
            name
            for name in archive.namelist()
            if name.lower().endswith(".csv")
            and "all_data_(normalized)" in name.lower()
        ]

        if len(csv_files) != 1:
            raise RuntimeError(
                f"Expected one normalized CSV, found: {csv_files}"
            )

        csv_name = csv_files[0]

        partial_output = output_path.with_suffix(".csv.part")

        logger.info("Extracting: %s", csv_name)

        try:
            with archive.open(csv_name) as source:
                with open(partial_output, "wb") as target:

                    while True:
                        chunk = source.read(1024 * 1024)

                        if not chunk:
                            break

                        target.write(chunk)

            if not validate_csv(partial_output):
                raise RuntimeError(
                    "Extracted CSV failed validation."
                )

            partial_output.replace(output_path)

        except Exception:
            if partial_output.exists():
                partial_output.unlink()

            raise

    logger.info("CSV extracted: %s", output_path)


# =========================
# Dataset Processing
# =========================

def process_dataset(dataset_name, catalogue, manifest):
    config = DATASETS[dataset_name]

    code = config["code"]
    filename = config["filename"]

    output_path = OUTPUT_DIR / filename

    if code not in catalogue:
        raise RuntimeError(
            f"Dataset {code} was not found in FAOSTAT catalogue."
        )

    dataset = catalogue[code]
    current_update = dataset.get("DateUpdate")

    logger.info(
        "Processing %s (%s)",
        dataset["DatasetName"],
        code,
    )

    previous_record = manifest.get(code, {})

    # Skip only when the source version is available,
    # unchanged, and the existing CSV is valid.
    if (
        current_update
        and validate_csv(output_path)
        and previous_record.get("date_update") == current_update
    ):
        logger.info(
            "No update detected for %s. Skipping.",
            code,
        )
        return

    zip_path = download_dataset(dataset)

    extract_dataset(zip_path, output_path)

    manifest[code] = {
        "date_update": current_update,
        "filename": filename,
        "source_url": dataset["FileLocation"],
    }

    save_manifest(manifest)

    logger.info(
        "Successfully processed %s.",
        code,
    )

    # Remove temporary ZIP after successful extraction.
    if zip_path.exists():
        zip_path.unlink()


# =========================
# Main
# =========================

def main():
    parser = argparse.ArgumentParser(
        description="Download and extract FAOSTAT datasets."
    )

    parser.add_argument(
        "--dataset",
        choices=[
            "production",
            "trade",
            "food_balances",
            "all",
        ],
        default="all",
        help="Dataset to download. Default: all",
    )

    args = parser.parse_args()

    setup()

    try:
        catalogue = get_catalogue()
        manifest = load_manifest()

        selected_datasets = (
            list(DATASETS.keys())
            if args.dataset == "all"
            else [args.dataset]
        )

        failed_datasets = []

        for dataset_name in selected_datasets:
            try:
                process_dataset(
                    dataset_name,
                    catalogue,
                    manifest,
                )

            except Exception as error:
                failed_datasets.append(dataset_name)

                logger.exception(
                    "Failed to process %s: %s",
                    dataset_name,
                    error,
                )

        save_manifest(manifest)

        if failed_datasets:
            raise RuntimeError(
                "FAOSTAT extraction failed for: "
                + ", ".join(failed_datasets)
            )

        logger.info(
            "FAOSTAT extraction completed successfully."
        )

    except Exception:
        logger.exception("FAOSTAT extraction failed.")
        raise


if __name__ == "__main__":
    main()
