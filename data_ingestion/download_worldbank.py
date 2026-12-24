
import json
import hashlib
import logging
from pathlib import Path
from datetime import datetime, timezone
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# =====================================
# 1. PROJECT PATHS
# =====================================

BASE_DIR = Path(__file__).resolve().parent

CONFIG_FILE = BASE_DIR / "config" / "worldbank_sources.json"

BRONZE_DIR = BASE_DIR / "data" / "bronze" / "worldbank"

LOG_DIR = BASE_DIR / "logs"

MANIFEST_FILE = BRONZE_DIR / "manifest.jsonl"

BRONZE_DIR.mkdir(parents=True, exist_ok=True)
LOG_DIR.mkdir(parents=True, exist_ok=True)


# =====================================
# 2. LOGGING
# =====================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(
            LOG_DIR / "worldbank_download.log",
            encoding="utf-8"
        ),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)


# =====================================
# 3. HTTP SESSION WITH RETRIES
# =====================================

def create_session():

    session = requests.Session()

    retry_strategy = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"]
    )

    adapter = HTTPAdapter(max_retries=retry_strategy)

    session.mount("https://", adapter)
    session.mount("http://", adapter)

    session.headers.update({
        "User-Agent": "Marsad-Data-Pipeline/1.0"
    })

    return session


# =====================================
# 4. CHECKSUM
# =====================================

def calculate_sha256(file_path):

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:

        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


# =====================================
# 5. DOWNLOAD WORLD BANK DATASET
# =====================================

def download_dataset(session, dataset):

    name = dataset["name"]
    url = dataset["download_url"]

    if not url.startswith(("https://", "http://")):
        raise ValueError(f"Invalid URL: {name}")

    logger.info(f"Starting download: {name}")

    response = session.get(
        url,
        timeout=(20, 180),
        stream=True
    )

    response.raise_for_status()

    content_type = response.headers.get(
        "Content-Type", ""
    ).lower()

    if "text/html" in content_type:
        raise ValueError(
            "Received an HTML page instead of Excel. "
            "Check the download URL."
        )

    # Pink Sheet is an Excel workbook
    extension = Path(urlparse(url).path).suffix or ".xlsx"

    if extension.lower() != ".xlsx":
        raise ValueError(
            f"Expected XLSX file, received extension: {extension}"
        )

    run_date = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%SZ"
    )

    dataset_folder = BRONZE_DIR / name / run_date

    dataset_folder.mkdir(parents=True, exist_ok=True)

    file_path = dataset_folder / f"{name}.xlsx"

    with open(file_path, "wb") as output_file:

        for chunk in response.iter_content(
            chunk_size=1024 * 1024
        ):

            if chunk:
                output_file.write(chunk)

    if file_path.stat().st_size == 0:
        file_path.unlink(missing_ok=True)
        raise ValueError("Downloaded file is empty")

    checksum = calculate_sha256(file_path)

    metadata = {
        "dataset": name,
        "downloaded_at_utc": run_date,
        "file_path": str(file_path.relative_to(BASE_DIR)),
        "file_size_bytes": file_path.stat().st_size,
        "sha256": checksum,
        "source_url": url,
        "status": "success"
    }

    with open(
        MANIFEST_FILE,
        "a",
        encoding="utf-8"
    ) as manifest:

        manifest.write(
            json.dumps(metadata, ensure_ascii=False) + "\n"
        )

    logger.info(
        f"Downloaded successfully: {name} "
        f"| Size: {metadata['file_size_bytes']} bytes"
    )

    return metadata


# =====================================
# 6. MAIN PIPELINE
# =====================================

def main():

    logger.info("========== WORLD BANK PIPELINE STARTED ==========")

    with open(CONFIG_FILE, "r", encoding="utf-8") as file:
        config = json.load(file)

    session = create_session()

    successful = 0
    failed = 0

    for dataset in config["datasets"]:

        try:

            download_dataset(session, dataset)
            successful += 1

        except Exception:

            failed += 1

            logger.exception(
                f"Failed dataset: {dataset.get('name', 'unknown')}"
            )

    logger.info("========== WORLD BANK PIPELINE FINISHED ==========")
    logger.info(f"Successful downloads: {successful}")
    logger.info(f"Failed downloads: {failed}")

    if failed > 0:
        raise RuntimeError(
            f"World Bank pipeline failed for {failed} dataset(s)"
        )


if __name__ == "__main__":
    main()
