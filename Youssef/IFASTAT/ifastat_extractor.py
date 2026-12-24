
from pathlib import Path
import logging
import requests
import pandas as pd


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

BASE_DIR = Path(__file__).resolve().parent

RAW_DIR = BASE_DIR / "data" / "raw"
LOG_DIR = BASE_DIR / "logs"

DATA_URL = (
    "https://cms.ifastat.org/media/e0qkyr1d/"
    "1961-2024-fertilizer-consumption-nutrient-totals-nutrient-tonnes-country.csv"
)

FILE_NAME = (
    "1961-2024-fertilizer-consumption-nutrient-totals-"
    "nutrient-tonnes-country.csv"
)

DATA_FILE = RAW_DIR / FILE_NAME
TEMP_FILE = RAW_DIR / f"{FILE_NAME}.part"

RAW_DIR.mkdir(parents=True, exist_ok=True)
LOG_DIR.mkdir(parents=True, exist_ok=True)


# ==========================================
# LOGGING
# ==========================================

logging.basicConfig(
    filename=LOG_DIR / "ifastat_extractor.log",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


# ==========================================
# HTTP SESSION
# ==========================================

session = requests.Session()

session.headers.update({
    "User-Agent": "Mozilla/5.0 IFASTATDataCollector/1.0"
})


# ==========================================
# DOWNLOAD DATASET
# ==========================================

def download_dataset():

    logging.info("Starting IFASTAT dataset download.")

    try:
        response = session.get(
            DATA_URL,
            stream=True,
            timeout=(15, 120)
        )

        response.raise_for_status()

        content_type = response.headers.get(
            "Content-Type", ""
        ).lower()

        if "text/html" in content_type:
            raise ValueError(
                "Expected CSV but received HTML."
            )

        downloaded_size = 0

        with open(TEMP_FILE, "wb") as file:

            for chunk in response.iter_content(
                chunk_size=1024 * 1024
            ):

                if chunk:
                    file.write(chunk)
                    downloaded_size += len(chunk)

        if downloaded_size == 0:
            raise ValueError("Downloaded file is empty.")

        # Replace the final file only after download completes.
        TEMP_FILE.replace(DATA_FILE)

        logging.info(
            "Download completed. Size: %s bytes",
            downloaded_size
        )

        print("Dataset downloaded successfully.")
        print(f"File: {DATA_FILE}")
        print(f"Size: {downloaded_size:,} bytes")

    except Exception:

        TEMP_FILE.unlink(missing_ok=True)

        logging.exception("Dataset download failed.")
        raise


# ==========================================
# VALIDATE DATASET
# ==========================================

def validate_dataset():

    if not DATA_FILE.exists():

        raise FileNotFoundError(
            f"Dataset not found: {DATA_FILE}"
        )

    expected_columns = [
        "Nutrient",
        "Region",
        "Country",
        "Country Alpha-3 code",
        "Year",
        "Granularity",
        "Unit",
        "Indicator",
        "Value"
    ]

    df = pd.read_csv(DATA_FILE)

    if list(df.columns) != expected_columns:

        raise ValueError(
            "Unexpected dataset structure. "
            f"Found columns: {list(df.columns)}"
        )

    print("\nIFASTAT Dataset Validation")
    print("=" * 40)

    print(f"Rows: {len(df):,}")
    print(f"Columns: {len(df.columns)}")
    print(
        f"File Size: "
        f"{DATA_FILE.stat().st_size / (1024 ** 2):.2f} MB"
    )

    print(
        f"Year Range: "
        f"{df['Year'].min()} - {df['Year'].max()}"
    )

    print(f"Countries: {df['Country'].nunique()}")

    print("\nMissing Values:")
    print(df.isnull().sum())

    print("\nDuplicate Rows:")
    print(df.duplicated().sum())

    logging.info(
        "Validation completed. Rows=%s, Columns=%s",
        len(df),
        len(df.columns)
    )


# ==========================================
# MAIN
# ==========================================

def main():

    try:

        download_dataset()

        validate_dataset()

        print("\nIFASTAT extraction completed successfully.")

    except Exception as error:

        print(f"\nExtraction failed: {error}")


if __name__ == "__main__":
    main()
