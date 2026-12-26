
import requests
from pathlib import Path
from datetime import datetime

# ==========================================
# CONFIGURATION
# ==========================================

START_YEAR = 2026
START_MONTH = 12

END_YEAR = datetime.now().year
END_MONTH = datetime.now().month

DOWNLOAD_DIR = Path("USDA_WASDE")

BASE_URL = "https://usda.gov/oce/commodity/wasde"

# ==========================================
# DOWNLOAD FUNCTION
# ==========================================

def download_wasde(year, month):

    filename = f"wasde{month:02d}{year % 100:02d}.xls"

    year_dir = DOWNLOAD_DIR / str(year)
    year_dir.mkdir(parents=True, exist_ok=True)

    file_path = year_dir / filename

    # Skip existing files
    if file_path.exists() and file_path.stat().st_size > 0:
        print(f"SKIPPED | Already exists | {filename}")
        return "SKIPPED"

    url = f"{BASE_URL}/{filename}"

    try:
        response = requests.get(
            url,
            timeout=60,
            headers={"User-Agent": "Mozilla/5.0"}
        )

        if response.status_code == 404:
            print(f"NOT FOUND | {filename}")
            return "NOT_FOUND"

        response.raise_for_status()

        # Validate Excel XLS signature
        if not response.content.startswith(
            bytes.fromhex("D0CF11E0A1B11AE1")
        ):
            print(f"INVALID FILE | {filename}")
            return "INVALID"

        file_path.write_bytes(response.content)

        size_kb = file_path.stat().st_size / 1024

        print(f"SUCCESS | {filename} | {size_kb:.2f} KB")

        return "SUCCESS"

    except requests.exceptions.RequestException as e:

        print(f"ERROR | {filename} | {e}")

        return "ERROR"


# ==========================================
# GENERATE MONTHS
# ==========================================

def generate_months():

    year = START_YEAR
    month = START_MONTH

    while (year, month) <= (END_YEAR, END_MONTH):

        yield year, month

        month += 1

        if month > 12:
            month = 1
            year += 1


# ==========================================
# MAIN
# ==========================================

def main():

    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)

    stats = {
        "SUCCESS": 0,
        "SKIPPED": 0,
        "NOT_FOUND": 0,
        "INVALID": 0,
        "ERROR": 0
    }

    months = list(generate_months())

    print("=" * 55)
    print("USDA WASDE HISTORICAL DOWNLOADER")
    print(f"Period: {START_YEAR}-{START_MONTH:02d} "
          f"to {END_YEAR}-{END_MONTH:02d}")
    print(f"Total months: {len(months)}")
    print("=" * 55)

    for index, (year, month) in enumerate(months, 1):

        print(f"\n[{index}/{len(months)}] {year}-{month:02d}")

        result = download_wasde(year, month)

        stats[result] += 1

    print("\n" + "=" * 55)
    print("DOWNLOAD SUMMARY")
    print("=" * 55)

    for key, value in stats.items():
        print(f"{key}: {value}")

    print(f"\nFiles saved in: {DOWNLOAD_DIR.resolve()}")


if __name__ == "__main__":
    main()
