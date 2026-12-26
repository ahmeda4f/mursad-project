import requests
import json
import time
import re

from pathlib import Path
from urllib.parse import urljoin, urlparse, unquote
from bs4 import BeautifulSoup


# ==========================================
# CONFIGURATION
# ==========================================

BASE_URL = "https://mof.gov.eg"

PAGE_URL = (
    BASE_URL +
    "/ar/financial-data/financial-performance-indicators/"
    "monthly-financial-report"
)

START_YEAR = 2006
END_YEAR = 2026

OUTPUT_ROOT = Path("Egypt_MOF_Reports")

HEADERS = {
    "User-Agent": "Mozilla/5.0"
}

TIMEOUT = 90
DELAY = 0.5
MAX_PAGES = 50

OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)

session = requests.Session()
session.headers.update(HEADERS)


# ==========================================
# GET MONTH PAGE
# ==========================================

def get_page(year, month, page=1):

    params = {
        "year": year,
        "month": month
    }

    if page > 1:
        params["page"] = page

    response = session.get(
        PAGE_URL,
        params=params,
        timeout=TIMEOUT
    )

    response.raise_for_status()

    return response.text


# ==========================================
# EXTRACT REPORT LINKS
# ==========================================

def extract_reports(html):

    soup = BeautifulSoup(html, "html.parser")

    reports = []
    seen = set()

    for a in soup.find_all("a", href=True):

        url = urljoin(BASE_URL, a["href"])

        parsed = urlparse(url)

        host = parsed.netloc.lower()

        # Accept Ministry main domain and subdomains
        if not (
            host == "mof.gov.eg"
            or host.endswith(".mof.gov.eg")
        ):
            continue

        extension = Path(
            unquote(parsed.path)
        ).suffix.lower()

        if extension not in [".pdf", ".xls", ".xlsx"]:
            continue

        # Ignore query parameters for deduplication
        unique_key = (
            host,
            parsed.path.lower()
        )

        if unique_key in seen:
            continue

        seen.add(unique_key)

        # Extract surrounding report information
        parent = a.find_parent(
            ["div", "article", "li"]
        )

        title = ""

        if parent:
            title = parent.get_text(
                " ",
                strip=True
            )

        reports.append({
            "url": url,
            "extension": extension,
            "title": title
        })

    return reports


# ==========================================
# FILE VALIDATION
# ==========================================

def validate_file(path, extension):

    with open(path, "rb") as file:
        signature = file.read(8)

    if extension == ".pdf":
        return signature.startswith(b"%PDF")

    if extension == ".xlsx":
        return signature.startswith(b"PK")

    if extension == ".xls":
        return signature.startswith(
            bytes.fromhex("D0CF11E0A1B11AE1")
        )

    return False


# ==========================================
# DOWNLOAD FILE
# ==========================================

def download_file(report, destination):

    if destination.exists() and destination.stat().st_size > 0:

        if validate_file(
            destination,
            report["extension"]
        ):
            print(f"[SKIPPED] {destination.name}")
            return True

        destination.unlink()

    temp_path = Path(str(destination) + ".part")

    try:

        with session.get(
            report["url"],
            stream=True,
            timeout=TIMEOUT
        ) as response:

            response.raise_for_status()

            with open(temp_path, "wb") as file:

                for chunk in response.iter_content(
                    chunk_size=64 * 1024
                ):

                    if chunk:
                        file.write(chunk)

        if not validate_file(
            temp_path,
            report["extension"]
        ):

            print(f"[INVALID] {destination.name}")

            temp_path.unlink(missing_ok=True)

            return False

        temp_path.replace(destination)

        size = destination.stat().st_size / 1024

        print(
            f"[SUCCESS] {destination.name} "
            f"({size:.1f} KB)"
        )

        return True

    except Exception as error:

        print(f"[ERROR] {destination.name}: {error}")

        temp_path.unlink(missing_ok=True)

        return False


# ==========================================
# EXTRACT ALL PAGINATION PAGES
# ==========================================

def get_all_month_reports(year, month):

    all_reports = []
    seen = set()

    for page in range(1, MAX_PAGES + 1):

        print(f"  Reading page {page}...")

        try:

            html = get_page(
                year,
                month,
                page
            )

        except requests.RequestException as error:

            print(f"  [PAGE ERROR] {error}")
            break

        reports = extract_reports(html)

        new_reports = []

        for report in reports:

            if report["url"] not in seen:

                seen.add(report["url"])

                new_reports.append(report)

        if not new_reports:

            print("  No more reports.")
            break

        all_reports.extend(new_reports)

        print(
            f"  Found {len(new_reports)} new files."
        )

        time.sleep(DELAY)

    return all_reports


# ==========================================
# PROCESS ONE MONTH
# ==========================================

def process_month(year, month):

    print("\n" + "=" * 65)
    print(f"PROCESSING {year}-{month:02d}")
    print("=" * 65)

    reports = get_all_month_reports(
        year,
        month
    )

    if not reports:

        print("[NO REPORTS FOUND]")

        return {
            "year": year,
            "month": month,
            "discovered": 0,
            "successful": 0,
            "failed": 0
        }

    output_dir = (
        OUTPUT_ROOT
        / str(year)
        / f"{month:02d}"
    )

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    print(f"\nTotal discovered: {len(reports)}")

    manifest = []

    successful = 0

    for index, report in enumerate(reports, start=1):

        # Stable filenames without assuming report categories
        filename = (
            f"{index:03d}_"
            f"{year}_{month:02d}"
            f"{report['extension']}"
        )

        destination = output_dir / filename

        success = download_file(
            report,
            destination
        )

        manifest.append({
            "year": year,
            "month": month,
            "index": index,
            "filename": filename,
            "title": report["title"],
            "url": report["url"],
            "extension": report["extension"],
            "success": success
        })

        if success:
            successful += 1

        time.sleep(DELAY)

    # Save monthly manifest

    with open(
        output_dir / "manifest.json",
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            manifest,
            file,
            ensure_ascii=False,
            indent=4
        )

    return {
        "year": year,
        "month": month,
        "discovered": len(reports),
        "successful": successful,
        "failed": len(reports) - successful
    }


# ==========================================
# MAIN
# ==========================================

def main():

    print("=" * 65)
    print("EGYPT MINISTRY OF FINANCE")
    print("HISTORICAL MONTHLY REPORT EXTRACTOR")
    print("=" * 65)

    results = []

    total_months = (
        (END_YEAR - START_YEAR + 1) * 12
    )

    counter = 0

    for year in range(
        START_YEAR,
        END_YEAR + 1
    ):

        for month in range(1, 13):

            counter += 1

            print(
                f"\n[{counter}/{total_months}] "
                f"{year}-{month:02d}"
            )

            result = process_month(
                year,
                month
            )

            results.append(result)

            # Save progress after every month
            summary_path = (
                OUTPUT_ROOT /
                "extraction_summary.json"
            )

            with open(
                summary_path,
                "w",
                encoding="utf-8"
            ) as file:

                json.dump(
                    results,
                    file,
                    ensure_ascii=False,
                    indent=4
                )

            time.sleep(DELAY)

    # ======================================
    # FINAL SUMMARY
    # ======================================

    total_discovered = sum(
        r["discovered"] for r in results
    )

    total_successful = sum(
        r["successful"] for r in results
    )

    total_failed = sum(
        r["failed"] for r in results
    )

    months_with_data = sum(
        1 for r in results
        if r["discovered"] > 0
    )

    print("\n" + "=" * 65)
    print("EXTRACTION COMPLETED")
    print("=" * 65)

    print(f"Months checked: {len(results)}")
    print(f"Months with data: {months_with_data}")
    print(f"Files discovered: {total_discovered}")
    print(f"Successful: {total_successful}")
    print(f"Failed: {total_failed}")

    print(
        f"\nOutput: {OUTPUT_ROOT.resolve()}"
    )


if __name__ == "__main__":
    main()
