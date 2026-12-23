"""Download World Bank monthly commodity prices (the "Pink Sheet").

Usage:
    python worldbank_extractor.py
    python worldbank_extractor.py --start 2015-01
    python worldbank_extractor.py --file some.xlsx   # parse a saved copy

Output, in data/worldbank/:
    CMO-Historical-Data-Monthly.xlsx   the original workbook
    prices.csv                         date, commodity, price, unit
    manifest.json                      source, time and row counts

Source: World Bank Commodity Markets (Pink Sheet), CC BY 4.0.
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger("worldbank_extractor")

PAGE_URL = "https://www.worldbank.org/en/research/commodity-markets"
FILE_NAME = "CMO-Historical-Data-Monthly.xlsx"
LINK = re.compile(r'https://thedocs\.worldbank\.org/[^"\'\s<>]+' + FILE_NAME)
SHEET = "Monthly Prices"

# Commodities that matter for Egypt's imports and budget. Edit as needed.
COMMODITIES = [
    "Wheat, US SRW", "Wheat, US HRW", "Maize", "Rice, Thai 5%",
    "Soybeans", "Soybean oil", "Sunflower oil", "Palm oil", "Sugar, world",
    "Crude oil, Brent", "Natural gas, Europe", "Liquefied natural gas, Japan",
    "DAP", "Urea", "Gold",
]


def clean(name) -> str:
    """Headers can carry footnote stars and stray spaces."""
    return " ".join(str(name or "").replace("*", " ").split())


def make_session():
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry

    session = requests.Session()
    retry = Retry(total=4, backoff_factor=2,
                  status_forcelist=(429, 500, 502, 503, 504))
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def find_file_url(session) -> str:
    """The file address changes over time, so read it from the page."""
    response = session.get(PAGE_URL, timeout=60)
    response.raise_for_status()
    match = LINK.search(response.text)
    if not match:
        raise RuntimeError(f"No link to {FILE_NAME} found on {PAGE_URL}")
    return match.group(0)


def download(session, url: str, target: Path) -> None:
    response = session.get(url, timeout=120)
    response.raise_for_status()
    if not response.content.startswith(b"PK"):  # xlsx files are zip files
        raise ValueError(f"Not an Excel file: {url}")
    partial = target.with_name(target.name + ".part")
    partial.write_bytes(response.content)
    partial.replace(target)


def parse(path: Path, start: str | None = None) -> list[dict]:
    """Turn the wide sheet into one row per month and commodity."""
    from openpyxl import load_workbook

    book = load_workbook(path, read_only=True, data_only=True)
    try:
        rows = list(book[SHEET].iter_rows(values_only=True))
    finally:
        book.close()

    header = next((i for i, row in enumerate(rows)
                   if "Maize" in [clean(c) for c in row]), None)
    if header is None:
        raise ValueError("Header row not found. The sheet layout changed.")

    names = [clean(c) for c in rows[header]]
    units = [clean(c).strip("()") for c in rows[header + 1]]
    missing = [c for c in COMMODITIES if c not in names]
    if missing:
        log.warning("Not in the file: %s", "; ".join(missing))
    columns = {c: names.index(c) for c in COMMODITIES if c in names}

    records = []
    for row in rows[header + 1:]:
        match = re.fullmatch(r"(\d{4})M(\d{2})", clean(row[0]))
        if not match:
            continue
        month = f"{match[1]}-{match[2]}"
        if start and month < start:
            continue
        for commodity, col in columns.items():
            value = row[col] if col < len(row) else None
            if isinstance(value, (int, float)):  # skips "..." gaps
                records.append({"date": month + "-01", "commodity": commodity,
                                "price": value, "unit": units[col]})
    if not records:
        raise ValueError("No prices found. The sheet layout changed.")
    return records


def run(output_dir: str = "data/worldbank", start: str | None = None,
        file: str | None = None) -> dict:
    folder = Path(output_dir)
    folder.mkdir(parents=True, exist_ok=True)

    if file:
        path, url = Path(file), None
    else:
        session = make_session()
        url = find_file_url(session)
        path = folder / FILE_NAME
        log.info("Downloading %s", url)
        download(session, url, path)

    records = parse(path, start)

    csv_path = folder / "prices.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle,
                                fieldnames=["date", "commodity", "price", "unit"])
        writer.writeheader()
        writer.writerows(records)

    manifest = {
        "source": "World Bank Commodity Markets (Pink Sheet), CC BY 4.0",
        "url": url or str(path),
        "extracted_at": datetime.now(timezone.utc).isoformat(),
        "csv": str(csv_path),
        "rows": len(records),
        "commodities": len({r["commodity"] for r in records}),
        "latest_month": max(r["date"] for r in records)[:7],
    }
    (folder / "manifest.json").write_text(json.dumps(manifest, indent=2),
                                          encoding="utf-8")
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output-dir", default="data/worldbank")
    parser.add_argument("--start", help="first month to keep, as YYYY-MM")
    parser.add_argument("--file", help="parse a saved workbook instead")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    print(json.dumps(run(args.output_dir, args.start, args.file), indent=2))
