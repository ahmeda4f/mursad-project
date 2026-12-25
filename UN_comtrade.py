#!/usr/bin/env python3
"""Download minerals and metals trade data from the official UN Comtrade API.

Setup:  pip install requests
Run:    python download_un_data.py             (both parts)
        python download_un_data.py --part 1    (all countries, by chapter)
        python download_un_data.py --part 2    (Egypt, by partner, 4-digit)
        python download_un_data.py --refresh 2024 2025   (re-download years)

Needs a free API key from https://comtradedeveloper.un.org
(product "comtrade - v1"). Set COMTRADE_KEY or paste it when asked.
"""
import argparse
import csv
import getpass
import os
import sys
import time
from pathlib import Path

import requests

# Minerals and metals (HS chapters). Edit this list to change the scope.
CHAPTERS = [
    "25", "26", "27",                    # salt/stone/cement, ores, mineral fuels
    "71",                                # precious stones and metals (gold)
    "72", "73", "74", "75", "76",        # iron, steel, copper, nickel, aluminium
    "78", "79", "80", "81", "82", "83",  # lead, zinc, tin, others, metal goods
]
YEARS = range(1988, 2026)
EGYPT = 818
WORLD = 0

API = "https://comtradeapi.un.org/data/v1/get/C/A/HS"
HS_LIST = "https://comtradeapi.un.org/files/v1/app/reference/HS.json"
MAX_RECORDS = 100_000   # free-tier limit per call
PAUSE = 1.5             # seconds between calls (free limit: 1 per second)
OUT = Path(__file__).resolve().parent / "UN_data"

COLUMNS = [
    "refYear", "reporterCode", "reporterISO", "reporterDesc",
    "partnerCode", "partnerISO", "partnerDesc", "flowCode", "flowDesc",
    "classificationCode", "cmdCode", "cmdDesc", "primaryValue",
    "cifvalue", "fobvalue", "netWgt", "qty", "qtyUnitAbbr",
]

session = requests.Session()


def get_json(url, params=None):
    """GET with retries. Stops cleanly if the key or daily quota fails."""
    for attempt in range(1, 6):
        try:
            r = session.get(url, params=params, timeout=180)
        except requests.RequestException as e:
            print(f"  network error: {e}")
            time.sleep(10 * attempt)
            continue
        if r.status_code == 200:
            time.sleep(PAUSE)
            return r.json()
        if r.status_code in (401, 403):
            sys.exit(f"\nStopped (HTTP {r.status_code}): {r.text[:300]}\n"
                     "Check your key. If the daily limit is used up, run again "
                     "tomorrow; finished years are skipped.")
        if r.status_code == 429 or r.status_code >= 500:
            print(f"  HTTP {r.status_code}, retry {attempt}/5")
            time.sleep(15 * attempt)
            continue
        sys.exit(f"HTTP {r.status_code}: {r.text[:500]}")
    sys.exit("Gave up after 5 tries. Run again later to resume.")


def four_digit_codes():
    items = get_json(HS_LIST)["results"]
    codes = sorted({str(i["id"]) for i in items
                    if len(str(i["id"])) == 4 and str(i["id"])[:2] in CHAPTERS
                    and str(i["id"]).isdigit()})
    if not codes:
        sys.exit("No 4-digit codes found in the HS reference list.")
    return codes


def fetch(year, codes, extra):
    """Fetch one year. Splits the code list if the record limit is reached."""
    params = {
        "period": year,
        "cmdCode": ",".join(codes),
        "flowCode": "M,X",
        "partner2Code": 0,      # these three keep totals only,
        "customsCode": "C00",   # so values are not counted twice
        "motCode": 0,
        "maxRecords": MAX_RECORDS,
        "includeDesc": "true",
        **extra,
    }
    body = get_json(API, params)
    if body.get("error"):
        sys.exit(f"API error for {year}: {body['error']}")
    rows = body.get("data") or []
    if len(rows) < MAX_RECORDS:
        return rows
    if len(codes) == 1:
        sys.exit(f"{year}, code {codes[0]}: too many records for one call.")
    mid = len(codes) // 2
    return fetch(year, codes[:mid], extra) + fetch(year, codes[mid:], extra)


def save_csv(path, rows):
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    tmp.replace(path)   # a half-written file never counts as finished


def combine(folder, target):
    files = sorted(folder.glob("*.csv"))
    if not files:
        return
    with target.open("w", newline="", encoding="utf-8-sig") as out:
        w = csv.DictWriter(out, fieldnames=COLUMNS)
        w.writeheader()
        for path in files:
            with path.open(newline="", encoding="utf-8-sig") as f:
                w.writerows(csv.DictReader(f))
    print(f"Combined file: {target}")


def download(name, codes, extra, refresh):
    folder = OUT / name
    folder.mkdir(parents=True, exist_ok=True)
    for year in YEARS:
        path = folder / f"{name}_{year}.csv"
        if path.exists() and year not in refresh:
            continue
        rows = fetch(year, codes, extra)
        if rows:
            save_csv(path, rows)
        print(f"{name} {year}: {len(rows):,} rows")
    combine(folder, OUT / f"{name}_1988_2025.csv")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--part", type=int, choices=[1, 2])
    ap.add_argument("--refresh", type=int, nargs="+", default=[])
    args = ap.parse_args()

    key = os.environ.get("COMTRADE_KEY") or getpass.getpass("Comtrade API key: ")
    session.headers["Ocp-Apim-Subscription-Key"] = key.strip()

    if args.part in (None, 1):
        # No reporterCode = all reporting countries
        download("all_countries", CHAPTERS, {"partnerCode": WORLD}, args.refresh)
    if args.part in (None, 2):
        # No partnerCode = every partner (includes the World total, code 0)
        download("egypt", four_digit_codes(), {"reporterCode": EGYPT}, args.refresh)


if __name__ == "__main__":
    main()
