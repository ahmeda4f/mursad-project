from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import sys
import time
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
load_dotenv(SCRIPT_DIR / ".env")

API_KEY = os.getenv("UN_COMTRADE_API_KEY")
URL = "https://comtradeapi.un.org/data/v1/get/C/A/HS"

RAW_DIR = PROJECT_DIR / "data" / "raw" / "un_comtrade"
TEMP_DIR = PROJECT_DIR / "temp" / "un_comtrade"
LOG_DIR = PROJECT_DIR / "logs"
METADATA_DIR = PROJECT_DIR / "metadata"

AVAILABILITY_FILE = RAW_DIR / "global_availability.csv"
DATA_FILE = RAW_DIR / "global_food_agriculture_10_countries.csv"
SNAPSHOT_FILE = METADATA_DIR / "un_comtrade_availability_snapshot.csv"
CHECKPOINT_FILE = TEMP_DIR / "un_comtrade_incremental_checkpoint.csv"
REPORT_FILE = METADATA_DIR / "un_comtrade_incremental_report.json"
LOG_FILE = LOG_DIR / "un_comtrade_incremental.log"

SELECTED_REPORTERS = {818, 842, 156, 643, 804, 76, 32, 699, 36, 124}
CHAPTERS = [f"{n:02d}" for n in range(1, 25)]
FLOWS = ["M", "X"]
MAX_RECORDS = 100000
MAX_CALLS_PER_RUN = 440
REQUEST_DELAY = 1.1
TIMEOUT = 120

RAW_DIR.mkdir(parents=True, exist_ok=True)
TEMP_DIR.mkdir(parents=True, exist_ok=True)
LOG_DIR.mkdir(parents=True, exist_ok=True)
METADATA_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.FileHandler(LOG_FILE, encoding="utf-8"), logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("un_comtrade_incremental")


class DailyLimitReached(RuntimeError):
    pass


def load_csv(path: Path, **kwargs) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    return pd.read_csv(path, low_memory=False, **kwargs)


def selected_availability() -> pd.DataFrame:
    if not AVAILABILITY_FILE.exists():
        raise FileNotFoundError(f"Availability file not found: {AVAILABILITY_FILE}")
    df = load_csv(AVAILABILITY_FILE)
    required = {"reporterCode", "period"}
    if not required.issubset(df.columns):
        raise ValueError(f"Availability file missing columns: {required - set(df.columns)}")
    df["reporterCode"] = pd.to_numeric(df["reporterCode"], errors="coerce")
    df = df[df["reporterCode"].isin(SELECTED_REPORTERS)].copy()
    df["reporterCode"] = df["reporterCode"].astype(int)
    df["period"] = df["period"].astype(str)
    return df


def initialize_baseline() -> None:
    if SNAPSHOT_FILE.exists():
        log.info("Baseline already exists; leaving it unchanged: %s", SNAPSHOT_FILE)
        return
    current = selected_availability()
    if current.empty:
        raise ValueError("No availability rows found for the selected 10 reporters.")
    current.to_csv(SNAPSHOT_FILE, index=False)
    log.info("Initialized baseline with %s availability rows. No extraction was performed.", len(current))


def group_fingerprint(df: pd.DataFrame) -> dict[tuple[int, str], str]:
    result = {}
    if df.empty:
        return result
    columns = [
        c for c in [
            "classificationCode", "classificationSearchCode", "datasetChecksum",
            "lastReleased", "totalRecords", "datasetCode", "firstReleased"
        ] if c in df.columns
    ]
    for (reporter, period), group in df.groupby(["reporterCode", "period"], dropna=False):
        stable = group[columns].fillna("").astype(str).sort_values(
            columns, kind="stable"
        ) if columns else group.astype(str).sort_values(list(group.columns), kind="stable")
        payload = stable.to_csv(index=False)
        result[(int(reporter), str(period))] = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return result


def get_existing_coverage() -> set[tuple[int, str]]:
    if not DATA_FILE.exists():
        return set()
    coverage = set()
    for chunk in pd.read_csv(DATA_FILE, usecols=["reporterCode", "period"], chunksize=200000, low_memory=False):
        chunk["reporterCode"] = pd.to_numeric(chunk["reporterCode"], errors="coerce")
        chunk["period"] = chunk["period"].astype(str)
        coverage.update(
            (int(r), str(p)) for r, p in zip(chunk["reporterCode"], chunk["period"])
            if pd.notna(r)
        )
    return coverage


def request_data(params: dict, call_counter: list[int]) -> list[dict]:
    if not API_KEY:
        raise RuntimeError("UN_COMTRADE_API_KEY is missing from .env")
    if call_counter[0] >= MAX_CALLS_PER_RUN:
        raise DailyLimitReached(f"Stopped at MAX_CALLS_PER_RUN={MAX_CALLS_PER_RUN}")
    headers = {"Ocp-Apim-Subscription-Key": API_KEY}
    for attempt in range(1, 4):
        call_counter[0] += 1
        try:
            response = requests.get(URL, params=params, headers=headers, timeout=TIMEOUT)
            if response.status_code == 403:
                raise DailyLimitReached("Comtrade API returned HTTP 403 (daily limit or access denied).")
            if response.status_code == 429:
                wait = min(30, 5 * attempt)
                log.warning("HTTP 429; waiting %s seconds", wait)
                time.sleep(wait)
                continue
            response.raise_for_status()
            payload = response.json()
            if payload.get("error"):
                raise RuntimeError(str(payload["error"]))
            time.sleep(REQUEST_DELAY)
            return payload.get("data", [])
        except DailyLimitReached:
            raise
        except Exception as exc:
            if attempt == 3:
                raise RuntimeError(f"API request failed after 3 attempts: {exc}") from exc
            time.sleep(2 * attempt)
    raise RuntimeError("API request failed.")


def base_params(reporter: int, year: str) -> dict:
    return {
        "reporterCode": reporter,
        "period": year,
        "cmdCode": ",".join(CHAPTERS),
        "flowCode": "M,X",
        "includeDesc": "true",
        "maxRecords": MAX_RECORDS,
    }


def extract_reporter_year(reporter: int, year: str, call_counter: list[int]) -> pd.DataFrame:
    log.info("Extracting reporter=%s year=%s", reporter, year)
    params = base_params(reporter, year)
    rows = request_data(params, call_counter)

    if len(rows) < MAX_RECORDS:
        return pd.DataFrame(rows)

    # If the all-chapter request hits the cap, split into HS chapters.
    log.info("Reporter/year hit record cap; splitting by HS chapter.")
    collected = []
    for chapter in CHAPTERS:
        p = base_params(reporter, year)
        p["cmdCode"] = chapter
        chapter_rows = request_data(p, call_counter)
        if len(chapter_rows) >= MAX_RECORDS:
            # Rare case: split the chapter by import/export.
            log.info("Chapter %s hit cap; splitting by flow.", chapter)
            for flow in FLOWS:
                fp = base_params(reporter, year)
                fp["cmdCode"] = chapter
                fp["flowCode"] = flow
                flow_rows = request_data(fp, call_counter)
                if len(flow_rows) >= MAX_RECORDS:
                    raise RuntimeError(
                        f"Still reached API cap for reporter={reporter}, year={year}, "
                        f"chapter={chapter}, flow={flow}; task cannot be safely completed."
                    )
                collected.extend(flow_rows)
        else:
            collected.extend(chapter_rows)
    return pd.DataFrame(collected)


def load_checkpoint() -> pd.DataFrame:
    cols = ["reporterCode", "period", "status", "records", "updatedAt", "message"]
    df = load_csv(CHECKPOINT_FILE)
    if df.empty:
        return pd.DataFrame(columns=cols)
    for c in cols:
        if c not in df.columns:
            df[c] = ""
    return df[cols]


def save_checkpoint(df: pd.DataFrame) -> None:
    df.to_csv(CHECKPOINT_FILE, index=False)


def update_snapshot_for_keys(current: pd.DataFrame, keys: set[tuple[int, str]]) -> None:
    old = load_csv(SNAPSHOT_FILE)
    if not old.empty:
        old["reporterCode"] = pd.to_numeric(old["reporterCode"], errors="coerce")
        old["period"] = old["period"].astype(str)
        old = old[
            ~old.apply(lambda r: (int(r["reporterCode"]), str(r["period"])) in keys, axis=1)
        ]
    cur = current.copy()
    if not cur.empty:
        cur = cur[cur.apply(
            lambda r: (int(r["reporterCode"]), str(r["period"])) in keys, axis=1
        )]
    combined = pd.concat([old, cur], ignore_index=True)
    combined.to_csv(SNAPSHOT_FILE, index=False)


def safe_replace_partitions(staged: list[tuple[tuple[int, str], pd.DataFrame]]) -> None:
    if not staged:
        return
    if not DATA_FILE.exists():
        raise FileNotFoundError(f"Target dataset does not exist: {DATA_FILE}")
    header = list(pd.read_csv(DATA_FILE, nrows=0).columns)
    keys = {key for key, _ in staged}
    temp_output = DATA_FILE.with_suffix(".incremental.tmp")
    first = True

    # Stream the existing large CSV and retain all partitions not being replaced.
    for chunk in pd.read_csv(DATA_FILE, chunksize=100000, low_memory=False):
        reporters = pd.to_numeric(chunk["reporterCode"], errors="coerce")
        periods = chunk["period"].astype(str)
        keep = [
            (int(r), str(p)) not in keys if pd.notna(r) else True
            for r, p in zip(reporters, periods)
        ]
        kept = chunk.loc[keep]
        kept.to_csv(temp_output, mode="w" if first else "a", index=False, header=first)
        first = False

    # Append the newly extracted complete partitions.
    for _, frame in staged:
        if frame.empty:
            continue
        for col in header:
            if col not in frame.columns:
                frame[col] = pd.NA
        frame = frame[header]
        frame.to_csv(temp_output, mode="w" if first else "a", index=False, header=first)
        first = False

    if first:
        # Empty result: retain the original header.
        pd.DataFrame(columns=header).to_csv(temp_output, index=False)
    os.replace(temp_output, DATA_FILE)
    log.info("Safely replaced %s reporter/year partition(s).", len(keys))


def update() -> None:
    if not SNAPSHOT_FILE.exists():
        raise RuntimeError(
            "Availability baseline is missing. Run `python un_comtrade_incremental.py initialize` first."
        )
    current = selected_availability()
    previous = load_csv(SNAPSHOT_FILE)
    if previous.empty:
        raise RuntimeError("Availability baseline is empty.")
    previous["reporterCode"] = pd.to_numeric(previous["reporterCode"], errors="coerce")
    previous["period"] = previous["period"].astype(str)

    current_fp = group_fingerprint(current)
    previous_fp = group_fingerprint(previous)
    coverage = get_existing_coverage()

    candidates = []
    for key, fingerprint in current_fp.items():
        if key not in coverage or previous_fp.get(key) != fingerprint:
            candidates.append(key)

    log.info("Detected %s reporter/year partition(s) to extract.", len(candidates))
    checkpoint = load_checkpoint()
    staged: list[tuple[tuple[int, str], pd.DataFrame]] = []
    completed_keys: set[tuple[int, str]] = set()
    call_counter = [0]
    failures = []

    for reporter, year in sorted(candidates, key=lambda x: (x[0], x[1])):
        try:
            frame = extract_reporter_year(reporter, year, call_counter)
            if not frame.empty:
                frame["reporterCode"] = pd.to_numeric(frame["reporterCode"], errors="coerce")
                frame["period"] = frame["period"].astype(str)
                frame = frame[
                    (frame["reporterCode"] == reporter) & (frame["period"] == year)
                ].copy()
            staged.append(((reporter, year), frame))
            completed_keys.add((reporter, year))
            checkpoint = checkpoint[
                ~((pd.to_numeric(checkpoint["reporterCode"], errors="coerce") == reporter) &
                  (checkpoint["period"].astype(str) == year))
            ]
            checkpoint.loc[len(checkpoint)] = [
                reporter, year, "COMPLETE", len(frame),
                pd.Timestamp.utcnow().isoformat(), ""
            ]
            log.info("Completed reporter=%s year=%s rows=%s", reporter, year, len(frame))
        except DailyLimitReached as exc:
            failures.append({"reporterCode": reporter, "period": year, "error": str(exc)})
            log.error("Daily/API limit reached; stopping. Existing dataset remains safe.")
            break
        except Exception as exc:
            failures.append({"reporterCode": reporter, "period": year, "error": str(exc)})
            log.exception("Failed reporter=%s year=%s", reporter, year)
            # Continue other partitions, but do not update the failed partition's snapshot.

    save_checkpoint(checkpoint)

    # Only completed partitions are replaced; failed partitions remain untouched.
    safe_replace_partitions(staged)
    if completed_keys:
        update_snapshot_for_keys(current, completed_keys)

    report = {
        "runAtUtc": pd.Timestamp.utcnow().isoformat(),
        "target": str(DATA_FILE),
        "detectedPartitions": len(candidates),
        "completedPartitions": len(completed_keys),
        "failedPartitions": failures,
        "apiCalls": call_counter[0],
        "rowsInNewPartitions": sum(len(frame) for _, frame in staged),
        "datasetRowsAfterRun": int(sum(
            len(chunk) for chunk in pd.read_csv(DATA_FILE, chunksize=200000, low_memory=False)
        )),
    }
    REPORT_FILE.write_text(json.dumps(report, indent=2), encoding="utf-8")
    log.info("Report written: %s", REPORT_FILE)
    if failures:
        raise RuntimeError(f"{len(failures)} reporter/year partition(s) failed. See {REPORT_FILE}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["initialize", "update"])
    args = parser.parse_args()
    if args.command == "initialize":
        initialize_baseline()
    else:
        update()


if __name__ == "__main__":
    main()
