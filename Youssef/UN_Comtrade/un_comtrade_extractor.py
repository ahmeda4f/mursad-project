
import os
import time
import requests
import pandas as pd

from pathlib import Path
from dotenv import load_dotenv
from datetime import datetime

# ==================================================
# 1. CONFIGURATION
# ==================================================

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent

# Load API key from UN_Comtrade/.env
load_dotenv(dotenv_path=SCRIPT_DIR / ".env")

API_KEY = os.getenv("UN_COMTRADE_API_KEY")

URL = "https://comtradeapi.un.org/data/v1/get/C/A/HS"

# Shared project folders
RAW_DIR = PROJECT_DIR / "data" / "raw" / "un_comtrade"
TEMP_DIR = PROJECT_DIR / "temp" / "un_comtrade"
LOG_DIR = PROJECT_DIR / "logs"
METADATA_DIR = PROJECT_DIR / "metadata"

# Output files
AVAILABILITY_FILE = RAW_DIR / "global_availability.csv"
DATA_FILE = RAW_DIR / "global_food_agriculture.csv"

CHECKPOINT_FILE = TEMP_DIR / "global_extraction_checkpoint.csv"
ERROR_FILE = METADATA_DIR / "global_incomplete_tasks.csv"

# API settings
MAX_RECORDS = 100000
MAX_CALLS_PER_RUN = 440

# HS Chapters 01-24
CHAPTERS = [f"{i:02d}" for i in range(1, 25)]

# M = Imports, X = Exports
FLOWS = ["M", "X"]

# Selected strategic countries (Reporter Codes)
SELECTED_REPORTERS = {
    818,  # Egypt
    842,  # USA
    156,  # China
    643,  # Russia
    804,  # Ukraine
    76,   # Brazil
    32,   # Argentina
    699,  # India
    36,   # Australia
    124   # Canada
}

# Create shared folders
for folder in [RAW_DIR, TEMP_DIR, LOG_DIR, METADATA_DIR]:
    folder.mkdir(parents=True, exist_ok=True)

if not API_KEY:
    raise ValueError(
        "API key missing. Check your .env file."
    )

if not AVAILABILITY_FILE.exists():
    raise FileNotFoundError(
        "Run global_availability.py first."
    )

# API session
session = requests.Session()

session.headers.update({
    "Ocp-Apim-Subscription-Key": API_KEY
})

calls = 0

completed = set()
split_tasks = set()

# ==================================================
# 2. CHECKPOINT MANAGEMENT
# ==================================================

def load_checkpoint():

    global completed, split_tasks

    if not CHECKPOINT_FILE.exists():
        print("No previous checkpoint found.")
        return

    df = pd.read_csv(CHECKPOINT_FILE)

    if "task" not in df.columns:
        print("Warning: Invalid checkpoint structure.")
        return

    # Support old checkpoint format
    if "status" not in df.columns:

        completed.update(
            df["task"].dropna().astype(str)
        )

        return

    for _, row in df.iterrows():

        task = str(row["task"])
        status = str(row["status"])

        if status == "COMPLETE":
            completed.add(task)
            split_tasks.discard(task)

        elif status == "SPLIT":
            split_tasks.add(task)
            completed.discard(task)

    print("Checkpoint loaded.")
    print("Completed tasks:", len(completed))
    print("Split tasks:", len(split_tasks))

def mark_checkpoint(task, status, records=0):

    row = pd.DataFrame([{
        "task": task,
        "status": status,
        "records": records
    }])

    row.to_csv(
        CHECKPOINT_FILE,
        mode="a",
        header=not CHECKPOINT_FILE.exists(),
        index=False
    )

    if status == "COMPLETE":

        completed.add(task)
        split_tasks.discard(task)

    elif status == "SPLIT":

        split_tasks.add(task)
        completed.discard(task)

# ==================================================
# 3. ERROR LOGGING
# ==================================================

def log_error(task, reason):

    row = pd.DataFrame([{
        "task": task,
        "reason": str(reason),
        "timestamp": datetime.now().isoformat()
    }])

    row.to_csv(
        ERROR_FILE,
        mode="a",
        header=not ERROR_FILE.exists(),
        index=False
    )

# ==================================================
# 4. API REQUEST
# ==================================================

class DailyLimitReached(Exception):
    pass

def get_data(params):

    global calls

    for attempt in range(3):

        if calls >= MAX_CALLS_PER_RUN:

            raise DailyLimitReached(
                "Maximum API calls per run reached."
            )

        calls += 1

        try:

            response = session.get(
                URL,
                params=params,
                timeout=180
            )

            # Stop immediately on 403.
            # It may indicate quota exhaustion or access denial.
            if response.status_code == 403:

                raise DailyLimitReached(
                    "API returned 403. "
                    "Quota may be exceeded or access denied."
                )

            if response.status_code == 429:

                raise requests.exceptions.HTTPError(
                    "API rate limit reached",
                    response=response
                )

            response.raise_for_status()

            result = response.json()

            data = result.get("data", [])

            time.sleep(1.1)

            return data, len(data) >= MAX_RECORDS

        except DailyLimitReached:
            raise

        except requests.exceptions.RequestException as error:

            status = (
                error.response.status_code
                if error.response is not None
                else None
            )

            # Retry only temporary errors
            if attempt == 2 or (
                status is not None
                and status not in [
                    429, 500, 502, 503, 504
                ]
            ):
                raise

            wait = (
                30 if status == 429
                else 5 * (attempt + 1)
            )

            print(
                f"Request failed. Retrying in {wait} seconds..."
            )

            time.sleep(wait)

    return [], False

# ==================================================
# 5. SAVE DATA
# ==================================================

def save_data(data):

    if not data:
        return

    df = pd.DataFrame(data)

    df.to_csv(
        DATA_FILE,
        mode="a",
        header=not DATA_FILE.exists(),
        index=False,
        encoding="utf-8-sig"
    )

# ==================================================
# 6. API PARAMETERS
# ==================================================

def make_params(reporter, year, chapter=None, flow=None):

    params = {
        "reporterCode": str(reporter),
        "period": str(year),
        "flowCode": flow if flow else "M,X",
        "breakdownMode": "classic",
        "includeDesc": "true",
        "maxRecords": MAX_RECORDS
    }

    if chapter:

        params["cmdCode"] = chapter

    else:

        params["cmdCode"] = ",".join(CHAPTERS)

    return params

# ==================================================
# 7. PROCESS ONE EXTRACTION TASK
# ==================================================

def process_task(task_id, params):

    if task_id in completed:

        print("Already completed:", task_id)
        return "COMPLETE"

    try:

        data, capped = get_data(params)

        # If the result reaches the API record limit,
        # split the task into smaller requests.
        if capped:

            mark_checkpoint(task_id, "SPLIT")

            print(
                "Reached record limit. Splitting:",
                task_id
            )

            return "SPLIT"

        save_data(data)

        mark_checkpoint(
            task_id,
            "COMPLETE",
            len(data)
        )

        print(
            "Completed:",
            task_id,
            "| Records:",
            len(data)
        )

        return "COMPLETE"

    except DailyLimitReached:
        raise

    except Exception as error:

        log_error(task_id, error)

        print(
            "ERROR:",
            task_id,
            error
        )

        return "ERROR"

# ==================================================
# 8. PROCESS REPORTER + YEAR
# ==================================================

def process_reporter_year(reporter, year):

    parent = f"R{reporter}_Y{year}_ALL"

    if parent in completed:
        print("Already completed:", parent)
        return

    # ----------------------------------------------
    # First request: all chapters and both flows
    # ----------------------------------------------

    if parent not in split_tasks:

        status = process_task(
            parent,
            make_params(reporter, year)
        )

        if status == "COMPLETE":
            return

        if status == "ERROR":
            return

    # ----------------------------------------------
    # If capped, split by HS chapter
    # ----------------------------------------------

    all_chapters_completed = True

    for chapter in CHAPTERS:

        chapter_task = f"{parent}_C{chapter}"

        if chapter_task in completed:
            continue

        if chapter_task not in split_tasks:

            status = process_task(
                chapter_task,
                make_params(
                    reporter,
                    year,
                    chapter
                )
            )

            if status == "COMPLETE":
                continue

            if status == "ERROR":

                all_chapters_completed = False
                continue

        # ------------------------------------------
        # If chapter is still capped, split by flow
        # ------------------------------------------

        all_flows_completed = True

        for flow in FLOWS:

            flow_task = f"{chapter_task}_F{flow}"

            if flow_task in completed:
                continue

            status = process_task(
                flow_task,
                make_params(
                    reporter,
                    year,
                    chapter,
                    flow
                )
            )

            if status != "COMPLETE":
                all_flows_completed = False

        if all_flows_completed:

            mark_checkpoint(
                chapter_task,
                "COMPLETE"
            )

        else:

            all_chapters_completed = False

    if all_chapters_completed:

        mark_checkpoint(
            parent,
            "COMPLETE"
        )

# ==================================================
# 9. MAIN
# ==================================================

def main():

    load_checkpoint()

    availability = pd.read_csv(
        AVAILABILITY_FILE
    )

    # Clean reporter and year columns
    availability["reporterCode"] = pd.to_numeric(
        availability["reporterCode"],
        errors="coerce"
    )

    availability["period"] = pd.to_numeric(
        availability["period"],
        errors="coerce"
    )

    availability = availability.dropna(
        subset=["reporterCode", "period"]
    )

    # ----------------------------------------------
    # Select only the 10 strategic countries
    # ----------------------------------------------

    tasks = (
        availability[
            ["reporterCode", "period"]
        ]
        .drop_duplicates()
    )

    tasks = tasks[
        tasks["reporterCode"].isin(
            SELECTED_REPORTERS
        )
    ]

    tasks = tasks.sort_values(
        ["reporterCode", "period"]
    )

    # ----------------------------------------------
    # Start extraction
    # ----------------------------------------------

    print("\n" + "=" * 65)
    print("SELECTED COUNTRIES - FOOD & AGRICULTURE")
    print("=" * 65)

    print(
        "Selected reporters:",
        sorted(SELECTED_REPORTERS)
    )

    print(
        "Reporter/year tasks:",
        len(tasks)
    )

    print(
        "Completed tasks:",
        len(completed)
    )

    print(
        "Split tasks:",
        len(split_tasks)
    )

    print("\nStarting extraction...")

    try:

        for _, row in tasks.iterrows():

            reporter = int(row["reporterCode"])
            year = int(row["period"])

            print("\n" + "-" * 60)

            print(
                f"Reporter: {reporter} | Year: {year}"
            )

            process_reporter_year(
                reporter,
                year
            )

    except DailyLimitReached as error:

        print("\nExtraction stopped:", error)

    # ----------------------------------------------
    # Session summary
    # ----------------------------------------------

    print("\n" + "=" * 65)
    print("SESSION FINISHED")
    print("=" * 65)

    print("API calls this run:", calls)

    print("Completed tasks:", len(completed))

    print("Remaining split tasks:", len(split_tasks))

    print("Data file:", DATA_FILE)

    print("Checkpoint:", CHECKPOINT_FILE)

    print("Errors:", ERROR_FILE)

    print(
        "\nRun the script again to resume unfinished tasks."
    )

# ==================================================
# 10. ENTRY POINT
# ==================================================

if __name__ == "__main__":
    main()