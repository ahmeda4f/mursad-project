
import os
import requests
import pandas as pd

from pathlib import Path
from dotenv import load_dotenv


# ==========================================
# 1. PROJECT PATHS
# ==========================================

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent

ENV_FILE = SCRIPT_DIR / ".env"

RAW_DIR = PROJECT_DIR / "data" / "raw" / "un_comtrade"

AVAILABILITY_FILE = (
    RAW_DIR / "global_availability.csv"
)

SUMMARY_FILE = (
    RAW_DIR / "global_availability_summary.csv"
)


# ==========================================
# 2. API CONFIGURATION
# ==========================================

load_dotenv(dotenv_path=ENV_FILE)

API_KEY = os.getenv("UN_COMTRADE_API_KEY")

URL = "https://comtradeapi.un.org/data/v1/getDA/C/A/HS"

if not API_KEY:
    raise ValueError(
        "API key not found. Check the .env file."
    )

HEADERS = {
    "Ocp-Apim-Subscription-Key": API_KEY
}


# ==========================================
# 3. EXTRACT AVAILABILITY
# ==========================================

def extract_availability():

    RAW_DIR.mkdir(parents=True, exist_ok=True)

    print("Fetching global data availability...")
    print("API:", URL)

    try:

        response = requests.get(
            URL,
            headers=HEADERS,
            timeout=180
        )

        print("HTTP Status:", response.status_code)

        response.raise_for_status()

        result = response.json()

        data = result.get("data", [])

        if not data:
            raise RuntimeError(
                "No availability records returned."
            )

        df = pd.json_normalize(data)

        # --------------------------------------
        # Save complete availability data
        # --------------------------------------

        df.to_csv(
            AVAILABILITY_FILE,
            index=False,
            encoding="utf-8-sig"
        )

        print(
            "\nTotal availability records:",
            len(df)
        )

        print(
            "\nAvailable columns:",
            df.columns.tolist()
        )

        # --------------------------------------
        # Build reporter/year summary
        # --------------------------------------

        group_columns = [
            col for col in [
                "reporterCode",
                "reporterDesc",
                "period",
                "classificationCode"
            ]
            if col in df.columns
        ]

        summary = df[group_columns].copy()

        if "totalRecords" in df.columns:
            summary["totalRecords"] = df["totalRecords"]

        summary.to_csv(
            SUMMARY_FILE,
            index=False,
            encoding="utf-8-sig"
        )

        # --------------------------------------
        # Reporter statistics
        # --------------------------------------

        if "reporterCode" in df.columns:

            print(
                "\nUnique reporters:",
                df["reporterCode"].nunique()
            )

        if "period" in df.columns:

            print(
                "Available years:",
                df["period"].nunique()
            )

            print(
                "Year range:",
                df["period"].min(),
                "-",
                df["period"].max()
            )

        if "classificationCode" in df.columns:

            print("\nClassifications:")

            print(
                df["classificationCode"].value_counts()
            )

        if "totalRecords" in df.columns:

            print(
                "\nTotal available records across datasets:",
                pd.to_numeric(
                    df["totalRecords"],
                    errors="coerce"
                ).sum()
            )

        # --------------------------------------
        # Final output
        # --------------------------------------

        print("\nFiles saved successfully:")

        print(AVAILABILITY_FILE)
        print(SUMMARY_FILE)

        print("\nAvailability extraction completed!")

    except requests.exceptions.RequestException as error:

        print("API request failed:", error)
        raise

    except Exception as error:

        print("Availability extraction failed:", error)
        raise


# ==========================================
# 4. ENTRY POINT
# ==========================================

if __name__ == "__main__":
    extract_availability()
