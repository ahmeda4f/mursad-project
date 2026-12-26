# -*- coding: utf-8 -*-
import csv
import datetime
import os
import requests
import pandas as pd

API_URL = (
    "https://api.imf.org/external/sdmx/3.0/data/dataflow/"
    "IMF.RES/PCPS/+/*?c%5BTIME_PERIOD%5D=ge:1980-01"
)
FALLBACK_CSV_URL = (
    "https://datahub.io/core/commodity-prices/_r/-/data/"
    "commodity-prices_v2.csv"
)
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    "Accept": "application/vnd.sdmx.data+csv;version=1.0.0",
}

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_DIR = os.path.join(BASE_DIR, "data")
OUTPUT_CSV = os.path.join(OUTPUT_DIR, "commodity-prices_v2.csv")

V2_COLUMNS = [
    ("All Commodity Price Index", "PALLFNF", "Index"),
    ("Non-Fuel Price Index", "PNFUEL", "Index"),
    ("Food and Beverage Price Index", "PFANDB", "Index"),
    ("Food Price Index", "PFOOD", "Index"),
    ("Beverage Price Index", "PBEVE", "Index"),
    ("Industrial Inputs Price Index", "PINDU", "Index"),
    ("Agricultural Raw Materials Index", "PRAWM", "Index"),
    ("Metals Price Index", "PMETA", "Index"),
    ("Fuel Energy Index", "PNRG", "Index"),
    ("Crude Oil petroleum", "POILAPSP", "Index"),
    ("Aluminum", "PALUM", "USD"),
    ("Bananas", "PBANSOP", "USD"),
    ("Barley", "PBARL", "USD"),
    ("Beef", "PBEEF", "USD"),
    ("Coal", "PCOALAU", "USD"),
    ("Cocoa beans", "PCOCO", "USD"),
    ("Coffee Other Mild Arabicas", "PCOFFOTM", "USD"),
    ("Coffee Robusta", "PCOFFROB", "USD"),
    ("Rapeseed oil", "PROIL", "USD"),
    ("Copper", "PCOPP", "USD"),
    ("Cotton", "PCOTTIND", "USD"),
    ("Fishmeal", "PFSHMEAL", "USD"),
    ("Groundnuts peanuts", "PGNUTS", "USD"),
    ("Hides", "PHIDE", "USD"),
    ("China import Iron Ore Fines 62% FE spot", "PIORECR", "USD"),
    ("Lamb", "PLAMB", "USD"),
    ("Lead", "PLEAD", "USD"),
    ("Soft Logs", "PLOGORE", "USD"),
    ("Hard Logs", "PLOGSK", "USD"),
    ("Maize corn", "PMAIZMT", "USD"),
    ("Natural Gas - Netherlands TTF", "PNGASEU", "USD"),
    ("Natural Gas - Indonesian Liquefied Natural Gas in Japan", "PNGASJP", "USD"),
    ("Natural Gas - Spot price at the Henry Hub terminal in Louisiana", "PNGASUS", "USD"),
    ("Nickel", "PNICK", "USD"),
    ("Crude Oil - petroleum-simple average of three spot prices", "POILAPSP", "USD"),
    ("Crude Oil - petroleum - Dated Brent light blend", "POILBRE", "USD"),
    ("Oil Dubai", "POILDUB", "USD"),
    ("Crude Oil petroleum - West Texas Intermediate 40 API", "POILWTI", "USD"),
    ("Olive Oil", "POLVOIL", "USD"),
    ("Oranges", "PORANG", "USD"),
    ("Palm oil", "PPOIL", "USD"),
    ("Swine - pork", "PPORK", "USD"),
    ("Poultry chicken", "PPOULT", "USD"),
    ("Rice", "PRICENPQ", "USD"),
    ("Rubber", "PRUBB", "USD"),
    ("Fish salmon", "PSALM", "USD"),
    ("Hard Sawnwood", "PSAWMAL", "USD"),
    ("Soft Sawnwood", "PSAWORE", "USD"),
    ("Shrimp", "PSHRI", "USD"),
    ("Soybean Meal", "PSMEA", "USD"),
    ("Soybean Oil", "PSOIL", "USD"),
    ("Soybeans", "PSOYB", "USD"),
    ("Sugar Free Market", "PSUGAISA", "USD"),
    ("Sugar US import price", "PSUGAUSA", "USD"),
    ("Sunflower oil", "PSUNO", "USD"),
    ("Tea", "PTEA", "USD"),
    ("Tin", "PTIN", "USD"),
    ("Uranium", "PURAN", "USD"),
    ("Wheat", "PWHEAMT", "USD"),
    ("Wool coarse", "PWOOLC", "USD"),
    ("Wool fine", "PWOOLF", "USD"),
    ("Zinc", "PZINC", "USD"),
]


def fetch_from_imf_api(output_csv: str):
    print("1/3 Fetching full dataset from IMF SDMX 3.0 API...")
    resp = requests.get(API_URL, headers=HEADERS, timeout=180)
    resp.raise_for_status()

    print("2/3 Parsing IMF API response...")
    api_values = {}
    all_months = set()
    wanted_set = {(code, kind) for _, code, kind in V2_COLUMNS}

    for r in csv.DictReader(resp.text.splitlines()):
        if (
            r.get("COUNTRY") != "G001"
            or r.get("FREQUENCY") != "M"
            or not r.get("OBS_VALUE")
        ):
            continue
        kind = {"INDEX": "Index", "USD": "USD"}.get(
            r.get("DATA_TRANSFORMATION")
        )
        code = r.get("INDICATOR")
        if not kind or (code, kind) not in wanted_set:
            continue
        tp = r["TIME_PERIOD"].replace("-M", "-")
        parts = tp.split("-")
        month_date = datetime.date(int(parts[0]), int(parts[1]), 1)
        api_values[(code, kind, month_date)] = float(r["OBS_VALUE"])
        all_months.add(month_date)

    if not all_months:
        raise ValueError("IMF API returned no monthly records.")

    header = ["Date"] + [name for name, _, _ in V2_COLUMNS]
    rows = []
    for m in sorted(all_months):
        row = [m.isoformat()] + [
            api_values.get((code, kind, m), "")
            for _, code, kind in V2_COLUMNS
        ]
        rows.append(row)

    with open(output_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)

    print(f"    Saved {len(rows)} rows (up to {rows[-1][0]}).")


def fetch_from_fallback(output_csv: str):
    print("    Switching to DataHub IMF mirror...")
    resp = requests.get(
        FALLBACK_CSV_URL,
        headers={"User-Agent": HEADERS["User-Agent"]},
        timeout=120,
    )
    resp.raise_for_status()
    with open(output_csv, "wb") as f:
        f.write(resp.content)
    print("    Downloaded CSV from DataHub mirror.")


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    try:
        fetch_from_imf_api(OUTPUT_CSV)
    except Exception as exc:
        print(f"IMF API failed ({exc}).")
        fetch_from_fallback(OUTPUT_CSV)

    df = pd.read_csv(OUTPUT_CSV)
    print(f"\n3/3 Done! Shape: {df.shape[0]} rows x {df.shape[1]} columns")
    preview_cols = [
        "Date",
        "All Commodity Price Index",
        "Food Price Index",
        "Metals Price Index",
        "Fuel Energy Index",
    ]
    print(df[preview_cols].tail())
    print(f"\nSaved locally at: {OUTPUT_CSV}")


if __name__ == "__main__":
    main()