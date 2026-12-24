# -*- coding: utf-8 -*-
import datetime
import os
from typing import Optional

import pandas as pd
import yfinance as yf

START_DATE = "2015-01-01"
TODAY_UTC = datetime.datetime.now(
    datetime.timezone.utc
).strftime("%Y-%m-%d")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_DIR = os.path.join(BASE_DIR, "data")
OUTPUT_CSV = os.path.join(
    OUTPUT_DIR, "strategic_currencies_vs_egp_eod.csv"
)

# كل الأزواج بصيغة XXX لكل 1 دولار (مضمونة على Yahoo Finance)
STRATEGIC_USD_PAIRS = {
    "EUR_to_EGP": "EUR=X",
    "GBP_to_EGP": "GBP=X",
    "CHF_to_EGP": "CHF=X",
    "JPY_to_EGP": "JPY=X",
    "SAR_to_EGP": "SAR=X",
    "AED_to_EGP": "AED=X",
    "KWD_to_EGP": "KWD=X",
    "QAR_to_EGP": "QAR=X",
    "CNY_to_EGP": "CNY=X",
    "RUB_to_EGP": "RUB=X",
    "UAH_to_EGP": "UAH=X",
    "INR_to_EGP": "INR=X",
    "BRL_to_EGP": "BRL=X",
    "TRY_to_EGP": "TRY=X",
    "ILS_to_EGP": "ILS=X",
}


def fetch_eod_close(symbol: str) -> Optional[pd.Series]:
    try:
        hist = yf.Ticker(symbol).history(
            start=START_DATE,
            end=TODAY_UTC,
            interval="1d",
            auto_adjust=False,
        )
        if hist.empty:
            print(f"  [WARN] No data for {symbol}")
            return None
        s = hist["Close"].copy()
        s.index = pd.to_datetime(s.index).tz_localize(None).normalize()
        s = s[s.index < pd.Timestamp(TODAY_UTC)]
        return s[~s.index.duplicated(keep="last")]
    except Exception as exc:
        print(f"  [WARN] Failed {symbol}: {exc}")
        return None


def main():
    print("Fetching base USD/EGP (EGP=X)...")
    usd_egp = fetch_eod_close("EGP=X")
    if usd_egp is None:
        raise RuntimeError("Failed to fetch base USD/EGP (EGP=X)")

    cols = {"USD_to_EGP": usd_egp}

    print("Fetching US Dollar Index (DX-Y.NYB)...")
    dxy = fetch_eod_close("DX-Y.NYB")
    if dxy is not None:
        cols["USD_Index_DXY"] = dxy

    for col_name, symbol in STRATEGIC_USD_PAIRS.items():
        print(f"Fetching {col_name} via {symbol}...")
        usd_xxx = fetch_eod_close(symbol)
        if usd_xxx is not None:
            aligned = pd.concat(
                [usd_egp.rename("egp"), usd_xxx.rename("xxx")],
                axis=1,
            )
            cols[col_name] = aligned["egp"] / aligned["xxx"]

    df = pd.DataFrame(cols).sort_index()
    df = df.round(4).reset_index().rename(columns={"index": "Date"})
    df["Date"] = df["Date"].dt.strftime("%Y-%m-%d")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    df.to_csv(OUTPUT_CSV, index=False, encoding="utf-8")

    print(f"\nDone (EOD Close only, before {TODAY_UTC} UTC)!")
    print(f"Shape: {df.shape[0]} rows x {df.shape[1]} cols")
    print(df.tail(5))
    print(f"\nSaved locally at: {OUTPUT_CSV}")


if __name__ == "__main__":
    main()