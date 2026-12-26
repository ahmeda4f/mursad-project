# -*- coding: utf-8 -*-
import datetime
import os

import pandas as pd
import yfinance as yf

START_DATE = "2015-01-01"
TODAY_UTC = datetime.datetime.now(
    datetime.timezone.utc
).strftime("%Y-%m-%d")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_DIR = os.path.join(BASE_DIR, "data")
OUTPUT_CSV = os.path.join(OUTPUT_DIR, "global_oil_brent_wti_eod.csv")

OIL_TICKERS = {
    "Brent_Close_USD": "BZ=F",
    "WTI_Close_USD": "CL=F",
}


def main():
    series_list = []
    for col_name, symbol in OIL_TICKERS.items():
        print(f"Fetching EOD Close for {col_name} ({symbol})...")
        hist = yf.Ticker(symbol).history(
            start=START_DATE,
            end=TODAY_UTC,
            interval="1d",
            auto_adjust=False,
        )
        if hist.empty:
            print(f"  [WARN] No data for {symbol}")
            continue
        s = hist["Close"].copy()
        s.index = pd.to_datetime(s.index).tz_localize(None).normalize()
        s = s[s.index < pd.Timestamp(TODAY_UTC)]
        s = s[~s.index.duplicated(keep="last")]
        s.name = col_name
        series_list.append(s)

    if not series_list:
        raise RuntimeError("No oil data fetched from Yahoo Finance.")

    df_oil = pd.concat(series_list, axis=1).sort_index()
    df_oil = df_oil.round(4).reset_index().rename(
        columns={"index": "Date"}
    )
    df_oil["Date"] = df_oil["Date"].dt.strftime("%Y-%m-%d")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    df_oil.to_csv(OUTPUT_CSV, index=False, encoding="utf-8")

    print(f"\nDone (EOD Close only, before {TODAY_UTC} UTC)!")
    print(f"Shape: {df_oil.shape[0]} rows x {df_oil.shape[1]} cols")
    print(df_oil.tail(10))
    print(f"\nSaved locally at: {OUTPUT_CSV}")


if __name__ == "__main__":
    main()