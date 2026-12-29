"""
Functions to pull and calculate the value and equal weighted CRSP indices.

This module uses the CRSP CIZ format (Flat File Format 2.0), which replaced
the legacy SIZ format as of January 2025.

Key resources:
 - Data for indices: https://wrds-www.wharton.upenn.edu/data-dictionary/crsp_a_indexes/
 - Tidy Finance guide: https://www.tidy-finance.org/python/wrds-crsp-and-compustat.html
 - CRSP 2.0 Update: https://www.tidy-finance.org/blog/crsp-v2-update/
 - Transition FAQ: https://wrds-www.wharton.upenn.edu/pages/support/manuals-and-overviews/crsp/stocks-and-indices/crsp-stock-and-indexes-version-2/crsp-ciz-faq/
 - Cross-Reference Guide: https://www.crsp.org/wp-content/uploads/guides/CRSP_Cross_Reference_Guide_1.0_to_2.0.pdf

Key changes from SIZ to CIZ format:
 - Monthly stock table: crspm.msf -> crspm.msf_v2
 - Security info: crspm.msenames -> crspm.stksecurityinfohist
 - Delisting returns are now built into mthret (no separate table needed)
 - Column names: date->mthcaldt, ret->mthret, retx->mthretx, prc->mthprc
 - Share code filters (shrcd) replaced with securitytype, securitysubtype, sharetype

Thank you to Tobias Rodriguez del Pozo for his assistance in writing this code.

"""

from datetime import datetime
from pathlib import Path

import pandas as pd
from numpy_types import to_numpy_types
from wrds_once import connection
from dateutil.relativedelta import relativedelta
from pandas.tseries.offsets import MonthEnd

import chartbook

BASE_DIR = chartbook.env.get_project_root()
DATA_DIR = BASE_DIR / "_data"
WRDS_USERNAME = chartbook.env.get("WRDS_USERNAME")
START_DATE = pd.Timestamp("1925-01-01")
END_DATE = pd.Timestamp.today().normalize()


def pull_CRSP_monthly_file(
    start_date=START_DATE,
    end_date=END_DATE,
    wrds_username=WRDS_USERNAME,
):
    """
    Pulls monthly CRSP stock data from a specified start date to end date.

    Uses the new CRSP CIZ format (msf_v2 and stksecurityinfohist tables).

    - The industry codes come from stksecurityinfohist, which has the code of each
      date. `siccd` in msf_v2 is the newest code of the stock, in all its months.
    - The last record of a stock ends on the day it is delisted, before the month-end.
      So a record counts here until the next one starts. With the end date instead,
      the join would drop the last month of a stock, and with it the delisting return.

    Delisting returns are now built into mthret, so no separate handling needed.
    """
    # Convert start_date to datetime if it's a string
    if isinstance(start_date, str):
        start_date = datetime.strptime(start_date, "%Y-%m-%d")
    # Pull one extra month of data for lagged market cap calculations
    start_date = start_date - relativedelta(months=1)
    start_date = start_date.strftime("%Y-%m-%d")

    # CIZ format query using msf_v2 and stksecurityinfohist
    # Delisting returns are now built into mthret - no separate join needed
    query = f"""
    WITH info AS (
        SELECT permno, siccd, naics, secinfostartdt,
            LEAD(secinfostartdt) OVER (
                PARTITION BY permno ORDER BY secinfostartdt
            ) AS next_startdt
        FROM crspm.stksecurityinfohist
    )
    SELECT
        msf.permno,
        msf.permco,
        msf.mthcaldt,
        msf.mthret,
        msf.mthretx,
        msf.shrout,
        msf.mthprc,
        msf.mthvol,
        msf.mthcumfacshr,
        msf.mthcumfacpr,
        msf.primaryexch,
        info.siccd,
        info.naics,
        msf.issuertype,
        msf.securitytype,
        msf.securitysubtype,
        msf.sharetype,
        msf.usincflg,
        msf.tradingstatusflg,
        msf.conditionaltype
    FROM crspm.msf_v2 AS msf
    LEFT JOIN info
        ON msf.permno = info.permno
        AND info.secinfostartdt <= msf.mthcaldt
        AND (msf.mthcaldt < info.next_startdt OR info.next_startdt IS NULL)
    WHERE
        msf.mthcaldt BETWEEN '{start_date}' AND '{end_date}'
        AND msf.securitytype = 'EQTY'
    """
    db = connection(wrds_username)
    df = db.raw_sql(query, date_cols=["mthcaldt"])

    df = to_numpy_types(df.loc[:, ~df.columns.duplicated()])

    # shrout is in thousands in CRSP, convert to actual shares
    df["shrout"] = df["shrout"] * 1000

    # Rename columns for backward compatibility with downstream code
    df = df.rename(
        columns={
            "mthcaldt": "date",
            "mthret": "ret",
            "mthretx": "retx",
            "mthprc": "prc",
            "mthvol": "vol",
            "mthcumfacshr": "cfacshr",
            "mthcumfacpr": "cfacpr",
        }
    )

    # Create altprc for compatibility (absolute value of price)
    df["altprc"] = df["prc"].abs()

    # Adjusted shares and prices, comparable over time. Market capitalization uses the
    # unadjusted ones: the two adjustment factors are not always equal.
    df["adj_shrout"] = df["shrout"] * df["cfacshr"]
    df["adj_prc"] = df["prc"].abs() / df["cfacpr"]
    df["market_cap"] = df["prc"].abs() * df["shrout"]

    # Add jdate (month-end aligned date) for portfolio formation
    df["jdate"] = df["date"] + MonthEnd(0)

    return df


def pull_CRSP_index_files(
    start_date=START_DATE,
    end_date=END_DATE,
    wrds_username=WRDS_USERNAME,
):
    """
    Pulls the CRSP index files from crsp_a_indexes.msix:
    (Monthly)NYSE/AMEX/NASDAQ Capitalization Deciles, Annual Rebalanced (msix)
    """
    # Pull index files
    query = f"""
        SELECT *
        FROM crsp_a_indexes.msix
        WHERE caldt BETWEEN '{start_date}' AND '{end_date}'
    """
    db = connection(wrds_username)
    df = to_numpy_types(db.raw_sql(query, date_cols=["caldt"]))
    return df


def load_CRSP_monthly_file(data_dir=DATA_DIR):
    path = Path(data_dir) / "CRSP_MSF_INDEX_INPUTS.parquet"
    df = pd.read_parquet(path)
    return df


def load_CRSP_index_files(data_dir=DATA_DIR):
    path = Path(data_dir) / "CRSP_MSIX.parquet"
    df = pd.read_parquet(path)
    return df


def _demo():
    df_msf = load_CRSP_monthly_file(data_dir=DATA_DIR)
    df_msf.info()
    df_msix = load_CRSP_index_files(data_dir=DATA_DIR)
    df_msix.info()


def main():
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    df_msf = pull_CRSP_monthly_file(start_date=START_DATE, end_date=END_DATE)
    df_msf.to_parquet(DATA_DIR / "CRSP_MSF_INDEX_INPUTS.parquet")

    df_msix = pull_CRSP_index_files(start_date=START_DATE, end_date=END_DATE)
    df_msix.to_parquet(DATA_DIR / "CRSP_MSIX.parquet")


if __name__ == "__main__":
    main()
