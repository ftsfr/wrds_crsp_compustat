"""
This code replicates the SMB and HML factors of Fama and French (1993), and
Panels 1-4 of their Table 1. It does not build the market factor, the
one-month bill rate or the two bond factors of that paper.
Note that this code uses the CRSP CIZ format (flat file format 2.0). See
`pull_CRSP_Compustat.py` for more information.

Rules (Fama and French 1993, pp. 8-9 and the note to Table 1), and where we
follow Ken French's current data library instead:

- Size breakpoints: the median (or quintiles) of June market equity over ALL
  NYSE common stocks on CRSP, whether or not they have Compustat data.
- BE/ME breakpoints: NYSE stocks with positive book equity.
- Book equity is for the last fiscal year ending in calendar year t-1. It is
  divided by the firm's market equity at the end of December of t-1.
- Market equity is summed over a company's share classes (permco). The largest
  class in June (permno) represents the firm from July of t to June of t+1, and
  book equity comes from the Compustat firm (gvkey) linked to that class, or to
  another class of the firm if that class has no link of its own.
- Blank check companies (SPACs, SIC 6799) are not in the universe of the
  factors from 2003 on. The paper is older than SPACs. The counts of French's
  library show that he leaves them out.
- Deferred taxes are not added for fiscal years ending in 1993 or later. This
  is French's library since August 2016 (FASB 109). The paper's sample ends in
  1991, so the paper is silent on it.
- Firms enter after two years on Compustat (the paper, p. 9).

For more information about the methodology behind
the construction of these factors, including a series
of helpful videos published by WRDS, see here:

https://wrds-www.wharton.upenn.edu/pages/wrds-research/applications/risk-factors-and-industry-benchmarks/fama-french-factors/#smb-1970-1979

Code to calculate the Fama-French 1993 factors
from: https://www.fredasongdrechsler.com/data-crunching/fama-french
Citation: Drechsler, Qingyi (Freda) S., 2023, Python Programs for Empirical
Finance, https://www.fredasongdrechsler.com

This file was lightly modified from the original by Tobias Rodriguez
del Pozo for use in the course "Full Stack Quantitative Finance" by
Jeremy Bejarano.

"""

from pathlib import Path

import numpy as np
import pandas as pd
import pull_CRSP_Compustat
from matplotlib import pyplot as plt
from pandas.tseries.offsets import MonthEnd, YearEnd
from scipy import stats

import chartbook

BASE_DIR = chartbook.env.get_project_root()
DATA_DIR = BASE_DIR / "_data"
OUTPUT_DIR = BASE_DIR / "_output"

# Deferred taxes and investment tax credit are not part of book equity for
# fiscal years ending in this calendar year or later. Ken French's data library
# made this change in August 2016, because of FASB 109.
FASB109_FIRST_YEAR = 1993

# If two Compustat firms are linked to the same permno on the same date, the one
# with the lower rank is used. LC and LU are CRSP's regular links. LD marks a
# duplicate: another gvkey is the better link to that security.
LINKTYPE_RANK = {"LC": 0, "LU": 0, "LS": 1, "LX": 2, "LN": 3, "LD": 4}


# SIC code "Investors, not elsewhere classified". CRSP gives it to blank check
# companies (SPACs) until they have bought a business. SPACs exist since 2003. A
# few firms had the code before, and the paper has no rule against them.
BLANK_CHECK_SIC = 6799
BLANK_CHECK_FIRST_YEAR = 2003


def load_sic_codes(data_dir=DATA_DIR):
    """SIC code of each stock and month (`permno`, `jdate`, `siccd`).

    They come from the second CRSP file of this pipeline, because
    `CRSP_stock_ciz.parquet` does not have them. That file lacks the last month of
    most stocks, which does not matter for a sort in June.
    """
    path = Path(data_dir) / "CRSP_MSF_INDEX_INPUTS.parquet"
    sic = pd.read_parquet(path, columns=["permno", "jdate", "siccd"])
    return sic.assign(siccd=pd.to_numeric(sic["siccd"]))


def drop_blank_check_companies(crsp, sic):
    """Leave out companies that hold only cash and look for a business to buy.

    In June 2022 they are 141 of the 1,400 NYSE stocks. All of them are small, so
    they would lower the NYSE size median by a fifth.
    """
    blank = (sic["siccd"] == BLANK_CHECK_SIC) & (
        sic["jdate"].dt.year >= BLANK_CHECK_FIRST_YEAR
    )
    blank = sic.loc[blank, ["permno", "jdate"]]
    keys = pd.MultiIndex.from_frame(crsp[["permno", "jdate"]])
    return crsp[~keys.isin(pd.MultiIndex.from_frame(blank))]


def stockholders_equity(comp):
    """Stockholders' equity, with the fallbacks of Ken French's library:
    SEQ; if missing, common equity plus the par value of preferred stock
    (CEQ + PSTK); if missing, total assets minus total liabilities (AT - LT).

    Many firms have no SEQ in the 1960s.
    """
    common_plus_preferred = comp["ceq"] + comp["pstk"]
    return comp["seq"].fillna(common_plus_preferred).fillna(comp["at"] - comp["lt"])


def calc_book_equity_and_years_in_compustat(comp):
    """Calculate book equity and number of years in Compustat.

    Use pull_CRSP_Compustat.description_compustat for help
    """
    comp = comp.copy()
    ##
    ## Create a new column 'ps' for preferred stock value in 'comp'.

    # First check if 'pstkrv' (Preferred Stock - Redemption Value) is null.
    # If 'pstkrv' is null, use 'pstkl' (Preferred Stock - Liquidating Value) instead.
    comp["ps"] = np.where(comp["pstkrv"].isnull(), comp["pstkl"], comp["pstkrv"])

    # Update the 'ps' column. If 'ps' is still null after the previous operation
    # (meaning both 'pstkrv' and 'pstkl' were null), try to use
    # 'pstk' (Preferred/Preference Stock (Capital) - Total) as the preferred
    # stock value. This step ensures that any available preferred stock value is used.
    comp["ps"] = np.where(comp["ps"].isnull(), comp["pstk"], comp["ps"])

    # Another update to the 'ps' column. If 'ps' is still null
    # set the preferred stock value to 0.
    comp["ps"] = np.where(comp["ps"].isnull(), 0, comp["ps"])

    # Replace null values in the 'txditc' column (Deferred Taxes and Investment Tax Credit)
    # with 0.
    comp["txditc"] = comp["txditc"].fillna(0)
    # They are not added for fiscal years ending in 1993 or later (FASB 109).
    comp.loc[comp["datadate"].dt.year >= FASB109_FIRST_YEAR, "txditc"] = 0

    ##
    ## Calculate book equity ('be')
    # Book equity is calculated as the sum of stockholders' equity ('seq')
    # and 'txditc' (Deferred Taxes and Investment Tax Credit),
    # minus 'ps' (the calculated preferred stock value from previous steps).
    # This formula reflects the accounting equation where book equity is essentially
    # the net worth of the company from a bookkeeping perspective, adjusted for
    # preferred stock and tax considerations.
    comp["be"] = stockholders_equity(comp) + comp["txditc"] - comp["ps"]

    # Update the 'be' (book equity) column to ensure that only positive values
    # are retained. If 'be' is less than or equal to 0, it is replaced with NaN
    comp.loc[comp["be"] <= 0, "be"] = np.nan

    # number of years in Compustat
    comp = comp.sort_values(by=["gvkey", "datadate"])
    comp["count"] = comp.groupby(["gvkey"]).cumcount()

    comp = comp[["gvkey", "datadate", "year", "be", "count"]]

    return comp


def is_common_stock_on_exchanges(crsp):
    """True for rows in the common stock universe and
    traded on NYSE, AMEX and NASDAQ, as of the end of the month.

    NOTE:
        With the new CIZ format, it is not necessary to apply delisting
        returns, as they are already applied. CRSP does not fill in delisting
        returns that are missing (Shumway 1997 proposes -30%), and neither do we.
    """
    # In the old SIZ format, this would condition on shrcd = 10 or 11

    ## Select common stock universe
    ##
    # sharetype=='NS': Filters for securities where the 'Share Type' is
    # "Not specified". This is confusing. See here:
    # https://wrds-www.wharton.upenn.edu/pages/support/manuals-and-overviews/crsp/stocks-and-indices/crsp-stock-and-indexes-version-2/crsp-ciz-faq/#replicating-common-tasks

    # securitytype=='EQTY': Selects only securities classified as 'EQTY'

    # securitysubtype=='COM': Narrows down to securities with a 'Security Subtype'
    # of 'COM', suggesting these are common stocks.

    # usincflg=='Y': Includes only securities issued by companies incorporated in
    # the U.S., as indicated by the 'U.S. Incorporation Flag'.

    # issuertype.isin(['ACOR', 'CORP']): Further filters securities to those issued
    # by entities classified as either 'ACOR' (old share code 10)
    # or 'CORP' (old share code 11), based on the 'Issuer Type' classification.
    # REITs have their own issuer type and are left out, as in the paper (p. 9).

    common = (
        (crsp.sharetype == "NS")
        & (crsp.securitytype == "EQTY")
        & (crsp.securitysubtype == "COM")
        & (crsp.usincflg == "Y")
        & (crsp.issuertype.isin(["ACOR", "CORP"]))
    )

    ## Select stocks traded on NYSE, AMEX and NASDAQ
    ##
    ## Again, see https://wrds-www.wharton.upenn.edu/pages/support/manuals-and-overviews/crsp/stocks-and-indices/crsp-stock-and-indexes-version-2/crsp-ciz-faq/#replicating-common-tasks
    # Also, filters securities with a "Regular Way" trading status and active trading status
    listed = (
        (crsp.primaryexch.isin(["N", "A", "Q"]))
        & (crsp.conditionaltype == "RW")
        & (crsp.tradingstatusflg == "A")
    )

    return common & listed


def subset_CRSP_to_common_stock_and_exchanges(crsp):
    """Rows that are in the universe at the END of the month.

    Use this for market equity and for forming portfolios. For returns, use
    `subset_CRSP_eligible_for_returns`.
    """
    return crsp.loc[is_common_stock_on_exchanges(crsp)]


def subset_CRSP_eligible_for_returns(crsp):
    """Rows whose return belongs to the universe.

    Whether a stock is in the universe has to be known at the START of the
    month (Ken French's library tests the share code "at the beginning of month
    t"). The status flags in the monthly file are those at the end of the month,
    so a filter on them alone drops the return of the month in which a stock is
    suspended or leaves the exchange, and those returns are mostly bad. We
    keep a row if the stock is in the universe at the end of the month, or if it
    was in the universe at the end of the previous calendar month and has a
    return.

    `crsp` must be the unfiltered file, with one row per permno and month.
    """
    df = crsp.sort_values(["permno", "jdate"])
    in_universe = is_common_stock_on_exchanges(df)
    month = df["jdate"].dt.year * 12 + df["jdate"].dt.month
    follows_last_month = month - month.groupby(df["permno"]).shift(1) == 1
    in_universe_last_month = (
        in_universe.groupby(df["permno"]).shift(1, fill_value=False)
        & follows_last_month
    )
    return df.loc[in_universe | (in_universe_last_month & df["mthret"].notna())]


def calculate_market_equity(crsp):
    """
    Calculate market equity for each firm in the CRSP dataset.

    There were cases when the same firm (permco) had two or more securities
    (permno) on the same date. For the purpose of ME for the firm, we
    aggregated all ME for a given permco, date. This aggregated ME was assigned
    to the CRSP permno that has the largest ME. We remove all other permnos
    except the one with the largest ME. If two classes tie, the lower permno is
    kept, so there is one row per permco and month.

    `me` is missing if no share class of the firm has a price and shares.
    """
    df = crsp.copy()
    ## Calculate Market Equity for each permno. Call the column "permno_me"
    df["permno_me"] = df["mthprc"] * df["shrout"]

    # sum of me across different permno belonging to same permco a given jdate
    # Call the column "me" (market equity)
    df["me"] = df.groupby(["jdate", "permco"])["permno_me"].transform(
        "sum", min_count=1
    )

    # keep the permno with the largest permno-level market cap
    df = df.sort_values(
        by=["jdate", "permco", "permno_me", "permno"],
        ascending=[True, True, False, True],
        na_position="last",
    ).drop_duplicates(["jdate", "permco"])

    df = df.drop(["mthprc", "shrout", "permno_me"], axis=1)
    return df.sort_values(by=["permno", "jdate"])


def get_june_market_equity(crsp_me):
    """
    One row per firm and June, with market equity in June (`me`) and at the end
    of the previous December (`dec_me`).

    December ME is used for the book-to-market ratio (BEME), and June ME for
    size. A firm needs both (Fama and French 1993, p. 9). They are matched by
    firm (permco), not by permno: the largest share class can change
    between December and June.
    """
    month = crsp_me["jdate"].dt.month

    decme = crsp_me.loc[(month == 12) & (crsp_me["me"] > 0), ["permco", "jdate", "me"]]
    decme = decme.rename(columns={"me": "dec_me"})
    decme["year"] = decme["jdate"].dt.year + 1
    decme = decme[["permco", "year", "dec_me"]]

    crsp_jun = crsp_me[(month == 6) & (crsp_me["me"] > 0)].copy()
    crsp_jun["year"] = crsp_jun["jdate"].dt.year
    crsp_jun = pd.merge(crsp_jun, decme, how="inner", on=["permco", "year"])
    return crsp_jun.sort_values(by=["permno", "jdate"])


def calc_nyse_size_breakpoints(crsp_me, quantiles):
    """Quantiles of June market equity over all NYSE common stocks on CRSP,
    one observation per firm. The paper ranks "all NYSE stocks on CRSP" (p. 8),
    so Compustat data are not required here.

    Returns one row per June (`jdate`) and one column per quantile.
    """
    nyse = crsp_me[
        (crsp_me["jdate"].dt.month == 6)
        & (crsp_me["primaryexch"] == "N")
        & (crsp_me["me"] > 0)
    ]
    return nyse.groupby("jdate")["me"].quantile(quantiles).unstack()


def size_bucket(row):
    """Assign stock to portfolio by size"""
    if pd.isna(row["me"]) or pd.isna(row["sizemedn"]):
        value = ""
    elif row["me"] <= row["sizemedn"]:
        value = "S"
    else:
        value = "B"
    return value


def book_to_market_bucket(row):
    """Assign stock to portfolio by book-to-market ratio"""
    if pd.isna(row["beme"]) or pd.isna(row["bm30"]) or pd.isna(row["bm70"]):
        value = ""
    elif 0 <= row["beme"] <= row["bm30"]:
        value = "L"
    elif row["beme"] <= row["bm70"]:
        value = "ME"
    elif row["beme"] > row["bm70"]:
        value = "H"
    else:
        value = ""
    return value


def merge_CRSP_and_Compustat(crsp_jun, comp, ccm, crsp):
    """
    Merge CRSP and Compustat data to compute the book-to-market ratio (beme).

    Returns at most one row per permno and June. Book equity comes from the
    Compustat firm linked to that permno, for the last fiscal year ending in
    calendar year t-1. If several Compustat firms are linked to the permno, the
    one with the better link type is used (see LINKTYPE_RANK).

    Compustat links a firm to one share class, which is not always the largest
    one. The link of Alphabet is to class A, and class C was larger in 2014 to
    2022. If the largest class has no link, the link of another class of the firm
    (permco) is used. `crsp` tells which classes belong to a firm.
    """
    ccm = ccm.copy()
    # if linkenddt is missing then set to today date
    ccm["linkenddt"] = ccm["linkenddt"].fillna(pd.to_datetime("today"))

    ccm1 = pd.merge(
        comp[["gvkey", "datadate", "be", "count"]], ccm, how="left", on=["gvkey"]
    )
    ccm1["yearend"] = ccm1["datadate"] + YearEnd(0)
    ccm1["jdate"] = ccm1["yearend"] + MonthEnd(6)
    # set link date bounds
    ccm2 = ccm1[
        (ccm1["jdate"] >= ccm1["linkdt"]) & (ccm1["jdate"] <= ccm1["linkenddt"])
    ].copy()

    # One row per permno and June: best link first, then latest fiscal year end.
    # gvkey only makes the order the same in every run.
    ccm2["linkrank"] = ccm2["linktype"].map(LINKTYPE_RANK)
    ccm2 = ccm2.sort_values(
        by=["permno", "jdate", "linkrank", "datadate", "gvkey"],
        ascending=[True, True, True, False, True],
    ).drop_duplicates(["permno", "jdate"])
    ccm2 = ccm2[["gvkey", "permno", "datadate", "yearend", "jdate", "be", "count"]]

    # link comp and crsp, first by share class, then by firm
    own = pd.merge(crsp_jun, ccm2, how="inner", on=["permno", "jdate"])
    linked = pd.MultiIndex.from_frame(own[["permno", "jdate"]])
    keys = pd.MultiIndex.from_frame(crsp_jun[["permno", "jdate"]])
    classes = crsp[["permno", "permco"]].drop_duplicates()
    by_firm = (
        pd.merge(ccm2, classes, how="inner", on="permno")
        .sort_values(["permco", "jdate", "permno"])
        .drop_duplicates(["permco", "jdate"])
        .drop(columns="permno")
    )
    other = pd.merge(
        crsp_jun[~keys.isin(linked)], by_firm, how="inner", on=["permco", "jdate"]
    )
    ccm_jun = pd.concat([own, other]).sort_values(["permno", "jdate"])
    ccm_jun = ccm_jun.reset_index(drop=True)
    ccm_jun["beme"] = ccm_jun["be"] * 1000 / ccm_jun["dec_me"]
    return ccm_jun


def assign_size_and_bm_portfolios(ccm_jun, crsp_me):
    """Sort the June cross-section into the 2 x 3 size and BE/ME portfolios.

    Returns the firms with a portfolio, one row per firm and June.
    """
    # Positive book equity, and at least two years on Compustat
    june = ccm_jun[(ccm_jun["beme"] > 0) & (ccm_jun["count"] >= 1)]

    # size breakdown: all NYSE common stocks
    nyse_sz = calc_nyse_size_breakpoints(crsp_me, [0.5]).rename(
        columns={0.5: "sizemedn"}
    )

    # beme breakdown: NYSE stocks with book equity
    nyse_bm = (
        june[june["primaryexch"] == "N"]
        .groupby("jdate")["beme"]
        .quantile([0.3, 0.7])
        .unstack()
        .rename(columns={0.3: "bm30", 0.7: "bm70"})
    )

    # join back size and beme breakdown
    june = june.join(nyse_sz, on="jdate").join(nyse_bm, on="jdate")

    june["szport"] = june.apply(size_bucket, axis=1)
    june["bmport"] = june.apply(book_to_market_bucket, axis=1)
    return june[(june["szport"] != "") & (june["bmport"] != "")]


def hold_portfolios(june, crsp):
    """Monthly returns and weights of the June portfolios, July to June.

    `june` has one row per firm and June, with the share class that represents
    the firm (`permno`) and the firm's market equity (`me`). That share class is
    held for twelve months. Its weight at the start of a month is

        June ME x cumulative return without dividends up to the previous month.

    `crsp` is the unfiltered monthly file. A stock that leaves the universe is
    dropped after the month in which it leaves, so that this month's return
    counts (`subset_CRSP_eligible_for_returns`). Rows with a missing return are
    dropped, so their weight does not enter the denominator of the average.
    """
    held = june[["permno", "jdate", "me", "szport", "bmport"]].rename(
        columns={"jdate": "formation"}
    )
    held["ffyear"] = held["formation"].dt.year

    df = crsp[["permno", "jdate", "mthret", "mthretx"]].copy()
    # July of year t to June of year t+1 have ffyear t
    df["ffyear"] = (df["jdate"] + MonthEnd(-6)).dt.year
    df = pd.merge(df, held, how="inner", on=["permno", "ffyear"])
    df = df.sort_values(["permno", "jdate"])

    growth = 1 + df["mthretx"].fillna(0)
    cumretx = growth.groupby([df["permno"], df["ffyear"]]).cumprod()
    lagged = cumretx.groupby([df["permno"], df["ffyear"]]).shift(1).fillna(1)
    df["wt"] = df["me"] * lagged

    eligible = subset_CRSP_eligible_for_returns(crsp)[["permno", "jdate"]]
    df = pd.merge(df, eligible, how="inner", on=["permno", "jdate"])
    return df[(df["wt"] > 0) & df["mthret"].notna()]


def wavg(group, avg_name, weight_name):
    """function to calculate value weighted return"""
    d = group[avg_name]
    w = group[weight_name]
    try:
        return (d * w).sum() / w.sum()
    except ZeroDivisionError:
        return np.nan


def create_fama_french_portfolios(data_dir=DATA_DIR):
    """Create value-weighted Fama-French portfolios
    and provide count of firms in each portfolio.
    """
    ## Load Data
    comp = pull_CRSP_Compustat.load_compustat(data_dir=data_dir)
    crsp = pull_CRSP_Compustat.load_CRSP_stock_ciz(data_dir=data_dir)
    ccm = pull_CRSP_Compustat.load_CRSP_Comp_Link_Table(data_dir=data_dir)

    ## Prep Data
    comp = calc_book_equity_and_years_in_compustat(comp)
    universe = subset_CRSP_to_common_stock_and_exchanges(crsp)
    universe = drop_blank_check_companies(universe, load_sic_codes(data_dir))
    crsp_me = calculate_market_equity(universe)
    crsp_jun = get_june_market_equity(crsp_me)
    ccm_jun = merge_CRSP_and_Compustat(crsp_jun, comp, ccm, crsp)

    ## Form Fama French Factors
    june = assign_size_and_bm_portfolios(ccm_jun, crsp_me)
    ccm4 = hold_portfolios(june, crsp)

    # value-weigthed return
    vwret = (
        ccm4.groupby(["jdate", "szport", "bmport"])
        .apply(wavg, "mthret", "wt")
        .to_frame()
        .reset_index()
        .rename(columns={0: "vwret"})
    )
    vwret["sbport"] = vwret["szport"] + vwret["bmport"]

    # firm count
    vwret_n = (
        ccm4.groupby(["jdate", "szport", "bmport"])["mthret"]
        .count()
        .reset_index()
        .rename(columns={"mthret": "n_firms"})
    )
    vwret_n["sbport"] = vwret_n["szport"] + vwret_n["bmport"]

    return vwret, vwret_n


def create_factors_from_portfolios(vwret, vwret_n):
    """
    Create Fama-French factors (SMB and HML) from portfolio-level value-weighted returns.
    """
    # tranpose
    ff_factors = vwret.pivot(
        index="jdate", columns="sbport", values="vwret"
    ).reset_index()
    ff_nfirms = vwret_n.pivot(
        index="jdate", columns="sbport", values="n_firms"
    ).reset_index()

    # create SMB and HML factors
    ff_factors["H"] = (ff_factors["BH"] + ff_factors["SH"]) / 2
    ff_factors["L"] = (ff_factors["BL"] + ff_factors["SL"]) / 2
    ff_factors["HML"] = ff_factors["H"] - ff_factors["L"]

    ff_factors["B"] = (ff_factors["BL"] + ff_factors["BME"] + ff_factors["BH"]) / 3
    ff_factors["S"] = (ff_factors["SL"] + ff_factors["SME"] + ff_factors["SH"]) / 3
    ff_factors["SMB"] = ff_factors["S"] - ff_factors["B"]
    ff_factors = ff_factors.rename(columns={"jdate": "date"})
    ff_factors = ff_factors[["date", "SMB", "HML"]]

    # n firm count
    ff_nfirms["H"] = ff_nfirms["SH"] + ff_nfirms["BH"]
    ff_nfirms["L"] = ff_nfirms["SL"] + ff_nfirms["BL"]
    ff_nfirms["HML"] = ff_nfirms["H"] + ff_nfirms["L"]

    ff_nfirms["B"] = ff_nfirms["BL"] + ff_nfirms["BME"] + ff_nfirms["BH"]
    ff_nfirms["S"] = ff_nfirms["SL"] + ff_nfirms["SME"] + ff_nfirms["SH"]
    ff_nfirms["SMB"] = ff_nfirms["B"] + ff_nfirms["S"]
    ff_nfirms["TOTAL"] = ff_nfirms["SMB"]
    ff_nfirms = ff_nfirms.rename(columns={"jdate": "date"})
    ff_nfirms = ff_nfirms[["date", "SMB", "HML", "TOTAL"]]

    # The file starts in the first month in which a factor can be computed
    started = ff_factors[["SMB", "HML"]].notna().any(axis=1).cummax()
    ff_factors = ff_factors[started].reset_index(drop=True)
    ff_nfirms = ff_nfirms[ff_nfirms["date"].isin(ff_factors["date"])]
    ff_nfirms = ff_nfirms.reset_index(drop=True)

    return ff_factors, ff_nfirms


def create_Fama_French_factors(data_dir=DATA_DIR):
    vwret, vwret_n = create_fama_french_portfolios(data_dir=data_dir)
    ff_factors, ff_nfirms = create_factors_from_portfolios(vwret, vwret_n)
    return vwret, vwret_n, ff_factors, ff_nfirms


def compare_with_actual_ff_factors(ff_factors, data_dir=DATA_DIR):
    actual_ff = pull_CRSP_Compustat.load_Fama_French_factors(data_dir=data_dir)
    actual_ff = actual_ff[["date", "smb", "hml"]]

    ff_compare = pd.merge(
        actual_ff, ff_factors[["date", "SMB", "HML"]], how="inner", on="date"
    )

    ff_compare = ff_compare.rename(
        columns={
            "smb": "smb_actual",
            "hml": "hml_actual",
            "SMB": "smb_manual",
            "HML": "hml_manual",
        }
    )

    ff_compare_post_1970 = ff_compare[ff_compare["date"] >= "01/01/1970"]

    ff_compare.set_index("date", inplace=True)
    ff_compare_post_1970.set_index("date", inplace=True)

    return ff_compare, ff_compare_post_1970


def build_25_size_beme_portfolios(data_dir=DATA_DIR):
    """Build the firm-June panel sorted into the 25 size x BE/ME portfolios.

    Follows Fama-French (1993) Table 1: each June, stocks are sorted
    independently into NYSE size quintiles (`sz5`, 1=Small to 5=Big) and NYSE
    BE/ME quintiles (`bm5`, 1=Low to 5=High). Returns one row per permno per
    June, with quintile assignments and June market equity in $millions
    (`me_mm`).
    """
    comp = pull_CRSP_Compustat.load_compustat(data_dir=data_dir)
    crsp = pull_CRSP_Compustat.load_CRSP_stock_ciz(data_dir=data_dir)
    ccm = pull_CRSP_Compustat.load_CRSP_Comp_Link_Table(data_dir=data_dir)

    comp = calc_book_equity_and_years_in_compustat(comp)
    universe = subset_CRSP_to_common_stock_and_exchanges(crsp)
    universe = drop_blank_check_companies(universe, load_sic_codes(data_dir))
    crsp_me = calculate_market_equity(universe)
    crsp_jun = get_june_market_equity(crsp_me)
    ccm_jun = merge_CRSP_and_Compustat(crsp_jun, comp, ccm, crsp)
    return sort_into_25_portfolios(ccm_jun, crsp_me)


def sort_into_25_portfolios(ccm_jun, crsp_me):
    """Assign each firm-June to a size quintile (`sz5`) and BE/ME quintile (`bm5`).

    Size breakpoints use all NYSE common stocks. BE/ME breakpoints use NYSE
    stocks with positive book equity.
    """
    # Universe: positive BE/ME and two years in Compustat. June and December ME
    # are positive for every row (see get_june_market_equity).
    ff5 = ccm_jun[(ccm_jun["beme"] > 0) & (ccm_jun["count"] >= 1)].copy()

    quintiles = [0.2, 0.4, 0.6, 0.8]
    nyse = ff5[ff5["primaryexch"] == "N"]
    size_breaks = calc_nyse_size_breakpoints(crsp_me, quintiles)
    beme_breaks = nyse.groupby("jdate")["beme"].quantile(quintiles).unstack()
    for col, bucket, breaks in [
        ("me", "sz5", size_breaks),
        ("beme", "bm5", beme_breaks),
    ]:
        brk = ff5[["jdate"]].join(breaks, on="jdate")
        ff5[bucket] = (
            1
            + (ff5[col] > brk[0.2]).astype(int)
            + (ff5[col] > brk[0.4]).astype(int)
            + (ff5[col] > brk[0.6]).astype(int)
            + (ff5[col] > brk[0.8]).astype(int)
        )

    # me = price x shares-in-thousands, i.e. $thousands; convert to $millions
    ff5["me_mm"] = ff5["me"] / 1000.0
    return ff5


def calc_table1_panels(ff5, start_year=None, end_year=None):
    """Compute Panels 1-4 of Fama-French (1993) Table 1.

    Each panel is a 5x5 DataFrame (size quintiles down, BE/ME quintiles
    across) of annual portfolio statistics averaged across years:

    - "size": average of annual averages of firm size ($millions)
    - "beme": average of annual BE/ME ratios. A portfolio's ratio is its summed
      book equity over its summed December ME, as in the note to Table 1
    - "pct_mktval": average of annual percent of market value in portfolio
    - "n_firms": average of annual number of firms in portfolio

    Restrict to portfolio-formation years [start_year, end_year] to compare
    with the published table, which covers 1963-1991.
    """
    if start_year is not None:
        ff5 = ff5[ff5["jdate"].dt.year >= start_year]
    if end_year is not None:
        ff5 = ff5[ff5["jdate"].dt.year <= end_year]

    def _grid(annual, value):
        panel = annual.groupby(["sz5", "bm5"])[value].mean().unstack()
        panel = panel.reindex(index=[1, 2, 3, 4, 5], columns=[1, 2, 3, 4, 5])
        panel = panel.rename_axis(index="Size", columns="BE/ME")
        panel.index = ["Small", "2", "3", "4", "Big"]
        panel.columns = ["Low", "2", "3", "4", "High"]
        return panel

    annual_size = ff5.groupby(["jdate", "sz5", "bm5"])["me_mm"].mean().reset_index()
    # be is in $ millions and dec_me in $ thousands
    annual_beme = ff5.groupby(["jdate", "sz5", "bm5"])[["be", "dec_me"]].sum()
    annual_beme["beme"] = annual_beme["be"] * 1000 / annual_beme["dec_me"]
    annual_beme = annual_beme.reset_index()

    cell_value = ff5.groupby(["jdate", "sz5", "bm5"])["me_mm"].sum().reset_index()
    cell_value = cell_value.join(
        ff5.groupby("jdate")["me_mm"].sum().rename("total_me"), on="jdate"
    )
    cell_value["pct"] = 100 * cell_value["me_mm"] / cell_value["total_me"]

    annual_nfirms = ff5.groupby(["jdate", "sz5", "bm5"]).size().reset_index(name="n")

    return {
        "size": _grid(annual_size, "me_mm"),
        "beme": _grid(annual_beme, "beme"),
        "pct_mktval": _grid(cell_value, "pct"),
        "n_firms": _grid(annual_nfirms, "n"),
    }


def _demo():
    vwret, vwret_n, ff_factors, ff_nfirms = create_Fama_French_factors(
        data_dir=DATA_DIR
    )
    ff_compare, ff_compare_post_1970 = compare_with_actual_ff_factors(
        ff_factors, data_dir=DATA_DIR
    )

    print(
        stats.pearsonr(
            ff_compare_post_1970["smb_actual"], ff_compare_post_1970["smb_manual"]
        )
    )
    print(
        stats.pearsonr(
            ff_compare_post_1970["hml_actual"], ff_compare_post_1970["hml_manual"]
        )
    )

    ff_compare.tail(2)


if __name__ == "__main__":
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    vwret, vwret_n, ff_factors, ff_nfirms = create_Fama_French_factors(
        data_dir=DATA_DIR
    )
    vwret.to_parquet(DATA_DIR / "FF_1993_vwret.parquet")
    vwret_n.to_parquet(DATA_DIR / "FF_1993_vwret_n.parquet")
    ff_factors.to_parquet(DATA_DIR / "FF_1993_factors.parquet")
    ff_nfirms.to_parquet(DATA_DIR / "FF_1993_nfirms.parquet")

    ff_compare, ff_compare_post_1970 = compare_with_actual_ff_factors(
        ff_factors, data_dir=DATA_DIR
    )

    ## Plot Comparison, over the months that both series cover
    first_and_last = [ff_compare.index.min(), ff_compare.index.max()]
    plt.figure(figsize=(16, 12))
    plt.suptitle("Manually Created Factors vs Ken French Data Library", fontsize=20)

    ax1 = plt.subplot(211)
    ax1.set_title("SMB", fontsize=15)
    ax1.set_xlim(first_and_last)
    ax1.plot(ff_compare["smb_actual"], "r--", ff_compare["smb_manual"], "b-")
    ax1.legend(("smb_actual", "smb_manual"), loc="upper right", shadow=True)

    ax2 = plt.subplot(212)
    ax2.set_title("HML", fontsize=15)
    ax2.plot(ff_compare["hml_actual"], "r--", ff_compare["hml_manual"], "b-")
    ax2.set_xlim(first_and_last)
    ax2.legend(("hml_actual", "hml_manual"), loc="upper right", shadow=True)

    plt.subplots_adjust(top=0.92, hspace=0.2)

    plt.savefig(OUTPUT_DIR / "FF_1993_Comparison.png")
