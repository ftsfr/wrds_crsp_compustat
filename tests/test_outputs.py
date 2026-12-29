"""
Do the finished datasets agree with the published numbers, and do they make sense?

"The paper" is Fama and French (1993), Tables 1 and 2. "The library" is Ken French's: his
factors come from WRDS, and his six portfolios and NYSE breakpoints from his website. The
three tests of the website files are skipped without an internet connection.
"""

import re

import calc_Fama_French_1993 as ff
import numpy as np
import pandas as pd
import pull_CRSP_Compustat
import pull_ken_french_data
import pytest
import requests
from compare_to_papers import (
    SAMPLE,
    TABLE1,
    TABLE2_FACTORS,
    TABLE2_MEAN,
    TABLE2_STD,
    grid,
    library_comparison,
    load_factors,
    load_library,
    market_return,
    returns_of_25_portfolios,
    table2_factors,
    table2_portfolios,
)


@pytest.fixture(scope="module")
def crsp(data):
    data("CRSP_stock_ciz.parquet")
    return pull_CRSP_Compustat.load_CRSP_stock_ciz()


@pytest.fixture(scope="module")
def library(data):
    data("FF_FACTORS.parquet")
    return load_library()


@pytest.fixture(scope="module")
def factors(data):
    data("FF_1993_factors.parquet")
    return load_factors()


@pytest.fixture(scope="module")
def market(crsp):
    return market_return(crsp)


@pytest.fixture(scope="module")
def ff5(data):
    """The 25 portfolios, one row per firm and June. Takes about ten seconds."""
    for name in ["Compustat", "CRSP_Comp_Link_Table", "CRSP_MSF_INDEX_INPUTS"]:
        data(f"{name}.parquet")
    return ff.build_25_size_beme_portfolios()


@pytest.fixture(scope="module")
def stock_files(data):
    return [
        pd.read_parquet(data(f"ftsfr_CRSP_monthly_stock_{kind}.parquet"))
        for kind in ("ret", "retx")
    ]


# ---- the stock return files -------------------------------------------------------------


def test_file_format(stock_files):
    ret, retx = stock_files
    for df in (ret, retx):
        assert list(df.columns) == ["unique_id", "ds", "y"]
        assert df.notna().all(axis=None)
        assert np.isfinite(df["y"]).all()
        month = df["ds"].dt.year * 12 + df["ds"].dt.month
        assert not pd.DataFrame({"id": df["unique_id"], "month": month}).duplicated().any()
    assert ret[["unique_id", "ds"]].equals(retx[["unique_id", "ds"]])


def test_dividends_are_the_difference_between_the_files(stock_files):
    """Stocks paid 4% to 7% a year in the 1940s and 1950s, and about 1% since 2000."""
    ret, retx = stock_files
    dividend = ret["y"] - retx["y"]
    assert dividend.min() >= -1e-6
    a_year = 12 * dividend.groupby(ret["ds"].dt.year).mean()
    assert a_year[1942:1955].between(0.04, 0.08).all()
    assert a_year[2000:].between(0.004, 0.015).all()


def test_no_return_of_the_universe_is_lost(crsp, stock_files):
    """Each stock of the universe with a return is in the file, and the month it leaves."""
    inside = ff.is_common_stock_on_exchanges(crsp)
    expected = (inside & crsp["mthret"].notna()).sum()
    assert expected < len(stock_files[0]) < 1.001 * expected


def test_the_universe_has_the_return_of_the_market(market, library):
    """
    Value-weighted, our stocks must earn what French's market earns, RM-RF plus RF. An
    error in the universe, the dates, the units or the delisting returns would show here.
    """
    both = pd.DataFrame({"ours": market, "library": library["mktrf"] + library["rf"]}).dropna()
    gap = (both["ours"] - both["library"]).abs()
    assert len(gap) > 1100
    assert gap.mean() < 0.0002  # 0.01% a month
    assert gap.max() < 0.0025
    assert both.corr().iloc[0, 1] > 0.9999


# ---- Table 1 of the paper ---------------------------------------------------------------


@pytest.fixture(scope="module")
def panels(ff5):
    return ff.calc_table1_panels(ff5, start_year=1963, end_year=1991)


@pytest.mark.parametrize(
    "panel,largest,average",
    # Compustat and CRSP have been corrected and extended since 1992, so the cells do not
    # match exactly. The gaps now are 6%, 6%, 5% and 3% on average
    [("size", 0.15, 0.08), ("beme", 0.15, 0.08), ("pct_mktval", 0.13, 0.06), ("n_firms", 0.08, 0.04)],
)  # fmt: skip
def test_replicates_table_1(panels, panel, largest, average):
    gap = (panels[panel] / grid(TABLE1[panel]) - 1).abs()
    assert gap.max(axis=None) < largest
    assert gap.mean(axis=None) < average


def test_table_1_is_consistent(panels):
    assert panels["pct_mktval"].to_numpy().sum() == pytest.approx(100, abs=0.5)
    assert (panels["size"].diff().iloc[1:] > 0).all(axis=None)
    assert (panels["beme"].diff(axis=1).iloc[:, 1:] > 0).all(axis=None)
    # The paper: most small stocks are in the lowest size quintile, with little value
    assert panels["n_firms"].loc["Small"].sum() > 0.5 * panels["n_firms"].to_numpy().sum()
    assert panels["pct_mktval"].loc["Small"].sum() < 4


# ---- Table 2 of the paper ------------------------------------------------------------------


@pytest.fixture(scope="module")
def table2(ff5, crsp, library):
    return table2_portfolios(returns_of_25_portfolios(ff5, crsp), library["rf"])


def test_replicates_the_25_portfolios_of_table_2(table2):
    """The standard error of a mean in the paper is about 0.3% a month."""
    mean, std = table2
    assert (mean - grid(TABLE2_MEAN)).abs().max(axis=None) < 0.20
    assert (mean - grid(TABLE2_MEAN)).abs().mean(axis=None) < 0.05
    assert (std / grid(TABLE2_STD) - 1).abs().max(axis=None) < 0.04


def test_value_beats_growth_in_every_size_group(table2):
    """The main fact of the paper's Table 2."""
    mean, _ = table2
    assert (mean["High"] > mean["Low"]).all()


def test_replicates_the_factors_of_table_2(factors, market, library):
    ours = table2_factors(factors, market, library["rf"])
    standard_error = TABLE2_FACTORS["std"] / np.sqrt(342)
    assert len(factors.loc[SAMPLE]) == 342
    assert ((ours["mean"] - TABLE2_FACTORS["mean"]).abs() < 0.5 * standard_error).all()
    assert (ours["std"] / TABLE2_FACTORS["std"] - 1).abs().max() < 0.03


def test_factor_correlations_of_table_2(factors, market, library):
    """The paper has -0.08 between SMB and HML, 0.32 and -0.38 with the market."""
    x = factors.assign(market=market - library["rf"]).loc[SAMPLE].corr()
    assert x.loc["SMB", "HML"] == pytest.approx(-0.08, abs=0.06)
    assert x.loc["market", "SMB"] == pytest.approx(0.32, abs=0.06)
    assert x.loc["market", "HML"] == pytest.approx(-0.38, abs=0.06)


# ---- French's library -----------------------------------------------------------------------


def test_factor_file(factors):
    assert factors.index.equals(pd.date_range("1961-07-31", factors.index[-1], freq="ME"))
    assert factors[["SMB", "HML"]].notna().all(axis=None)
    assert factors[["SMB", "HML"]].abs().max(axis=None) < 0.30  # decimals, not percent


@pytest.mark.parametrize(
    "period,smb,hml",
    [
        # (lowest correlation, largest mean gap in percent a month)
        ("July 1963 - June 1967", (0.98, 0.45), (0.90, 0.65)),  # he adds Moody's data
        ("July 1963 - December 1991, the paper", (0.995, 0.18), (0.985, 0.30)),
        ("From January 1970", (0.998, 0.10), (0.996, 0.16)),
        # Misses if Alphabet or Berkshire has no book equity, or if SPACs move the median
        ("From July 2010", (0.999, 0.08), (0.999, 0.10)),
    ],
)
def test_factors_follow_the_library(factors, library, period, smb, hml):
    x = library_comparison(factors, library).loc[period]
    assert x["SMB correlation"] > smb[0] and x["SMB gap"] < smb[1]
    assert x["HML correlation"] > hml[0] and x["HML gap"] < hml[1]


def test_known_episodes_of_the_factors(factors):
    # Value lost to growth in the dot-com boom, and won when it ended
    assert factors.loc["1998-10":"2000-02", "HML"].sum() < -0.25
    assert factors.loc["2000-03":"2001-02", "HML"].sum() > 0.40
    assert factors.loc["2020", "HML"].sum() < -0.30  # technology in the pandemic
    assert factors.loc["1975-01":"1983-12", "SMB"].sum() > 0.60  # the size effect


def test_large_firms_have_a_portfolio(ff5, crsp):
    """
    By value, nearly the whole market is in a portfolio from 1975 on. The rest are firms
    with negative book equity, less than two years of data, or no link to Compustat.
    """
    universe = ff.subset_CRSP_to_common_stock_and_exchanges(crsp)
    june = universe[universe["jdate"].dt.month == 6]
    total = (june["mthprc"] * june["shrout"]).groupby(june["jdate"]).sum()
    share = (ff5.groupby("jdate")["me"].sum() / total)["1975":]
    assert share.min() > 0.92


@pytest.mark.parametrize("permco,name", [(45483, "Alphabet"), (540, "Berkshire Hathaway")])
def test_firms_with_two_share_classes_are_never_lost(ff5, permco, name):
    """Compustat is linked to one class only, which is not always the largest."""
    years = ff5.loc[ff5["permco"] == permco, "jdate"].dt.year
    assert set(range(2010, 2026)) <= set(years), name


# ---- French's website: six portfolios and breakpoints -----------------------------------------


def from_website(load, *args):
    try:
        return load(*args)
    except requests.RequestException:
        pytest.skip("needs a connection to Ken French's website")


def six_portfolios(sheet):
    df = from_website(pull_ken_french_data.load_sheet, "6_Portfolios_2x3", sheet)
    df["Date"] = df["Date"] + pd.offsets.MonthEnd(0)
    # ME1 is the lower half of market equity, BM2 the middle of BE/ME
    df = df.set_index("Date").astype(float)
    df.columns = ["SL", "SME", "SH", "BL", "BME", "BH"]
    return df


def test_six_portfolios(data):
    ours = pd.read_parquet(data("FF_1993_vwret.parquet"))
    ours = 100 * ours.pivot(index="jdate", columns="sbport", values="vwret")
    gap = (ours - six_portfolios("0")).dropna().abs()
    # Percent a month. Big value holds few firms, so one firm in another group counts
    limits = {"SL": 0.16, "SME": 0.14, "SH": 0.12, "BL": 0.08, "BME": 0.16, "BH": 0.25}
    assert (gap["1970":].mean() < pd.Series(limits)[gap.columns]).all()
    assert (gap["2010-07":].mean() < 0.15).all()


def test_number_of_firms_in_the_six_portfolios(data):
    ours = pd.read_parquet(data("FF_1993_vwret_n.parquet"))
    ours = ours.pivot(index="jdate", columns="sbport", values="n_firms").sum(axis=1)
    ratio = (ours / six_portfolios("2").sum(axis=1)).dropna()
    assert ratio["1975":].between(0.90, 1.04).all()
    # Until the 1960s his library has book equity from Moody's manuals, which we do not have
    assert ratio["1963-07-31"] < 0.75


def test_nyse_breakpoints(data, crsp):
    """French's file has the number of NYSE firms and every fifth percentile of size."""
    text = from_website(pull_ken_french_data._download_and_extract_csv, "ME_Breakpoints")
    rows = [line.split(",") for line in text.splitlines() if re.match(r"\s*\d{6},", line)]
    library = pd.DataFrame(rows).astype(float)
    library.index = pd.to_datetime(library[0].astype(int).astype(str), format="%Y%m")
    library.index = library.index + pd.offsets.MonthEnd(0)

    data("CRSP_MSF_INDEX_INPUTS.parquet")
    universe = ff.subset_CRSP_to_common_stock_and_exchanges(crsp)
    universe = ff.drop_blank_check_companies(universe, ff.load_sic_codes())
    firms = ff.calculate_market_equity(universe)
    ours = ff.calc_nyse_size_breakpoints(firms, [0.2, 0.5, 0.8]) / 1000
    for quantile, column in [(0.2, 5), (0.5, 11), (0.8, 17)]:
        ratio = (ours[quantile] / library[column]).dropna()["1931":]
        assert len(ratio) > 90
        assert (ratio - 1).abs().mean() < 0.01
        assert (ratio - 1).abs().max() < 0.07
