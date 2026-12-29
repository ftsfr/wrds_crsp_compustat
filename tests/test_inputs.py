"""
Do the pulled data look like the US stock market? Checks on the files in _data.

The limits come from how the market and these databases work, and from public events. If
a new pull fails one of them, look at the data before changing the limit.
"""

import calc_Fama_French_1993 as ff
import pandas as pd
import pytest


@pytest.fixture(scope="module")
def crsp(data):
    return pd.read_parquet(data("CRSP_stock_ciz.parquet"))


@pytest.fixture(scope="module")
def universe(crsp):
    return ff.subset_CRSP_to_common_stock_and_exchanges(crsp)


@pytest.fixture(scope="module")
def compustat(data):
    return pd.read_parquet(data("Compustat.parquet"))


@pytest.fixture(scope="module")
def links(data):
    return pd.read_parquet(data("CRSP_Comp_Link_Table.parquet"))


@pytest.fixture(scope="module")
def library(data):
    return pd.read_parquet(data("FF_FACTORS.parquet")).set_index("date")


# ---- CRSP: shape and units -------------------------------------------------------------


def test_one_row_per_stock_and_month_and_no_month_is_missing(crsp):
    assert not crsp.duplicated(["permno", "jdate"]).any()
    months = pd.DatetimeIndex(crsp["jdate"].unique()).sort_values()
    assert months.equals(pd.date_range("1925-12-31", months[-1], freq="ME"))
    # All stocks of a month carry the same date, the last trading day
    assert (crsp.groupby("jdate")["mthcaldt"].nunique() == 1).all()
    assert ((crsp["jdate"] - crsp["mthcaldt"]).dt.days <= 4).all()


def test_returns_and_prices_are_possible(crsp):
    # Nobody can lose more than everything, and dividends are not negative
    assert crsp["mthret"].min() >= -1
    assert (crsp["mthret"].isna() == crsp["mthretx"].isna()).all()
    assert (crsp["mthretx"] <= crsp["mthret"] + 1e-6)[crsp["mthret"].notna()].all()
    # The old format marked a bid/ask average with a minus sign. The new one does not
    assert crsp["mthprc"].min() > 0
    assert crsp["shrout"].min() > 0


def test_shares_are_in_thousands(crsp):
    """Apple closed above $3 trillion for the first time on June 30, 2023."""
    apple = crsp[(crsp["permno"] == 14593) & (crsp["jdate"] == "2023-06-30")]
    assert 3.00e9 < (apple["mthprc"] * apple["shrout"]).item() < 3.10e9  # $ thousands


def test_a_total_loss_is_the_end(crsp):
    """A return of -100% can only be the last one of a stock."""
    last = crsp[crsp["mthret"].notna()].groupby("permno")["jdate"].max()
    lost = crsp[crsp["mthret"] == -1]
    assert len(lost) > 100
    assert (lost["permno"].map(last) == lost["jdate"]).all()


def test_returns_include_the_delisting(crsp):
    """
    CRSP puts the delisting return into the last month. Without it the last returns
    of stocks would look like any others. The average is far below zero because
    failures lose most of their value, and few of them have no return at all.
    """
    last = crsp.loc[crsp.groupby("permno")["jdate"].idxmax()]
    last = last[last["jdate"] < crsp["jdate"].max()]
    assert last["mthret"].mean() < -0.03
    assert last["mthret"].isna().mean() < 0.01


def test_returns_agree_with_prices(data):
    """Return without dividends = change of the price adjusted for splits.

    Not in the last month of a stock, when the return also has what holders got at the delisting.
    """
    columns = ["permno", "jdate", "retx", "prc", "cfacpr"]
    df = pd.read_parquet(data("CRSP_MSF_INDEX_INPUTS.parquet"), columns=columns)
    df = df.sort_values(["permno", "jdate"])
    price = df["prc"] / df["cfacpr"]
    month = df["jdate"].dt.year * 12 + df["jdate"].dt.month
    by_stock = df["permno"]
    change = price / price.groupby(by_stock).shift(1) - 1
    goes_on = by_stock == by_stock.shift(-1)
    known = (month.groupby(by_stock).diff() == 1) & change.notna() & df["retx"].notna() & goes_on
    gap = (change - df["retx"])[known].abs()
    assert (gap < 0.01).mean() > 0.998  # spin-offs and rights are the rest


# ---- CRSP: the market in known episodes ------------------------------------------------


def test_exchanges_enter_when_crsp_added_them(universe):
    """NYSE from 1925, the American Stock Exchange from July 1962, NASDAQ from December 1972."""
    first = universe.groupby("primaryexch")["jdate"].min().dt.strftime("%Y-%m")
    assert first.to_dict() == {"N": "1925-12", "A": "1962-07", "Q": "1972-12"}


def test_number_of_stocks_follows_history(universe):
    n = universe.groupby("jdate").size()
    assert 450 < n["1926-12-31"] < 600  # about 500 on the NYSE
    # Listings peaked in the late 1990s and halved after (Doidge, Karolyi, and Stulz 2017)
    assert n.idxmax().year in (1996, 1997, 1998)
    assert 7000 < n.max() < 8000
    assert 0.4 < n["2012-12-31"] / n.max() < 0.6
    # Apart from the two new exchanges, no month gains or loses many stocks
    change = n.pct_change().abs().drop([pd.Timestamp("1962-07-31"), pd.Timestamp("1972-12-31")])
    assert change.max() < 0.06


@pytest.mark.parametrize(
    "permno,month,low,high",
    [
        (80599, "2008-09", -1.0, -0.98),  # Lehman Brothers filed on September 15
        (68304, "2008-03", -0.92, -0.80),  # Bear Stearns, sold to JPMorgan
        (12079, "2009-06", -0.60, -0.10),  # General Motors filed on June 1
        (89301, "2021-01", 15.0, 18.0),  # GameStop, from $19 to $325
        (14593, "1987-10", -0.40, -0.25),  # Apple in the crash
    ],
)
def test_returns_in_known_events(data, permno, month, low, high):
    """In the finished file, so a stock must not lose the month in which it stops trading."""
    df = pd.read_parquet(
        data("ftsfr_CRSP_monthly_stock_ret.parquet"), filters=[("unique_id", "==", permno)]
    )
    y = df.loc[df["ds"].dt.strftime("%Y-%m") == month, "y"]
    assert low <= y.item() <= high


def test_value_of_the_market(universe):
    """Trillions of dollars. The Wilshire 5000 was near 14 in 2000 and near 40 in 2020."""
    value = (universe["mthprc"] * universe["shrout"]).groupby(universe["jdate"]).sum() / 1e9
    assert 12 < value["2000-12-31"] < 17
    assert 34 < value["2020-12-31"] < 42
    assert value["1932-06-30"] < 0.25 * value["1929-08-31"]  # the Great Depression


# ---- SIC codes, for blank check companies ------------------------------------------------


def test_sic_codes_are_there_for_the_june_sort(data, universe):
    data("CRSP_MSF_INDEX_INPUTS.parquet")
    sic = ff.load_sic_codes()
    assert not sic.duplicated(["permno", "jdate"]).any()
    june = universe[universe["jdate"].dt.month == 6]
    found = june.merge(sic, how="left", on=["permno", "jdate"])["siccd"]
    assert found.isna().mean() < 0.0001


def test_sic_codes_are_those_of_the_date(data):
    """Apple was a maker of computers (357x) long before it became one of phones (3663).

    CRSP also has a table with the newest code in every month. A sort on that one
    would use information from the future.
    """
    data("CRSP_MSF_INDEX_INPUTS.parquet")
    sic = ff.load_sic_codes()
    apple = sic[sic["permno"] == 14593].set_index("jdate")["siccd"]
    assert apple["1990-06-30"] // 10 == 357
    assert apple.iloc[-1] == 3663


def test_both_crsp_files_have_the_month_of_the_delisting(data, crsp, universe):
    """Common stocks that left CRSP: their last month is in both files, with the same return.

    CRSP revises a few of these returns between two pulls (25 of 22,000 in December 2026).
    """
    path = data("CRSP_MSF_INDEX_INPUTS.parquet")
    index_inputs = pd.read_parquet(path, columns=["permno", "jdate", "ret"])
    last = crsp.loc[crsp.groupby("permno")["jdate"].idxmax()]
    last = last[last["permno"].isin(universe["permno"])]
    last = last[last["jdate"] < crsp["jdate"].max() - pd.DateOffset(years=2)]
    assert len(last) > 15_000
    rows = last.merge(index_inputs, how="left", on=["permno", "jdate"], indicator=True)
    assert (rows["_merge"] == "both").mean() > 0.999
    returns = rows.dropna(subset=["mthret", "ret"])
    assert ((returns["mthret"] - returns["ret"]).abs() < 1e-6).mean() > 0.995


def test_blank_check_companies_boom_in_2021(data, universe):
    """613 SPACs went public in the US in 2021, after 59 in 2019 (SPACInsider)."""
    data("CRSP_MSF_INDEX_INPUTS.parquet")
    june = universe[universe["jdate"].dt.month == 6]
    kept = ff.drop_blank_check_companies(june, ff.load_sic_codes())
    n = june.groupby("jdate").size() - kept.groupby("jdate").size()
    assert n[:"2013"].max() < 30
    assert n["2019-06-30"] < 100
    assert 300 < n["2022-06-30"] < 650


# ---- Compustat and the links ----------------------------------------------------------------


def test_one_balance_sheet_per_firm_and_fiscal_year_end(compustat):
    assert not compustat.duplicated(["gvkey", "datadate"]).any()
    assert compustat["datadate"].dt.is_month_end.all()
    assert compustat["gvkey"].str.len().eq(6).all()  # text with leading zeros


@pytest.mark.parametrize(
    "gvkey,date,equity",
    [
        ("001690", "2023-09-30", 62_146),  # Apple, annual report 2023
        ("012141", "2023-06-30", 206_223),  # Microsoft, annual report 2023
    ],
)
def test_equity_is_in_millions_of_dollars(compustat, gvkey, date, equity):
    row = compustat[(compustat["gvkey"] == gvkey) & (compustat["datadate"] == date)]
    assert row["seq"].item() == pytest.approx(equity, abs=1)


def test_the_parts_of_equity_add_up(compustat):
    """SEQ = CEQ + PSTK, so the fallback for a missing SEQ gives the same number."""
    df = compustat.dropna(subset=["seq", "ceq", "pstk", "at"])
    gap = (df["seq"] - df["ceq"] - df["pstk"]).abs()
    assert (gap <= 0.01 * df["at"].abs()).mean() > 0.995


def test_the_fallbacks_fill_the_1960s(compustat):
    """Most firms have no SEQ before 1963. With the two fallbacks, few have no equity."""
    early = compustat[compustat["year"].between(1962, 1967) & compustat["at"].notna()]
    assert early.loc[early["year"] == 1962, "seq"].isna().mean() > 0.4
    assert ff.stockholders_equity(early).isna().mean() < 0.10


def test_a_stock_has_one_regular_link_at_a_time(links):
    regular = links[links["linktype"].isin(["LC", "LU"])].sort_values(["permno", "linkdt"])
    end = regular["linkenddt"].fillna(pd.Timestamp("2100-01-01"))
    assert (regular["linkdt"] <= regular["linkenddt"].fillna(end)).all()
    before = end.groupby(regular["permno"]).shift(1)
    assert not (regular["linkdt"] <= before).any()


def test_every_link_type_has_a_rank(links):
    assert set(links["linktype"]) <= set(ff.LINKTYPE_RANK)


# ---- French's factors from WRDS -------------------------------------------------------------


def test_library_factors_are_monthly_decimals(library):
    months = pd.date_range("1926-07-31", library.index[-1], freq="ME")
    assert library.index.equals(months)
    assert library[["mktrf", "smb", "hml", "rf"]].notna().all(axis=None)
    # Table 2 of the paper: the market's volatility is 4.54% a month
    assert 0.04 < library.loc["1963-07":"1991-12", "mktrf"].std() < 0.05
    # Bills paid 15% a year in 1981, and nothing in 2021
    assert 0.0100 < library.loc["1981", "rf"].mean() < 0.0130
    assert library.loc["2021", "rf"].max() < 0.0005


def test_library_market_in_known_months(library):
    market = library["mktrf"] + library["rf"]
    assert market["1987-10-31"] == pytest.approx(-0.225, abs=0.01)  # the crash
    assert market["1938-03-31"] == pytest.approx(-0.238, abs=0.01)
    assert market["1934-01-31"] == pytest.approx(0.127, abs=0.01)
    assert market["2020-03-31"] == pytest.approx(-0.133, abs=0.01)  # the pandemic
    assert market.idxmax() == pd.Timestamp("1933-04-30")  # out of the gold standard
    assert market.idxmin() == pd.Timestamp("1931-09-30")  # Britain leaves it
