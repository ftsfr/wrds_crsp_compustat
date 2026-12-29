"""Tests of the portfolio rules on small made-up data.

These tests need no licensed data and no internet connection. The tests in
`test_inputs.py` and `test_outputs.py` use the real data.
"""

import calc_Fama_French_1993 as ff
import numpy as np
import pandas as pd
import pytest
from pandas.tseries.offsets import MonthEnd

COMMON = {
    "sharetype": "NS",
    "securitytype": "EQTY",
    "securitysubtype": "COM",
    "usincflg": "Y",
    "issuertype": "CORP",
    "primaryexch": "N",
    "conditionaltype": "RW",
    "tradingstatusflg": "A",
}


def stock(permno, permco, start, end, price=10.0, shares=100.0, ret=0.0, **changes):
    """Monthly CRSP rows for one stock. `price` and `ret` can be {month: value}."""
    dates = pd.date_range(start, end, freq="ME")
    df = pd.DataFrame({"permno": permno, "permco": permco, "jdate": dates})
    df["mthcaldt"] = df["jdate"]

    def by_month(value, default):
        if isinstance(value, dict):
            months = df["jdate"].dt.strftime("%Y-%m")
            return months.map(value).where(months.isin(list(value)), default)
        return value

    df["mthprc"] = by_month(price, 10.0)
    df["shrout"] = shares
    df["mthret"] = by_month(ret, 0.0)
    df["mthretx"] = df["mthret"]
    for column, value in COMMON.items():
        df[column] = by_month(changes.get(column, value), value)
    return df


def funda(gvkey, dates, seq=1.0, **items):
    df = pd.DataFrame({"gvkey": gvkey, "datadate": pd.to_datetime(dates)})
    df["seq"] = seq
    for column in ["txditc", "pstkrv", "pstkl", "pstk", "at", "ceq", "lt"]:
        df[column] = items.pop(column, np.nan)
    for column, value in items.items():
        df[column] = value
    df["year"] = df["datadate"].dt.year
    return df


def link(gvkey, permno, linktype="LC"):
    return {
        "gvkey": gvkey,
        "permno": float(permno),
        "linktype": linktype,
        "linkprim": "P",
        "linkdt": pd.Timestamp("1950-01-01"),
        "linkenddt": pd.NaT,
    }


def june_table(crsp):
    return ff.get_june_market_equity(
        ff.calculate_market_equity(ff.subset_CRSP_to_common_stock_and_exchanges(crsp))
    )


## Book equity


def test_deferred_taxes_stop_with_fiscal_year_1993():
    comp = funda("1", ["1992-12-31", "1993-01-31", "1994-12-31"], seq=10.0, txditc=2.0)
    be = ff.calc_book_equity_and_years_in_compustat(comp)["be"]
    assert be.tolist() == [12.0, 10.0, 10.0]


def test_order_of_the_equity_fallbacks():
    comp = funda("1", ["1965-12-31"], seq=np.nan, at=100.0)
    assert ff.stockholders_equity(comp).isna().all()

    # SEQ first, then CEQ + PSTK, then AT - LT
    comp = pd.concat(
        [
            funda("1", ["1965-12-31"], seq=50.0, pstk=5.0, at=100.0, ceq=30.0, lt=60.0),
            funda("2", ["1965-12-31"], seq=np.nan, pstk=5.0, at=100.0, ceq=30.0, lt=60.0),
            funda("3", ["1965-12-31"], seq=np.nan, pstk=5.0, at=100.0, ceq=np.nan, lt=60.0),
        ]
    )
    assert ff.stockholders_equity(comp).tolist() == [50.0, 35.0, 40.0]


## Returns: is a stock in the universe at the start of the month?


def test_return_of_the_month_a_stock_leaves_is_kept():
    crsp = pd.concat(
        [
            # Leaves the exchange in March 2008; April and May are not eligible
            stock(
                1, 1, "2008-01-31", "2008-05-31",
                ret={"2008-03": -0.96, "2008-05": 0.5},
                primaryexch={"2008-03": "X", "2008-04": "X", "2008-05": "X"},
            ),
            # Leaves without a return: nothing to keep
            stock(2, 2, "2008-01-31", "2008-03-31", ret={"2008-03": np.nan},
                  primaryexch={"2008-03": "X"}),
            # Never on a major exchange
            stock(3, 3, "2008-01-31", "2008-03-31", primaryexch="R"),
        ]
    )  # fmt: skip
    kept = ff.subset_CRSP_eligible_for_returns(crsp)
    assert kept.loc[kept.permno == 1, "jdate"].dt.month.tolist() == [1, 2, 3]
    assert kept.loc[kept.permno == 1, "mthret"].iloc[-1] == -0.96
    assert kept.loc[kept.permno == 2, "jdate"].dt.month.tolist() == [1, 2]
    assert (kept.permno != 3).all()

    # The month of leaving does not count for market equity
    assert len(ff.subset_CRSP_to_common_stock_and_exchanges(crsp)) == 4


def test_membership_last_month_means_the_previous_calendar_month():
    crsp = stock(1, 1, "2008-01-31", "2008-03-31", primaryexch={"2008-03": "X"})
    crsp = crsp[crsp.jdate.dt.month != 2]
    kept = ff.subset_CRSP_eligible_for_returns(crsp)
    assert kept["jdate"].dt.month.tolist() == [1]


## Market equity


def test_one_row_per_firm_and_a_tie_keeps_the_lower_permno():
    crsp = pd.concat(
        [
            stock(12, 1, "2000-06-30", "2000-06-30", price=10.0),
            stock(11, 1, "2000-06-30", "2000-06-30", price=10.0),
            stock(21, 2, "2000-06-30", "2000-06-30", price=np.nan),
        ]
    )
    me = ff.calculate_market_equity(crsp).set_index("permco")
    assert len(me) == 2
    assert me.loc[1, "permno"] == 11
    assert me.loc[1, "me"] == 2000.0
    assert np.isnan(me.loc[2, "me"])


def test_december_me_is_matched_by_firm_and_must_exist():
    crsp = pd.concat(
        [
            # The larger class changes between December and June
            stock(11, 1, "1999-12-31", "2000-06-30", price={"1999-12": 30.0}),
            stock(12, 1, "1999-12-31", "2000-06-30", price={"2000-06": 20.0}),
            # No price in December
            stock(21, 2, "1999-12-31", "2000-06-30", price={"1999-12": np.nan}),
        ]
    )
    june = june_table(crsp)
    assert june["permno"].tolist() == [12]
    assert june["dec_me"].tolist() == [4000.0]
    assert june["me"].tolist() == [3000.0]


## Link to Compustat


def test_one_book_equity_per_firm_and_june():
    crsp = stock(11, 1, "1999-12-31", "2000-06-30")
    june = june_table(crsp)
    comp = pd.concat(
        [
            # Two fiscal year ends in 1999: the later one counts
            funda("001", ["1998-12-31", "1999-03-31", "1999-12-31"], seq=[1.0, 2.0, 3.0]),
            # A duplicate link to the same stock, listed first
            funda("000", ["1998-12-31", "1999-12-31"], seq=9.0),
        ]
    )
    comp = ff.calc_book_equity_and_years_in_compustat(comp)
    ccm = pd.DataFrame([link("000", 11, "LD"), link("001", 11, "LC")])
    linked = ff.merge_CRSP_and_Compustat(june, comp, ccm, crsp)
    assert len(linked) == 1
    assert linked["gvkey"].iloc[0] == "001"
    assert linked["be"].iloc[0] == 3.0
    # $3 million over December ME of 1,000 ($ thousands)
    assert linked["beme"].iloc[0] == pytest.approx(3.0)


def test_book_equity_belongs_to_the_largest_june_class():
    # A tracking stock (12) has its own gvkey
    crsp = pd.concat(
        [
            stock(11, 1, "1999-12-31", "2000-06-30", price=50.0),
            stock(12, 1, "1999-12-31", "2000-06-30", price=5.0),
        ]
    )
    comp = pd.concat(
        [
            funda("parent", ["1998-12-31", "1999-12-31"], seq=4.0),
            funda("tracker", ["1998-12-31", "1999-12-31"], seq=0.1),
        ]
    )
    comp = ff.calc_book_equity_and_years_in_compustat(comp)
    ccm = pd.DataFrame([link("tracker", 12), link("parent", 11)])
    linked = ff.merge_CRSP_and_Compustat(june_table(crsp), comp, ccm, crsp)
    assert linked[["permno", "gvkey", "be"]].values.tolist() == [[11, "parent", 4.0]]


def test_a_firm_linked_through_its_smaller_class_is_kept():
    """Alphabet: the link is to class A, but class C was larger in 2014 to 2022."""
    crsp = pd.concat(
        [
            stock(11, 1, "1999-12-31", "2000-06-30", price=40.0),  # linked
            stock(12, 1, "1999-12-31", "2000-06-30", price=60.0),  # larger, no link
            stock(21, 2, "1999-12-31", "2000-06-30"),  # another firm, no link
        ]
    )
    comp = ff.calc_book_equity_and_years_in_compustat(
        funda("goog", ["1998-12-31", "1999-12-31"], seq=5.0)
    )
    ccm = pd.DataFrame([link("goog", 11)])
    linked = ff.merge_CRSP_and_Compustat(june_table(crsp), comp, ccm, crsp)
    assert linked[["permno", "gvkey"]].values.tolist() == [[12, "goog"]]
    # $5 million of book equity over both classes, 100 shares at $40 and at $60
    assert linked["beme"].iloc[0] == pytest.approx(5.0 * 1000 / 10_000)


def test_book_equity_is_of_the_last_calendar_year():
    """June 2000 uses fiscal years that end in 1999, not in early 2000 or in 1998."""
    crsp = stock(11, 1, "1999-12-31", "2000-06-30")
    dates = ["1998-12-31", "1999-01-31", "2000-01-31"]
    comp = ff.calc_book_equity_and_years_in_compustat(funda("1", dates, seq=[1.0, 2.0, 3.0]))
    ccm = pd.DataFrame([link("1", 11)])
    linked = ff.merge_CRSP_and_Compustat(june_table(crsp), comp, ccm, crsp)
    assert linked["be"].tolist() == [2.0]


## Breakpoints and portfolios


def test_blank_check_companies_leave_the_universe_until_they_buy_a_business():
    crsp = pd.concat(
        [stock(1, 1, "2021-05-31", "2021-07-31"), stock(2, 2, "2021-05-31", "2021-07-31")]
    )
    sic = crsp[["permno", "jdate"]].assign(siccd=2834.0)
    sic.loc[(sic["permno"] == 1) & (sic["jdate"] < "2021-07-01"), "siccd"] = 6799.0
    # A stock without a SIC code stays
    sic = sic[~((sic["permno"] == 2) & (sic["jdate"] == "2021-07-31"))]
    left = ff.drop_blank_check_companies(crsp, sic)
    assert len(left) == 4
    assert left[left.permno == 1]["jdate"].dt.month.tolist() == [7]
    assert left[left.permno == 2]["jdate"].dt.month.tolist() == [5, 6, 7]
    # Before 2003 the code did not mean a SPAC
    old = crsp.assign(jdate=crsp["jdate"] - pd.DateOffset(years=30))
    old_sic = old[["permno", "jdate"]].assign(siccd=6799.0)
    assert len(ff.drop_blank_check_companies(old, old_sic)) == 6


def cross_section():
    """Six NYSE firms of size 1 to 6. Firms 1 to 3 have no Compustat data."""
    crsp = pd.concat(
        [stock(i, i, "1999-12-31", "2001-06-30", price=float(i)) for i in range(1, 7)]
    )
    comp = pd.concat(
        [funda(str(i), ["1998-12-31", "1999-12-31"], seq=0.1 * i * i) for i in (4, 5, 6)]
    )
    ccm = pd.DataFrame([link(str(i), i) for i in (4, 5, 6)])
    return crsp, comp, ccm


def test_size_breakpoint_uses_nyse_stocks_without_compustat_data():
    crsp, comp, ccm = cross_section()
    crsp_me = ff.calculate_market_equity(crsp)
    linked = ff.merge_CRSP_and_Compustat(
        ff.get_june_market_equity(crsp_me),
        ff.calc_book_equity_and_years_in_compustat(comp),
        ccm,
        crsp,
    )
    june = ff.assign_size_and_bm_portfolios(linked, crsp_me)
    # The median of all six firms is 350. Among the three with book equity it
    # would be 500, and firms 4 and 5 would be small.
    assert june.set_index("permno")["szport"].to_dict() == {4: "B", 5: "B", 6: "B"}

    ff5 = ff.sort_into_25_portfolios(linked, crsp_me)
    assert ff5.set_index("permno")["sz5"].to_dict() == {4: 3, 5: 4, 6: 5}


def june_portfolio(rows):
    df = pd.DataFrame(rows, columns=["permno", "me"])
    return df.assign(jdate=pd.Timestamp("2000-06-30"), szport="B", bmport="H")


def test_weight_is_june_me_times_past_returns():
    crsp = pd.concat(
        [
            stock(
                1, 1, "2000-06-30", "2001-07-31",
                ret={"2000-06": 9.0, "2000-07": 0.10, "2000-08": np.nan, "2000-09": 0.20},
            ),
            # Suspended in September: the month counts, later months do not
            stock(
                2, 2, "2000-06-30", "2001-07-31",
                ret={"2000-09": -0.9},
                tradingstatusflg={"2000-09": "X", "2000-10": "X", "2000-11": "X"},
                primaryexch={f"{y}-{m:02d}": "X" for y in (2000, 2001)
                             for m in range(1, 13) if (y, m) >= (2000, 9)},
            ),
        ]
    )  # fmt: skip
    held = ff.hold_portfolios(june_portfolio([(1, 100.0), (2, 50.0)]), crsp)

    one = held[held.permno == 1].set_index("jdate")["wt"]
    assert one.index.min() == pd.Timestamp("2000-07-31")
    assert one.index.max() == pd.Timestamp("2001-06-30")
    assert pd.Timestamp("2000-08-31") not in one.index  # no return, no weight
    assert one["2000-07-31"] == 100.0
    assert one["2000-09-30"] == pytest.approx(110.0)
    assert one["2000-10-31"] == pytest.approx(132.0)

    two = held[held.permno == 2]
    assert two["jdate"].max() == pd.Timestamp("2000-09-30")
    assert two["mthret"].iloc[-1] == -0.9


def test_a_held_class_is_not_replaced_during_the_year():
    # Class 12 becomes the larger one in September
    crsp = pd.concat(
        [
            stock(11, 1, "2000-06-30", "2001-06-30", price=20.0),
            stock(12, 1, "2000-06-30", "2001-06-30",
                  price={"2000-09": 90.0, "2000-10": 90.0}),
        ]
    )  # fmt: skip
    held = ff.hold_portfolios(june_portfolio([(11, 100.0)]), crsp)
    assert held["permno"].unique().tolist() == [11]
    assert len(held) == 12


def test_table1_beme_is_a_ratio_of_sums():
    ff5 = pd.DataFrame(
        {
            "jdate": pd.Timestamp("1970-06-30"),
            "sz5": 1,
            "bm5": 1,
            "me_mm": 1.0,
            "be": [1.0, 1.0],
            "dec_me": [1000.0, 3000.0],
            "beme": [1.0, 1 / 3],
        }
    )
    panel = ff.calc_table1_panels(ff5)["beme"]
    assert panel.loc["Small", "Low"] == pytest.approx(0.5)


def test_factor_file_starts_with_the_first_factor():
    dates = pd.to_datetime(["1962-05-31", "1962-06-30", "1962-07-31"])
    names = [(s, b) for s in "SB" for b in ("L", "ME", "H")]
    rows = [(dates[0], "S", "L", 0.1)]
    rows += [(d, s, b, 0.1) for d in dates[1:] for s, b in names]
    vwret = pd.DataFrame(rows, columns=["jdate", "szport", "bmport", "vwret"])
    vwret["sbport"] = vwret["szport"] + vwret["bmport"]
    vwret_n = vwret.rename(columns={"vwret": "n_firms"}).assign(n_firms=1)
    factors, nfirms = ff.create_factors_from_portfolios(vwret, vwret_n)
    assert factors["date"].tolist() == list(dates[1:])
    assert nfirms["date"].tolist() == list(dates[1:])
    assert factors["SMB"].notna().all()


def test_whole_chain_counts_each_firm_once():
    """From raw rows to portfolio returns, with one duplicate link."""
    crsp = pd.concat(
        [
            stock(i, i, "1999-12-31", "2001-06-30", price=float(i),
                  ret={"2000-07": 0.01 * i})
            for i in range(1, 13)
        ]
    )  # fmt: skip
    # BE/ME differs across firms of similar size
    comp = pd.concat(
        [
            funda(f"{i:02d}", ["1998-12-31", "1999-12-31"], seq=0.1 * i * (1 + i % 3))
            for i in range(1, 13)
        ]
    )
    links = [link(f"{i:02d}", i) for i in range(1, 13)] + [link("01", 12, "LD")]
    crsp_me = ff.calculate_market_equity(crsp)
    linked = ff.merge_CRSP_and_Compustat(
        ff.get_june_market_equity(crsp_me),
        ff.calc_book_equity_and_years_in_compustat(comp),
        pd.DataFrame(links),
        crsp,
    )
    held = ff.hold_portfolios(ff.assign_size_and_bm_portfolios(linked, crsp_me), crsp)
    july = held[held["jdate"] == pd.Timestamp("2000-06-30") + MonthEnd(1)]
    assert sorted(july["permno"]) == list(range(1, 13))
    big = july[july["szport"] == "B"]
    assert sorted(big["permno"]) == list(range(7, 13))
    expected = sum(0.01 * i * i for i in range(7, 13)) / sum(range(7, 13))
    assert np.average(big["mthret"], weights=big["wt"]) == pytest.approx(expected)


## The basic rules: signs, breakpoints, weights, filters


def test_preferred_stock_order_and_negative_book_equity():
    day = ["1990-12-31"]
    comp = pd.concat(
        [
            funda("1", day, seq=10.0, pstkrv=1.0, pstkl=2.0, pstk=3.0),
            funda("2", day, seq=10.0, pstkl=2.0, pstk=3.0),
            funda("3", day, seq=10.0, pstk=3.0),
            funda("4", day, seq=10.0),
            funda("5", day, seq=-1.0),
        ]
    )
    be = ff.calc_book_equity_and_years_in_compustat(comp)["be"]
    assert be.tolist()[:4] == [9.0, 8.0, 7.0, 10.0]
    assert np.isnan(be.iloc[4])


@pytest.mark.parametrize(
    "change",
    [
        {"issuertype": "REIT"},
        {"usincflg": "N"},
        {"sharetype": "AD"},
        {"securitytype": "FUND"},
        {"conditionaltype": "NW"},
        {"tradingstatusflg": "H"},
    ],
)
def test_universe_leaves_out(change):
    crsp = stock(1, 1, "2000-01-31", "2000-01-31", **change)
    assert not ff.is_common_stock_on_exchanges(crsp).any()


def test_link_must_be_valid_in_june():
    crsp = stock(11, 1, "1999-12-31", "2000-06-30")
    june = june_table(crsp)
    comp = ff.calc_book_equity_and_years_in_compustat(
        funda("001", ["1998-12-31", "1999-12-31"])
    )
    ended = dict(link("001", 11), linkenddt=pd.Timestamp("2000-05-31"))
    not_begun = dict(link("001", 11), linkdt=pd.Timestamp("2000-07-31"))
    assert ff.merge_CRSP_and_Compustat(june, comp, pd.DataFrame([ended]), crsp).empty
    assert ff.merge_CRSP_and_Compustat(june, comp, pd.DataFrame([not_begun]), crsp).empty


def test_breakpoints_buckets_and_two_year_rule():
    # Ten NYSE firms, then Nasdaq firms that would move every breakpoint
    n = 10
    june = pd.DataFrame(
        {
            "permno": range(1, 2 * n + 2),
            "jdate": pd.Timestamp("2000-06-30"),
            "primaryexch": ["N"] * n + ["Q"] * n + ["N"],
            "me": [float(i) for i in range(1, n + 1)] + [0.5] * n + [5.0],
            "beme": [i / 10 for i in range(1, n + 1)] + [5.0] * n + [0.5],
            "count": [1] * (2 * n) + [0],  # the last firm is new on Compustat
        }
    )
    crsp_me = june[june["count"] == 1]
    ports = ff.assign_size_and_bm_portfolios(june, crsp_me).set_index("permno")
    assert 2 * n + 1 not in ports.index
    assert ports.loc[range(1, n + 1), "szport"].tolist() == ["S"] * 5 + ["B"] * 5
    # The 30th and 70th percentiles of 0.1, 0.2, ..., 1.0 are 0.37 and 0.73
    expected = ["L"] * 3 + ["ME"] * 4 + ["H"] * 3
    assert ports.loc[range(1, n + 1), "bmport"].tolist() == expected
    assert (ports.loc[range(n + 1, 2 * n + 1), "bmport"] == "H").all()

    ff5 = ff.sort_into_25_portfolios(june, crsp_me).set_index("permno")
    assert 2 * n + 1 not in ff5.index
    quintiles = [1, 1, 2, 2, 3, 3, 4, 4, 5, 5]
    assert ff5.loc[range(1, n + 1), "sz5"].tolist() == quintiles
    assert ff5.loc[range(1, n + 1), "bm5"].tolist() == quintiles


def test_weights_grow_with_the_return_without_dividends():
    crsp = stock(1, 1, "2000-06-30", "2000-12-31", ret={"2000-07": 0.10})
    crsp["mthretx"] = 0.0
    held = ff.hold_portfolios(june_portfolio([(1, 100.0)]), crsp)
    assert (held["wt"] == 100.0).all()


def test_portfolio_return_is_value_weighted():
    group = pd.DataFrame({"ret": [0.10, 0.20], "wt": [3.0, 1.0]})
    assert ff.wavg(group, "ret", "wt") == pytest.approx(0.125)


def test_smb_and_hml_formulas():
    returns = {"SL": 1.0, "SME": 2.0, "SH": 6.0, "BL": 0.5, "BME": 0.7, "BH": 0.9}
    vwret = pd.DataFrame(
        {
            "jdate": pd.Timestamp("2000-07-31"),
            "sbport": list(returns),
            "vwret": list(returns.values()),
        }
    )
    vwret_n = vwret.rename(columns={"vwret": "n_firms"}).assign(n_firms=1)
    factors, _ = ff.create_factors_from_portfolios(vwret, vwret_n)
    # SMB = (1 + 2 + 6) / 3 - (0.5 + 0.7 + 0.9) / 3; HML = (6 + 0.9) / 2 - (1 + 0.5) / 2
    assert factors["SMB"].iloc[0] == pytest.approx(2.3)
    assert factors["HML"].iloc[0] == pytest.approx(2.7)
