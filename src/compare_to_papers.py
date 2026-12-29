"""
Our numbers next to the published ones: Tables 1 and 2 of Fama and French (1993), and
the factors of Ken French's library.

Writes four small tables to _output/:

- ff1993_table1.csv: Panels 1-4 of Table 1, the 25 size and BE/ME portfolios
- ff1993_table2_portfolios.csv: mean and volatility of their monthly excess returns
- ff1993_table2_factors.csv: the same for RM-RF, SMB and HML
- library_comparison.csv: correlation and gap to French's SMB and HML, by period
"""

import numpy as np
import pandas as pd

import calc_Fama_French_1993 as ff
import chartbook
import pull_CRSP_Compustat

BASE_DIR = chartbook.env.get_project_root()
DATA_DIR = BASE_DIR / "_data"
OUTPUT_DIR = BASE_DIR / "_output"

SIZES = ["Small", "2", "3", "4", "Big"]
VALUES = ["Low", "2", "3", "4", "High"]

# Table 1: averages over the portfolios formed in 1963-1991
TABLE1 = {
    "size": [
        [20.6, 20.8, 20.2, 19.4, 15.1],
        [89.7, 89.3, 89.3, 89.9, 88.5],
        [209.3, 211.9, 210.8, 214.8, 210.7],
        [535.1, 537.4, 545.4, 551.6, 538.7],
        [3583.7, 2885.8, 2819.5, 2700.5, 2337.9],
    ],
    "beme": [
        [0.30, 0.62, 0.84, 1.09, 1.80],
        [0.31, 0.60, 0.83, 1.09, 1.71],
        [0.31, 0.60, 0.84, 1.08, 1.66],
        [0.31, 0.61, 0.84, 1.09, 1.67],
        [0.29, 0.59, 0.83, 1.08, 1.56],
    ],
    "pct_mktval": [
        [0.69, 0.49, 0.46, 0.48, 0.64],
        [0.92, 0.71, 0.65, 0.61, 0.55],
        [1.78, 1.36, 1.26, 1.14, 0.82],
        [3.95, 3.01, 2.71, 2.41, 1.50],
        [30.13, 15.87, 12.85, 10.44, 4.61],
    ],
    "n_firms": [
        [428.0, 276.6, 263.8, 291.5, 512.7],
        [121.6, 94.0, 86.7, 79.8, 71.3],
        [102.7, 78.3, 73.0, 64.5, 45.9],
        [90.1, 68.9, 60.7, 53.1, 33.4],
        [93.6, 63.7, 52.7, 44.0, 23.6],
    ],
}

# Table 2: percent a month, July 1963 to December 1991, 342 months
SAMPLE = slice("1963-07", "1991-12")
TABLE2_MEAN = [
    [0.39, 0.70, 0.79, 0.88, 1.01],
    [0.44, 0.71, 0.85, 0.84, 1.02],
    [0.43, 0.66, 0.68, 0.81, 0.97],
    [0.48, 0.35, 0.57, 0.77, 1.05],
    [0.40, 0.36, 0.32, 0.56, 0.59],
]
TABLE2_STD = [
    [7.76, 6.84, 6.29, 5.99, 6.27],
    [7.28, 6.42, 5.85, 5.33, 6.06],
    [6.71, 5.71, 5.27, 4.92, 5.69],
    [5.97, 5.44, 5.03, 4.95, 5.75],
    [4.95, 4.70, 4.38, 4.27, 4.85],
]
TABLE2_FACTORS = pd.DataFrame(
    {"mean": [0.43, 0.27, 0.40], "std": [4.54, 2.89, 2.54]},
    index=["RM-RF", "SMB", "HML"],
)

PERIODS = {
    "Full overlap, from July 1961": ("1961-07", None),
    "July 1963 - June 1967": ("1963-07", "1967-06"),
    "July 1963 - December 1991, the paper": ("1963-07", "1991-12"),
    "From January 1970": ("1970-01", None),
    "From July 2010": ("2010-07", None),
}


def grid(values):
    """A 5 x 5 table of the paper, small to big and low to high BE/ME."""
    return pd.DataFrame(np.array(values), index=SIZES, columns=VALUES)


def load_library(data_dir=DATA_DIR):
    """French's factors, from WRDS, as decimals by calendar month end."""
    return pull_CRSP_Compustat.load_Fama_French_factors(data_dir).set_index("date")


def load_factors(data_dir=DATA_DIR):
    """Our SMB and HML, as decimals by calendar month end."""
    return pd.read_parquet(data_dir / "FF_1993_factors.parquet").set_index("date")


def market_return(crsp):
    """Value-weighted return of the stock universe, by month.

    Weights are market equity at the end of the previous month.
    """
    df = ff.subset_CRSP_eligible_for_returns(crsp)
    last = crsp[["permno", "jdate"]].assign(me=crsp["mthprc"] * crsp["shrout"])
    last = last[ff.is_common_stock_on_exchanges(crsp)]
    last["jdate"] = last["jdate"] + pd.offsets.MonthEnd(1)
    df = df.merge(last, on=["permno", "jdate"])
    df = df[df["mthret"].notna() & df["me"].notna()]
    total = df.assign(gain=df["mthret"] * df["me"]).groupby("jdate")[["gain", "me"]].sum()
    return total["gain"] / total["me"]


def returns_of_25_portfolios(ff5, crsp):
    """Value-weighted monthly returns, one column per (size, BE/ME) quintile."""
    held = ff.hold_portfolios(ff5.assign(szport=ff5["sz5"], bmport=ff5["bm5"]), crsp)
    held["gain"] = held["mthret"] * held["wt"]
    total = held.groupby(["jdate", "szport", "bmport"])[["gain", "wt"]].sum()
    return (total["gain"] / total["wt"]).unstack(["szport", "bmport"]).sort_index(axis=1)


def table2_portfolios(returns, rf):
    """Mean and volatility of the 25 excess returns in the paper's sample, in percent."""
    excess = 100 * returns.sub(rf, axis=0).loc[SAMPLE]
    return (
        grid(excess.mean().to_numpy().reshape(5, 5)),
        grid(excess.std().to_numpy().reshape(5, 5)),
    )


def table2_factors(factors, market, rf):
    """Mean and volatility of the three factors in the paper's sample, in percent."""
    x = factors[["SMB", "HML"]].assign(**{"RM-RF": market - rf}).loc[SAMPLE] * 100
    return x.agg(["mean", "std"]).T.loc[TABLE2_FACTORS.index]


def library_comparison(factors, library):
    """Correlation, and mean absolute gap in percent a month, by period."""
    both = factors.join(library[["smb", "hml"]], how="inner")
    rows = {}
    for name, (start, end) in PERIODS.items():
        x = both.loc[start:end]
        rows[name] = {
            "SMB correlation": x["SMB"].corr(x["smb"]),
            "SMB gap": 100 * (x["SMB"] - x["smb"]).abs().mean(),
            "HML correlation": x["HML"].corr(x["hml"]),
            "HML gap": 100 * (x["HML"] - x["hml"]).abs().mean(),
        }
    return pd.DataFrame(rows).T


def side_by_side(ours, paper):
    """Long table with one row per statistic and portfolio."""
    parts = [
        pd.DataFrame({"ours": ours[k].stack(), "paper": grid(paper[k]).stack()})
        for k in paper
    ]
    return pd.concat(parts, keys=list(paper), names=["statistic", "size", "beme"])


if __name__ == "__main__":
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    crsp = pull_CRSP_Compustat.load_CRSP_stock_ciz(DATA_DIR)
    library, factors = load_library(), load_factors()
    ff5 = ff.build_25_size_beme_portfolios(DATA_DIR)

    panels = ff.calc_table1_panels(ff5, start_year=1963, end_year=1991)
    table1 = side_by_side(panels, TABLE1)
    table1.to_csv(OUTPUT_DIR / "ff1993_table1.csv", float_format="%.3f")

    mean, std = table2_portfolios(returns_of_25_portfolios(ff5, crsp), library["rf"])
    table2 = side_by_side(
        {"mean": mean, "std": std}, {"mean": TABLE2_MEAN, "std": TABLE2_STD}
    )
    table2.to_csv(OUTPUT_DIR / "ff1993_table2_portfolios.csv", float_format="%.3f")

    ours = table2_factors(factors, market_return(crsp), library["rf"])
    ours = ours.join(TABLE2_FACTORS, rsuffix="_paper")
    ours.to_csv(OUTPUT_DIR / "ff1993_table2_factors.csv", float_format="%.3f")

    comparison = library_comparison(factors, library)
    comparison.to_csv(OUTPUT_DIR / "library_comparison.csv", float_format="%.4f")

    gap = (table1["ours"] / table1["paper"] - 1).abs().groupby("statistic").agg(["mean", "max"])
    print("Table 1, relative gap to the paper", gap.round(3), sep="\n")
    print("\nTable 2, portfolios", (table2["ours"] - table2["paper"]).abs().groupby("statistic").agg(["mean", "max"]).round(3), sep="\n")  # fmt: skip
    print("\nTable 2, factors", ours.round(3), "\nFrench's library", comparison.round(4), sep="\n")
