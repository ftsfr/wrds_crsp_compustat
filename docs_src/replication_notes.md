# Replication notes: CRSP and Compustat

The method in detail, comparisons with the papers, and limits of the data. For how to get the data, see the [README](../README.md).

## The Stock Return Files

- **Universe**: U.S. common stocks on NYSE, AMEX and NASDAQ, with regular-way trading and active status. This equals share codes 10 and 11 and exchange codes 1, 2 and 3 in the old CRSP format. REITs, ADRs and units are not included.
- **Timing**: A stock belongs to a month if it is in the universe at the end of the month, or if it was in the universe at the end of the previous month and has a return. The second part keeps the return of the month in which a stock is suspended or leaves the exchange.
- **Date**: `ds` is the last trading day of the month, which is not always the calendar month end. The factor files use the calendar month end, so match them by year and month.
- **Delisting returns**: CRSP includes them in this format. CRSP does not fill in missing ones (Shumway 1997 proposes -30%), and neither do we.
- **Gaps**: Months without a return are not in the file. In the current CRSP format, the first return after a gap covers that month only. Compounding across a gap misses the change in between.
- **First month**: The first return of a stock runs from its first closing price to the end of that month. For Facebook in May 2012, it starts at the close of the first trading day and not at the offer price.
- **Price in the month of a delisting**: `mthprc` is the last price on the exchange, while the return also has the delisting return. The two match in only a quarter of these months, and in 99.9% of all others.

## Fama-French Factor Construction

The rules are those of Fama and French (1993, pp. 8-9):

- **SMB** (Small Minus Big) and **HML** (High Minus Low) come from six value-weighted portfolios, formed each June on size and BE/ME and held from July to June.
- **Size** is split at the median June market equity of all NYSE common stocks in CRSP, with or without Compustat data. **BE/ME** is split at the 30th and 70th percentiles of NYSE stocks with positive book equity.
- **Book equity** is stockholders' equity plus deferred taxes and investment tax credit, minus preferred stock (redemption, liquidation or par value, in that order). It is for the last fiscal year ending in calendar year t-1, and is divided by market equity at the end of December of t-1.
- **Firms** need a price in December and June, positive book equity, and two years on Compustat.
- **Share classes**: Market equity is summed over a firm's common share classes. The largest class in June represents the firm for the next twelve months. Its weight is June market equity times its return without dividends since June. Book equity comes from the Compustat firm linked to that class, or to another class of the firm if that one has no link.

### Where we deviate, and why

- **Blank check companies are left out from 2003 on.** These companies (SPACs) hold only cash and look for a business to buy. CRSP has them in the common stock universe, with SIC code 6799. The paper is older than SPACs and does not mention them, but it does keep out other firms that are not operating companies. In June 2022 they are 141 of 1,400 NYSE stocks, all small, and with them the NYSE median of market equity is 19% below the one on Ken French's website. Without them it is 1% below, and the number of NYSE stocks is 1,259 against his 1,242. The [stock return files](#the-stock-return-files) keep them.
- **Deferred taxes are not added for fiscal years ending in 1993 or later.** Ken French's library stopped adding them in August 2016, because of accounting rule FASB 109. The paper's sample ends in 1991, so it does not cover this case. The year is the constant `FASB109_FIRST_YEAR`.
- **The two-year rule** is in the paper but not in the current descriptions of French's library. We keep it.

Not replicated: the one-month bill rate, the two bond factors, the regressions, and Panels 5-6 of Table 1. The market factor is not in our files, but the tests check that our stocks earn it.

### Comparison with Ken French's library

Monthly returns through December 2025, on the data pulled on December 23, 2026. MAD is the mean absolute difference, in percent per month.

| Period | SMB correlation | SMB MAD | HML correlation | HML MAD |
|---|---|---|---|---|
| Full overlap, from July 1961 | 0.998 | 0.122 | 0.994 | 0.190 |
| July 1963 - June 1967 | 0.987 | 0.355 | 0.913 | 0.577 |
| July 1963 - December 1991, the paper | 0.997 | 0.151 | 0.989 | 0.255 |
| From January 1970 | 0.999 | 0.085 | 0.997 | 0.137 |
| From July 2010 | 0.9995 | 0.056 | 0.9995 | 0.075 |

**The fit is weakest in 1963-1967, because his library has more firms.** It adds book equity collected from Moody's manuals, which we do not have. In July 1963 his six portfolios hold 1,492 firms and ours 935. From 1975 on the numbers are within 10%. The two-year rule matters less: without it, the correlation of HML for these years would be 0.925.

**The market.** Weighted by value, the stocks in our return file earn the same as French's market (RM-RF plus the bill rate): the average gap is 0.009 percentage points a month since 1926, and the largest is 0.21. The gap is widest in 2021, when we have SPACs and he does not.

### Comparison with Table 1 of the paper

Mean absolute deviation of the 25 cells from the published values, 1963-1991.

| Panel | Deviation |
|---|---|
| Firm size | 6.1% |
| BE/ME | 6.4% |
| Percent of market value | 4.7% |
| Number of firms | 2.9% |

### Comparison with Table 2 of the paper

Monthly returns in percent, July 1963 to December 1991 (342 months).

| | Mean, here | Mean, paper | Volatility, here | Volatility, paper |
|---|---|---|---|---|
| RM-RF | 0.41 | 0.43 | 4.59 | 4.54 |
| SMB | 0.29 | 0.27 | 2.88 | 2.89 |
| HML | 0.36 | 0.40 | 2.54 | 2.54 |

The gaps in the means are less than a third of their standard errors. The mean excess returns of the 25 size and BE/ME portfolios:

| Here (paper) | Low | 2 | 3 | 4 | High |
|---|---|---|---|---|---|
| Small | 0.29 (0.39) | 0.68 (0.70) | 0.76 (0.79) | 0.88 (0.88) | 0.99 (1.01) |
| 2 | 0.49 (0.44) | 0.70 (0.71) | 0.85 (0.85) | 0.86 (0.84) | 1.03 (1.02) |
| 3 | 0.44 (0.43) | 0.69 (0.66) | 0.68 (0.68) | 0.84 (0.81) | 0.97 (0.97) |
| 4 | 0.51 (0.48) | 0.34 (0.35) | 0.60 (0.57) | 0.78 (0.77) | 0.93 (1.05) |
| Big | 0.37 (0.40) | 0.35 (0.36) | 0.31 (0.32) | 0.52 (0.56) | 0.45 (0.59) |

On average a mean is 0.03 away from the paper, and at most 0.14 (big value, where few firms count). The volatilities are within 0.11. `compare_to_papers.py` writes all numbers to `_output/`.

## Known Limits

**SPACs are in the stock return files.** In 2022 they were up to 11% of the stocks, though less than 1% of the value. To leave them out, use the SIC code in `CRSP_MSF_INDEX_INPUTS.parquet`, as `drop_blank_check_companies` does.

**Missing book equity in the 1960s.** Compustat has no `seq` for many firms of that time. As in French's library, we then use common equity plus the par value of preferred stock (`ceq + pstk`), or else total assets minus total liabilities (`at - lt`). About 4% of the firms of fiscal years 1962 to 1967 have none of the three and are left out.

## Papers

### Primary Paper

- **Fama and French (1993)** - "Common risk factors in the returns on stocks and bonds"
  - Journal of Financial Economics 33 (1993): 3-56
  - Foundational paper for SMB and HML factor construction

### Findings of the paper

Replicated here, in the sign of the average factor returns:

- Small stocks have higher average returns than large stocks
- High book-to-market stocks have higher average returns than low book-to-market stocks

Not tested here:

- The three-factor model explains most cross-sectional variation in stock returns

## Tests

`uv run pytest` checks three things, in about a minute. Tests that need the licensed data are skipped if the files in `_data/` are missing.

- **The rules** (`test_fama_french_rules.py`): each rule on small made-up data with known answers.
- **The input** (`test_inputs.py`): units, dates, possible returns, returns against prices, the number and the value of stocks over time, known events, book equity from two annual reports, and the links.
- **The output** (`test_outputs.py`): Tables 1 and 2 of the paper, French's factors, and the return of the market. Three tests compare with files from French's website, which `uv run doit pull_ken_french` pulls. Without them they are skipped.
