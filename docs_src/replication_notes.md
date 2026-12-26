# Replication notes: CRSP and Compustat

The method in detail, comparisons with the papers, and limits of the data. For how to get the data, see the [README](../README.md).

## The Stock Return Files

- **Universe**: U.S. common stocks on NYSE, AMEX and NASDAQ, with regular-way trading and active status. This equals share codes 10 and 11 and exchange codes 1, 2 and 3 in the old CRSP format. REITs, ADRs and units are not included.
- **Timing**: A stock belongs to a month if it is in the universe at the end of the month, or if it was in the universe at the end of the previous month and has a return. The second part keeps the return of the month in which a stock is suspended or leaves the exchange.
- **Date**: `ds` is the last trading day of the month, which is not always the calendar month end. The factor files use the calendar month end, so match them by year and month.
- **Delisting returns**: CRSP includes them in this format. CRSP does not fill in missing ones (Shumway 1997 proposes -30%), and neither do we.
- **Gaps**: Months without a return are not in the file. In the current CRSP format, the first return after a gap covers that month only. Compounding across a gap misses the change in between.

## Fama-French Factor Construction

The rules are those of Fama and French (1993, pp. 8-9):

- **SMB** (Small Minus Big) and **HML** (High Minus Low) come from six value-weighted portfolios, formed each June on size and BE/ME and held from July to June.
- **Size** is split at the median June market equity of all NYSE common stocks in CRSP, with or without Compustat data. **BE/ME** is split at the 30th and 70th percentiles of NYSE stocks with positive book equity.
- **Book equity** is stockholders' equity plus deferred taxes and investment tax credit, minus preferred stock (redemption, liquidation or par value, in that order). It is for the last fiscal year ending in calendar year t-1, and is divided by market equity at the end of December of t-1.
- **Firms** need a price in December and June, positive book equity, and two years on Compustat.
- **Share classes**: Market equity is summed over a firm's common share classes. The largest class in June represents the firm for the next twelve months. Its weight is June market equity times its return without dividends since June.

Departures and choices:

- **Deferred taxes are not added for fiscal years ending in 1993 or later.** Ken French's library stopped adding them in August 2016, because of accounting rule FASB 109. The paper's sample ends in 1991, so it does not cover this case. The year is the constant `FASB109_FIRST_YEAR`.
- **The two-year rule** is in the paper but not in the current descriptions of French's library. We keep it.

Not replicated: the market factor, the one-month bill rate, the two bond factors, the regressions, and Panels 5-6 of Table 1.

### Comparison with Ken French's library

Monthly returns through December 2025, on the data pulled on December 23, 2026. MAD is the mean absolute difference, in percent per month.

| Period | SMB correlation | SMB MAD | HML correlation | HML MAD |
|---|---|---|---|---|
| Full overlap, from July 1962 | 0.997 | 0.146 | 0.993 | 0.221 |
| From January 1970 | 0.998 | 0.121 | 0.996 | 0.183 |
| July 1963 - June 1967 | 0.987 | 0.355 | 0.913 | 0.577 |

The fit is weakest in 1963-1967. The portfolios hold fewer firms in those years. We have not found out what else differs.

### Comparison with Table 1 of the paper

Mean absolute deviation of the 25 cells from the published values, 1963-1991.

| Panel | Deviation |
|---|---|
| Firm size | 6.1% |
| BE/ME | 6.4% |
| Percent of market value | 4.7% |
| Number of firms | 2.8% |

## Known Limits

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

`src/test_fama_french_rules.py` checks each rule on small made-up data. It needs no licensed data. `src/test_calc_Fama_French_1993.py` needs the pulled data, and two of its tests download files from Ken French's website.
