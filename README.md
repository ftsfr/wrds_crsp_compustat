# WRDS CRSP/Compustat Pipeline

This pipeline downloads and processes CRSP stock returns and Compustat fundamentals from WRDS, and replicates two of the factors of Fama and French (1993), SMB and HML, and Panels 1-4 of their Table 1.

## Data Source

- CRSP Monthly Stock File (via WRDS)
- Compustat Fundamentals Annual (via WRDS)
- CRSP-Compustat Link Table (via WRDS)

## Outputs

- `ftsfr_CRSP_monthly_stock_ret.parquet`: Monthly stock returns (including dividends and delisting returns)
- `ftsfr_CRSP_monthly_stock_retx.parquet`: Monthly stock returns (excluding dividends)
- `FF_1993_factors.parquet`: Replicated SMB and HML factors (decimal returns, dated at the calendar month end)
- `FF_1993_nfirms.parquet`, `FF_1993_vwret.parquet`, `FF_1993_vwret_n.parquet`: Firm counts, and the returns and firm counts of the six portfolios
- `FF_1993_Comparison.png`: Comparison plot with Ken French Data Library

## Usage

1. Install [uv](https://docs.astral.sh/uv/getting-started/installation/). On the first run it installs Python and every
   package, at the versions in `uv.lock`

2. Set up credentials:
   ```bash
   cp .env.example .env
   # Edit .env with your WRDS username
   ```

3. Run the pipeline:
   ```bash
   uv run doit
   ```

4. View the generated documentation in `docs/index.html`

## Data Coverage

- Stock returns: January 1926 - present
- SMB and HML: July 1962 - present. Before July 1967 the sample is thin (see "Known limits")
- Frequency: Monthly
- Granularity: Individual stocks

The data come from CRSP and Compustat through WRDS. They are licensed and may not be redistributed.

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

Monthly returns through December 2025. MAD is the mean absolute difference, in percent per month. "Before" is the code before December 2026, run on the same data. The table uses the data pulled in February 2026. With the data pulled on 2026-12-22, the "Now" values differ by at most 0.002 in the correlations and 0.009 in MAD, because CRSP and Compustat revise their records.

| Period | | SMB correlation | SMB MAD | HML correlation | HML MAD |
|---|---|---|---|---|---|
| Full overlap, from July 1962 | Before | 0.987 | 0.277 | 0.977 | 0.432 |
| | Now | 0.988 | 0.205 | 0.982 | 0.283 |
| From January 1970 | Before | 0.996 | 0.203 | 0.984 | 0.380 |
| | Now | 0.998 | 0.121 | 0.996 | 0.185 |
| July 1963 - June 1967 | Before | 0.943 | 0.760 | 0.794 | 0.930 |
| | Now | 0.957 | 0.758 | 0.713 | 1.048 |

HML is further from French in 1963-1967 than before. The change that does this is the size median over all NYSE stocks: on its own it moves the correlation from 0.794 to 0.709. The likely reason is the missing book equity in those years (see "Known limits"). It leaves very few small firms: in July 1963 the small portfolios with low and middle BE/ME hold 7 and 8 firms. When we remove book equity from 1968-1988 in the same pattern, the same loss appears; with the full data of those years, the all-NYSE median is the closer one. The rules were chosen because the paper or the library states them, not for their fit.

### Comparison with Table 1 of the paper

Mean absolute deviation of the 25 cells from the published values, 1963-1991.

| Panel | Before | Now |
|---|---|---|
| Firm size | 19.7% | 6.7% |
| BE/ME | 6.3% | 5.5% |
| Percent of market value | 12.9% | 3.3% |
| Number of firms | 7.9% | 5.6% |

### What was wrong before December 2026

| Problem | Effect |
|---|---|
| The size median used only NYSE firms with Compustat data | SMB moved by 0.82 percentage points a month on average in 1963-1967, and by 0.10 after |
| Deferred taxes were still added after 1992 | Most of the gap to French's HML, up to 3.4 percentage points in one month (February 2000) |
| Firms with two fiscal year ends in a year, or two Compustat links, were counted twice (796 firm-years) | Up to 0.8 percentage points in a month |
| A firm was lost if its largest share class changed between December and June (103 firm-years that now have a portfolio, among them Alphabet in 2014 and 2023) | Up to 0.3 percentage points in a month |
| The share class was chosen again every month, and a held stock's return was dropped in the month it left the exchange | Up to 0.3 percentage points in a month |
| Firms without a December price went to the high BE/ME group (116 firm-years), and missing returns counted as zero | Up to 0.1 percentage points in a month |
| The stock return files left out the month in which a stock left the universe, for example Washington Mutual in September 2008 (-96%) | 1,626 returns added, with a mean of -3.3%. The files grow from 3,855,182 to 3,856,808 rows |
| BE/ME in Table 1 was an average of firm ratios, not summed book equity over summed market equity | See the table above |
| One test compared our small neutral portfolio with French's big one, and the reverse | The test had loose limits and could not notice |
| The factor file began with twelve empty months, and the plots stopped in June 2022 | |

## Known Limits

**Missing book equity before 1967.** Compustat has no `seq` for many firms in the early 1960s. In June 1963 it is missing for 809 of 993 linked firms, and in June 1967 for 360 of 1,567. French's library then uses common equity plus the par value of preferred stock, or else total assets minus total liabilities. We do not pull those two items yet, so these firms are left out, and the portfolios of July 1963 hold only 170 firms.

The calculation already has this fallback. It switches on once the columns `ceq` and `lt` exist. To add them, which requires a new WRDS pull:

1. In `src/pull_CRSP_Compustat.py`, function `pull_compustat`, change the line `pstkrv, seq, pstk` to `pstkrv, seq, pstk, ceq, lt`. Add both to `description_compustat`: `"ceq": "Common/Ordinary Equity - Total"` and `"lt": "Liabilities - Total"`.
2. Run `doit`. Any change to this file makes `doit` pull all of its four tables again.
3. Update the comparison tables above and the limits in `src/test_calc_Fama_French_1993.py`.

**Market capitalization in `CRSP_MSF_INDEX_INPUTS.parquet`.** The column `market_cap` is wrong, and no dataset or chart in this repository uses it. It multiplies price by shares after adjusting each with a different factor, and these factors are not always equal. The total over all stocks is 73% to 99.8% of the correct value, depending on the month. The file also stops in December 2023. To correct it, which also requires a new pull, in `src/pull_CRSP_stock.py`:

1. Replace `df["market_cap"] = df["adj_prc"] * df["adj_shrout"]` with `df["market_cap"] = df["prc"].abs() * df["shrout"]`.
2. Move `END_DATE` from `2024-01-01` to the end of the data wanted.
3. Run `doit`.

## Academic References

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

### Validation

`src/test_fama_french_rules.py` checks each rule on small made-up data. It needs no licensed data. `src/test_calc_Fama_French_1993.py` needs the pulled data, and two of its tests download files from Ken French's website.
