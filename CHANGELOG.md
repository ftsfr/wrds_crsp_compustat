# Changelog

## December 2026

`CRSP_stock_ciz.parquet` no longer has the column `__index_level_0__`, which held row numbers left over from
the download. The rows and their order are the same, and no other file changed.

### What was wrong

| Problem | Effect |
|---|---|
| The size median used only NYSE firms with Compustat data | SMB moved by 0.82 percentage points a month on average in 1963-1967, and by 0.10 after |
| Book equity came from `seq` alone, which Compustat does not have for 65% of the firms in fiscal year 1962 and 12% in 1970. Corrected on December 23, 2026 | The portfolios of July 1963 held 170 firms, and now hold 935. For July 1963 to June 1967 the correlation with French's HML goes from 0.715 to 0.913 |
| Deferred taxes were still added after 1992 | Most of the gap to French's HML, up to 3.4 percentage points in one month (February 2000) |
| Firms with two fiscal year ends in a year, or two Compustat links, were counted twice (796 firm-years) | Up to 0.8 percentage points in a month |
| A firm was lost if its largest share class changed between December and June (103 firm-years that now have a portfolio, among them Alphabet in 2014 and 2023) | Up to 0.3 percentage points in a month |
| The share class was chosen again every month, and a held stock's return was dropped in the month it left the exchange | Up to 0.3 percentage points in a month |
| Firms without a December price went to the high BE/ME group (116 firm-years), and missing returns counted as zero | Up to 0.1 percentage points in a month |
| The stock return files left out the month in which a stock left the universe, for example Washington Mutual in September 2008 (-96%) | 1,626 returns added, with a mean of -3.3%. The files grow from 3,855,182 to 3,856,808 rows |
| `market_cap` in `CRSP_MSF_INDEX_INPUTS.parquet` multiplied price by shares after adjusting each with a different factor. No dataset or chart uses it. Corrected on December 23, 2026; the file now runs to the last month in CRSP instead of December 2023 | The total over all stocks was 73% to 99.8% of the correct value, depending on the month |
| BE/ME in Table 1 was an average of firm ratios, not summed book equity over summed market equity | See the table above |
| One test compared our small neutral portfolio with French's big one, and the reverse | The test had loose limits and could not notice |
| The factor file began with twelve empty months, and the plots stopped in June 2022 | |

### Effect on the comparison with Ken French's library

Monthly returns through December 2025. MAD is the mean absolute difference, in percent per month. "Before" is the code before December 2026, on the data pulled in February 2026. "Now" is the present code, on the data pulled on December 23, 2026. Our series begins in July 1961, but the table starts in July 1962, so that both rows cover the same months.

| Period | | SMB correlation | SMB MAD | HML correlation | HML MAD |
|---|---|---|---|---|---|
| Full overlap, from July 1962 | Before | 0.987 | 0.277 | 0.977 | 0.432 |
| | Now | 0.997 | 0.146 | 0.993 | 0.221 |
| From January 1970 | Before | 0.996 | 0.203 | 0.984 | 0.380 |
| | Now | 0.998 | 0.121 | 0.996 | 0.183 |
| July 1963 - June 1967 | Before | 0.943 | 0.760 | 0.794 | 0.930 |
| | Now | 0.987 | 0.355 | 0.913 | 0.577 |

The fit is weakest in 1963-1967. The portfolios hold fewer firms in those years. We have not found out what else differs.

### Effect on the comparison with Table 1 of the paper

Mean absolute deviation of the 25 cells from the published values, 1963-1991.

| Panel | Before | Now |
|---|---|---|
| Firm size | 19.7% | 6.1% |
| BE/ME | 6.3% | 6.4% |
| Percent of market value | 12.9% | 4.7% |
| Number of firms | 7.9% | 2.8% |

The book equity added on December 23, 2026 (below) brings the number of firms and their size closer to the paper. It moves BE/ME and the shares of market value about one point further away. We keep it because it is the rule of French's library.
