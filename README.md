# CRSP and Compustat

Monthly returns of US common stocks, from January 1926 to December 2025, and a replication of the SMB and HML factors of Fama and French (1993).

**Replication.** It replicates the SMB and HML factors and Panels 1-4 of Table 1 in Fama and French (1993): the correlations with Ken French's own factors are 0.998 and 0.994, and the cells of the table are within 3% to 6% of the published ones on average (see the [replication notes](docs_src/replication_notes.md#comparison-with-ken-frenchs-library)).

## What you get

| File in `_data/` | Content |
|---|---|
| `ftsfr_CRSP_monthly_stock_ret.parquet` | Return of each of 26,904 stocks, with dividends |
| `ftsfr_CRSP_monthly_stock_retx.parquet` | The same without dividends |
| `FF_1993_factors.parquet` | Replicated SMB and HML, from July 1961 |

The two `ftsfr_` files have the columns `unique_id` (PERMNO), `ds` (date) and `y` (return, as a decimal).

## Quickstart

You need [uv](https://docs.astral.sh/uv/getting-started/installation/) and a WRDS account with CRSP and Compustat. Keep your WRDS password in `~/.pgpass`.

```bash
uv tool install chartbook-cli  # once, for every project
git clone https://github.com/ftsfr/wrds_crsp_compustat.git
cd wrds_crsp_compustat
cp .env.example .env
```

Set `WRDS_USERNAME` in `.env`, then pull the data and build everything:

```bash
uv run doit
```

The files are written to `_data/`, and a site with charts and documentation to `docs/index.html`.

### Check that your data match ours

To match the data used on the current version of the FTSFR website, run:

```bash
uv run chartbook lock --check
```

It compares your files with the hashes in `chartbook.lock`. They match if every line has a ✓: `exact match`, or
`rows match through <date>` if your pull has newer rows. A ✗ names the dates that differ, for example because the source
has revised its data.

## Before you use the data

- **`ds` is the last trading day of the month.** The factor file uses the calendar month end, so match the two by year and month.
- **The universe is common stocks on NYSE, AMEX and NASDAQ,** without REITs, ADRs and units.
- **Delisting returns are included** where CRSP has them. Missing ones are not filled in.
- **Months without a return are not in the file.** The first return after a gap covers that month only.
- **The factors fit least well in 1963-1967,** when the portfolios hold fewer firms.

## Method

The stock files are CRSP's returns for the universe above. The factors follow the rules of Fama and French (1993): six value-weighted portfolios, formed each June on size and book-to-market.

## Data sources

- **WRDS:** CRSP monthly stocks, Compustat annual fundamentals and the link table. The data are licensed and may not be redistributed.

## References

- Fama, E., and K. French (1993). "Common Risk Factors in the Returns on Stocks and Bonds." *Journal of Financial Economics* 33(1), 3-56.

## More

- [Documentation of each file](docs_src/dataframes/): what it holds and how it is computed
- [Replication notes](docs_src/replication_notes.md): the method in detail, comparisons with the papers, and limits of the data
- [Changelog](CHANGELOG.md): changes to the data
