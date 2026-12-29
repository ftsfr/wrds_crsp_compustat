Monthly returns, without dividends, of US common stocks on NYSE, AMEX and NASDAQ, January 1926 to December 2025. The returns are CRSP's own, from WRDS. We choose the stocks and the months. The rows are the same as in `ftsfr_CRSP_monthly_stock_ret`.

## Columns

One row is one stock in one month.

| Column | Description |
|---|---|
| `unique_id` | CRSP PERMNO, the permanent number of the stock |
| `ds` | Last trading day of the month, not always the calendar month end |
| `y` | Return over the month without dividends, as a decimal |

## Before you use it

- **This is not what an investor earns.** Use `ftsfr_CRSP_monthly_stock_ret` for that.
- **Delisting returns are included** where CRSP has them. Missing ones are not filled in (Shumway 1997 proposes -30%).
- **Months without a return are not in the file.** The first return after a gap covers that month only, so compounding across a gap misses the change in between.
- **The first return of a new stock covers part of a month,** from its first closing price to the end of the month.

## How it is built

**Data.** The CRSP monthly stock file, in its current format (CIZ).

**Filters.** We keep common stocks of companies incorporated in the US that trade normally on NYSE, AMEX or NASDAQ. This leaves out foreign companies, ADRs, REITs, funds, units, and stocks that are halted or suspended. A stock also keeps the month in which it leaves this group.

**Return.** CRSP measures the change in price over the month. With $P_t$ the price at the end of month $t$, adjusted for splits:

$$
y_t = \frac{P_t}{P_{t-1}} - 1
$$

The return with dividends, $y^{\text{total}}_t$, is higher in months with an ordinary dividend and the same in all others. The gap between the two is the dividend yield of the month:

$$
\text{yield}_t = y^{\text{total}}_t - y_t
$$

**Delisting.** In the month in which a stock is delisted, the return also has the change from the last price on the exchange to what a shareholder gets afterwards. The formula with prices alone does not hold in that month.

The documentation of `ftsfr_CRSP_monthly_stock_ret` has more on the filters and on delistings, and the [replication notes](../replication_notes.md) have the limits of the data.

## Reference

Shumway, T. (1997). "The Delisting Bias in CRSP Data." *Journal of Finance* 52(1), 327-340.
