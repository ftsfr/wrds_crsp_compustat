Monthly returns, with dividends, of US common stocks on NYSE, AMEX and NASDAQ, January 1926 to December 2025. The returns are CRSP's own, from WRDS. We choose the stocks and the months.

## Columns

One row is one stock in one month.

| Column | Description |
|---|---|
| `unique_id` | CRSP PERMNO, the permanent number of the stock |
| `ds` | Last trading day of the month, not always the calendar month end |
| `y` | Return over the month with dividends, as a decimal. Not in excess of the risk-free rate |

## Before you use it

- **Delisting returns are included** where CRSP has them. Missing ones are not filled in (Shumway 1997 proposes -30%).
- **Months without a return are not in the file.** The first return after a gap covers that month only, so compounding across a gap misses the change in between.
- **The first return of a new stock covers part of a month,** from its first closing price to the end of the month.
- **Blank check companies (SPACs) are in the file.** In 2022 they were up to 11% of the stocks, but less than 1% of the value.

## How it is built

**Data.** The CRSP monthly stock file, in its current format (CIZ).

**Filters.** We keep common stocks of companies incorporated in the US that trade normally on NYSE, AMEX or NASDAQ. This leaves out:

- foreign companies and ADRs
- REITs, closed-end funds and ETFs
- units, certificates and shares of beneficial interest
- stocks that are halted, suspended or trade elsewhere

In the old CRSP format, this is share codes 10 and 11 and exchange codes 1, 2 and 3.

**Timing.** CRSP describes a stock as of the end of the month. A filter on that alone would drop the month in which a stock is suspended or leaves its exchange, and those returns are often bad. So we also keep a month if the stock passed the filters at the end of the month before.

**Return.** CRSP compounds the daily returns of the month. With $P_d$ the closing price on day $d$, adjusted for splits, and $D_d$ the dividend:

$$
1 + y = \prod_{d \in \text{month}} \frac{P_d + D_d}{P_{d-1}}
$$

**Delisting.** In the month in which a stock is delisted, CRSP adds one more factor, $1 + R^{\text{delist}}$. It compares what a shareholder gets after the delisting, such as a merger payment or a price in another market, with the last price on the exchange.

`ftsfr_CRSP_monthly_stock_retx` has the same rows without dividends.

## How close it is to the source

Weighted by value, these stocks earn the same as Ken French's market return: the average gap is 0.009 percentage points a month since 1926. See the [replication notes](../replication_notes.md).

## Reference

Shumway, T. (1997). "The Delisting Bias in CRSP Data." *Journal of Finance* 52(1), 327-340.
