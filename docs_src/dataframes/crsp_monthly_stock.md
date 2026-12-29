The monthly stock file of CRSP, from WRDS: returns, prices and shares outstanding, December 1925 to December 2025. It has every security in CRSP, with no filter, and CRSP's values are unchanged. Use it to choose your own universe.

## Columns

One row is one security in one month.

| Column | Description |
|---|---|
| `permno` | Permanent number of the security |
| `permco` | Permanent number of the company. A company with several share classes has several `permno` |
| `mthcaldt` | Last trading day of the month |
| `jdate` | Last calendar day of the month, added by us |
| `mthret` | Return over the month with dividends, as a decimal |
| `mthretx` | The same without dividends |
| `mthprc` | Price at the end of the month, in USD, not adjusted for splits |
| `shrout` | Shares outstanding, in thousands, not adjusted for splits |
| `securitytype` | `EQTY` (equity), `FUND` (ETFs and closed-end funds) or `DERV` |
| `securitysubtype` | `COM` (common stock), `ETF`, `CEF` (closed-end fund) or `ATR` |
| `sharetype` | `NS` for ordinary shares, `AD` for ADRs, `SB` for shares of beneficial interest, `UG` for units, `CE` for certificates |
| `issuertype` | `CORP` or `ACOR` for companies, `REIT` for real estate investment trusts |
| `usincflg` | `Y` if the issuer is incorporated in the US |
| `primaryexch` | Exchange: `N` NYSE, `A` AMEX, `Q` NASDAQ, `R` NYSE Arca, `B` Cboe BZX, `I` IEX, `X` none |
| `conditionaltype` | `RW` for regular trading |
| `tradingstatusflg` | `A` for active, `H` halted, `S` suspended, `X` not trading |

## Before you use it

- **Filter it first.** The file has ETFs, funds, ADRs and REITs. For US common stocks, keep `EQTY`, `COM`, `NS` and `Y`, and the exchanges `N`, `A` and `Q`.
- **The descriptions are those at the end of the month.** A filter on them drops the month in which a stock leaves the exchange, and its return. `ftsfr_CRSP_monthly_stock_ret` keeps that month.
- **Delisting returns are in the returns** where CRSP has them. The price of that month is the last one before the delisting, so it does not match the return.

## How it is built

**Data.** We take 15 columns of the CRSP monthly file, in its current format (CIZ), and add the calendar month end. Nothing is left out or filled in.

**Return.** CRSP compounds the daily returns of the month. With $P_d$ the closing price on day $d$, adjusted for splits, and $D_d$ the dividend:

$$
1 + \text{mthret} = \prod_{d \in \text{month}} \frac{P_d + D_d}{P_{d-1}}
$$

The return without dividends leaves out $D_d$. In the month of a delisting, both have one more factor, for the change from the last price on the exchange to what a shareholder gets afterwards.

**Market value.** In thousands of USD:

$$
\text{ME} = \text{mthprc} \times \text{shrout}
$$

For the value of a company, add up its share classes, which have the same `permco`.

The [replication notes](../replication_notes.md) say how this file is used to rebuild the factors of Fama and French (1993).
