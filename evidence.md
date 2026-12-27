# Evidence from the real run

Run on 2026-12-27, Databricks serverless compute. Everything below is output of that run or of queries on its tables, except the parts labeled **inline check**. Account names and links are left out.

## Run settings

| Setting | Value |
| --- | --- |
| Entry point | bundle job `pipeline` (`bronze` → `silver` → `gold`), then job `replay` |
| catalog / schema / prefix | `workspace` / `default` / `hw1` |
| symbols | `AAPL, MSFT, NVDA` |
| start / end (exclusive) | `2025-01-01` / `2026-12-25` |
| `inject_bad_bar` | `no` (the storage-lab widget was not carried over) |
| batch_id | `6a1c1f81adcc17fa4a962d0a5a09d5bc0ddb1c7c20766e6a32ade2ff6691a1b8` |

Both jobs ended `TERMINATED SUCCESS`.

## Bronze wrote the batch, Silver processed the same batch

- Bronze output: that `batch_id`, 497 days per symbol.
- Table `hw1_bronze`: 3 rows, 3 symbols, all with that `batch_id`.
- Silver output: the same `batch_id`, received from the job.
- Table `hw1_api_calls`: 3 calls, one per symbol.

## Silver

| Symbol | Accepted bars | First date | Last date |
| --- | ---: | --- | --- |
| AAPL | 497 | 2025-01-02 | 2026-12-24 |
| MSFT | 497 | 2025-01-02 | 2026-12-24 |
| NVDA | 497 | 2025-01-02 | 2026-12-24 |

Sample rows (date, symbol, volume):

| Date | AAPL | MSFT | NVDA |
| --- | ---: | ---: | ---: |
| 2026-12-24 | 12,929,900 | 7,264,200 | 116,821,500 |
| 2026-12-23 | 24,436,300 | 12,493,000 | 200,314,100 |

Quarantine for this batch: **no rejected rows**. `zero_volume` warnings: **0**.

## Gold monthly matches Silver

| AAPL, 2025-10 | Sessions | Total volume |
| --- | ---: | ---: |
| `hw1_gold_monthly` | 23 | 1,097,142,200 |
| sum of `hw1_silver` rows | 23 | 1,097,142,200 |

## Crossovers

`hw1_gold_crossovers` has 3 rows. The averages before and after come from a separate SQL query on `hw1_silver`, which found the same three events.

| Symbol | Date | Previous SMA50 / SMA200 | Current SMA50 / SMA200 | Signal |
| --- | --- | --- | --- | --- |
| MSFT | 2026-01-21 | 483.7818 / 482.6206 | 482.7220 / 482.9756 | death_cross |
| MSFT | 2026-08-31 | 430.6526 / 431.1756 | 433.2104 / 431.1687 | golden_cross |
| NVDA | 2026-11-27 | 203.6544 / 202.8741 | 202.2774 / 202.6763 | death_cross |

- Warm-up: the first 200 bars of each symbol (600 rows) emit nothing, because a previous full SMA200 does not exist yet.
- Sessions on the same side emit nothing: only 3 events in 1,491 bars.
- AAPL had no cross in this period.
- Spark and pandas computed the same SMA values for the sampled symbol.

## Replay of the same batch

No Yahoo call was made. Row counts and row hashes before and after:

| Table | Before | After | Hash |
| --- | ---: | ---: | --- |
| Silver | 1491 | 1491 | identical |
| Quarantine (this batch) | 0 | 0 | both empty |
| Gold monthly | 72 | 72 | identical |
| Gold crossovers | 3 | 3 | identical |

Duplicate bar keys in Silver after replay: **0**.

## Inline checks (practice data, never saved)

These run inside the notebooks on every job run, using the same functions as the live data. All passed.

| Notebook | Input | Result |
| --- | --- | --- |
| Silver | Saturday AAPL, volume 10.5 | only `weekend_session` |
| Silver | Monday AAPL, volume 10.5 | `fractional_volume` |
| Silver | AAPL, volume 0 | accepted, counted as 1 warning |
| Silver | AAPL, volume 1200.0 | accepted |
| Silver | negative volume; missing volume | `invalid_ohlcv` |
| Silver | date outside the request | `invalid_session_date` |
| Silver | two versions of one MSFT day | both `conflicting_bar_key` |
| Silver | Saturday `BTC-USD` | accepted (weekend rule covers three stocks) |
| Gold | flat, jump, collapse price series | one golden cross at bar 201, later one death cross; none in warm-up or on the same side |
| Gold | one zero-volume day | 1 session, 0 volume |
| Bronze | limiter with a fake clock | pause, hourly budget and cooldown behave as designed |

## Not covered

- The live data exercised no rejection rule and no zero-volume warning; only the inline checks do.
- The constraint demo (`inject_bad_bar=yes`) was not run.
- Tickers other than the three defaults were not run.
