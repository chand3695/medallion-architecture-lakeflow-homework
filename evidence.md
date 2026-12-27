# Evidence from the real run

Run on 2026-12-27, Databricks serverless compute. Everything below is output of that run or of queries on its tables, except the parts labeled **inline check**. Account names and links are left out.

## Run settings

| Setting | Value |
| --- | --- |
| Entry point | bundle job `pipeline` (`bronze` → `silver` → `gold`), then job `replay` |
| catalog / schema / prefix | `workspace` / `default` / `hw1` |
| symbols | `AAPL, MSFT, NVDA` |
| start / end (exclusive) | `2025-01-01` / `2026-12-25` |
| `inject_bad_bar` | `no` for this run; a separate `demo` run below uses `yes` (the storage-lab widget was not carried over) |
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

### Warm-up rows emit nothing

MSFT, from a query on `hw1_silver` joined to `hw1_gold_crossovers`. An empty cell means no value.

| Session no. | Date | SMA50 | SMA200 | Signal |
| ---: | --- | ---: | ---: | --- |
| 1 | 2025-01-02 | | | |
| 49 | 2025-03-14 | | | |
| 50 | 2025-03-17 | 411.8000 | | |
| 199 | 2025-10-17 | 512.1302 | | |
| 200 | 2025-10-20 | 512.0252 | 456.4109 | |
| 201 | 2025-10-21 | 511.9430 | 456.9063 | |

Session 200 has both averages but no earlier pair to compare with. Session 201 is the first that could signal.

### Staying on the same side emits nothing

MSFT around its golden cross:

| Session no. | Date | SMA50 | SMA200 | Signal |
| ---: | --- | ---: | ---: | --- |
| 415 | 2026-08-28 | 430.6526 | 431.1756 | |
| 416 | 2026-08-31 | 433.2104 | 431.1687 | golden_cross |
| 417 | 2026-09-01 | 435.8840 | 431.1181 | |
| 418 | 2026-09-02 | 438.3416 | 431.0857 | |
| 419 | 2026-09-03 | 441.2348 | 431.0854 | |

SMA50 stays above SMA200 after the cross, and no further event appears.

## Replay of the same batch

No Yahoo call was made. Row counts and row hashes before and after:

| Table | Rows before | Rows after | Row hash before | Row hash after |
| --- | ---: | ---: | --- | --- |
| Silver | 1491 | 1491 | `-268964906825314057981` | `-268964906825314057981` |
| Quarantine (this batch) | 0 | 0 | empty | empty |
| Gold monthly | 72 | 72 | `5190664002730360226` | `5190664002730360226` |
| Gold crossovers | 3 | 3 | `-7786178017409789215` | `-7786178017409789215` |

The hash is the sum of `xxhash64` over every row, with decimals rounded to 6 places.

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

## Demo run: a bad row, live

A separate run under prefix `demo` (Bronze, then Silver with `inject_bad_bar=yes`) adds one test row with volume `-1` to the downloaded data. It leaves the `hw1` tables alone.

| Check | Result |
| --- | --- |
| `demo_quarantine` | 1 row: `__DQ_TEST__`, 2025-01-02, volume -1.0, `invalid_ohlcv` |
| `demo_silver` | 1491 rows, none of them the test symbol |
| Direct write of a negative volume into `demo_silver` | rejected by the `valid_ohlcv` constraint |

## Printed check results

Copied from the notebook cells of the runs.

```text
# Bronze (the Refused lines come from the limiter check, with a fake clock)
Refused: Hourly budget of 2 calls is spent; next slot in 3598s.
Refused: Cooling down for another 1800s.
Limiter checks passed.
batch_id: 6a1c1f81adcc17fa4a962d0a5a09d5bc0ddb1c7c20766e6a32ade2ff6691a1b8
SAME RESULT in SQL and Python: saved pages (3 rows)

# Silver
SAME RESULT in SQL and Python: unpacked daily rows (1491 rows)
SAME RESULT in SQL and Python: accepted rows (DQX vs SQL) (1491 rows)
SAME RESULT in SQL and Python: rejected rows (DQX vs SQL) (0 rows)
zero_volume warnings for this batch: 0
quarantined rows by reason: none
Inline checks passed (practice data, not live data).

# Gold
SAME RESULT in SQL and Python: monthly summary (72 rows)
SAME RESULT in SQL and Python: crossover events (3 rows)
Spark and pandas agree on both averages for AAPL.
Inline checks passed (practice data, not live data): [(201, 'golden_cross'), (243, 'death_cross')]

# Silver, demo run
SAME RESULT in SQL and Python: rejected rows (DQX vs SQL) (1 rows)
Delta rejected the direct write: valid_ohlcv
quarantined rows by reason: {'invalid_ohlcv': 1}
```

## Check it yourself

```sql
-- Bronze: one batch, one page per symbol
SELECT batch_id, count(*), count(DISTINCT symbol) FROM workspace.default.hw1_bronze GROUP BY batch_id;

-- Silver: bars per symbol, and no duplicate keys
SELECT symbol, count(*), min(bar_date), max(bar_date) FROM workspace.default.hw1_silver GROUP BY symbol;
SELECT source, symbol, bar_interval, bar_date FROM workspace.default.hw1_silver
GROUP BY ALL HAVING count(*) > 1;

-- Quarantine counts for the batch
SELECT reject_reason, count(*) FROM workspace.default.hw1_quarantine
WHERE batch_id = '6a1c1f81adcc17fa4a962d0a5a09d5bc0ddb1c7c20766e6a32ade2ff6691a1b8' GROUP BY reject_reason;

-- Gold monthly against Silver
SELECT observed_sessions, total_volume FROM workspace.default.hw1_gold_monthly
WHERE symbol = 'AAPL' AND bar_month = DATE '2025-10-01';
SELECT count(*), sum(volume) FROM workspace.default.hw1_silver
WHERE symbol = 'AAPL' AND trunc(bar_date, 'MONTH') = DATE '2025-10-01';

-- Crossover events
SELECT * FROM workspace.default.hw1_gold_crossovers ORDER BY symbol, bar_date;
```

## Not covered

- Real Yahoo data triggered no rejection and no zero-volume warning. Rejections are shown by the inline checks and the injected test row; the weekend, fractional-volume and zero-volume rules only by inline checks.
- Tickers other than the three defaults were not run.

## Screenshots

Account details are cropped out.

### The job: three tasks, run in order

![Job run graph with bronze, silver and gold all succeeded](images/01-job-graph.png)

### Silver notebook: banner, rules and flow

![Silver banner, rule table and flow diagram](images/02-silver-diagram.png)

### Silver: DQX and SQL give the same rows

![Matching accepted and rejected rows, with no rejects](images/03-silver-checks.png)

### Gold: crossover events with previous and current averages

![Three crossover events](images/04-crossovers.png)

### Demo run: the injected bad row in quarantine

![One quarantined row with reason invalid_ohlcv](images/05-quarantine.png)
