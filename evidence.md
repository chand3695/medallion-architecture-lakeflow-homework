# Evidence from the real run

Run on 2026-12-27, Databricks serverless compute. Everything below is output of these runs or of queries on their tables, except the parts labeled **inline check**. Account names and links are left out.

## At a glance

| Assignment asks for | Result | Where |
| --- | --- | --- |
| One entry point, three stages in order | job `pipeline` succeeded | [Run settings](#run-settings), [screenshot](#pipeline-run-hw2-all-three-tasks-succeed) |
| Silver processes Bronze's `batch_id` | same ID in both outputs | [Job output](#job-output) |
| Downstream stops when upstream fails | Silver and Gold `UPSTREAM_FAILED` | [Failed run](#a-failed-bronze-stops-the-pipeline), [screenshot](#failed-run-silver-and-gold-never-start) |
| Accepted bars, quarantine, warning count | 497 bars per ticker, 0 rejects, 0 warnings | [Silver](#silver) |
| Gold monthly equals Silver | 23 sessions, same volume; all 1,491 bars covered | [Gold monthly](#gold-monthly-matches-silver) |
| Crossovers with previous and current averages | 3 events | [Crossovers](#crossovers) |
| Replay changes nothing | same row counts and hashes | [Replay](#replay-of-the-same-batch) |
| Rules the live data did not trigger | all pass | [Inline checks](#inline-checks-practice-data-never-saved) |

Every table check below is in [checks.sql](checks.sql), numbered as cited here (Q1 to Q12).

## Run settings

| Setting | Value |
| --- | --- |
| Entry point | bundle job `pipeline` (`bronze` → `silver` → `gold`), then job `replay` |
| catalog / schema / prefix | `workspace` / `default` / `hw2` (a new prefix, no earlier tables) |
| symbols | `AAPL, MSFT, NVDA` |
| start / end (exclusive) | `2025-01-01` / `2026-12-25` |
| `inject_bad_bar` | `no`; a separate demo run below uses `yes` |
| `run_storage_lab` | not carried over from the lab |
| batch_id | `6a1c1f81adcc17fa4a962d0a5a09d5bc0ddb1c7c20766e6a32ade2ff6691a1b8` |

```bash
databricks bundle deploy -p free
databricks bundle run pipeline -p free
databricks bundle run replay -p free --params batch_id=6a1c1f81adcc17fa4a962d0a5a09d5bc0ddb1c7c20766e6a32ade2ff6691a1b8
```

## Job output

Each notebook's exit value, as the job printed it. All tasks ended `SUCCESS`.

```text
bronze: {"batch_id": "6a1c1f81adcc17fa4a962d0a5a09d5bc0ddb1c7c20766e6a32ade2ff6691a1b8", "symbols": ["AAPL", "MSFT", "NVDA"], "start": "2025-01-01", "end_exclusive": "2026-12-25", "catalog": "workspace", "schema": "default", "prefix": "hw2", "days_per_symbol": {"AAPL": 497, "MSFT": 497, "NVDA": 497}}

silver: {"batch_id": "6a1c1f81adcc17fa4a962d0a5a09d5bc0ddb1c7c20766e6a32ade2ff6691a1b8", "accepted_per_symbol": {"AAPL": 497, "MSFT": 497, "NVDA": 497}, "quarantined_by_reason": {}, "zero_volume_warnings": 0, "tickers_without_accepted_rows": [], "inline_checks": "passed", "constraint_demo": "not run"}

gold: {"silver": {"rows": 1491, "hash": "-268964906825314057981"}, "quarantine_this_batch": {"rows": 0, "hash": "None"}, "gold_monthly": {"rows": 72, "hash": "5190664002730360226"}, "gold_crossovers": {"rows": 3, "hash": "-7786178017409789215"}, "silver_duplicate_keys": 0, "events": ["MSFT 2026-01-21 death_cross", "MSFT 2026-08-31 golden_cross", "NVDA 2026-11-27 death_cross"], "reconciliation": {"symbol": "AAPL", "month": "2025-10-01", "gold_sessions": 23, "silver_rows": 23, "gold_volume": 1097142200.0, "silver_volume": 1097142200.0}, "inline_checks": "passed"}
```

## A failed Bronze stops the pipeline

The same job, started with `end` before `start`. It fails before calling Yahoo or writing a table.

```bash
databricks bundle run pipeline -p free --notebook-params start=2026-12-25,end=2025-01-01
```

| Task | Result |
| --- | --- |
| `bronze` | `FAILED`: `ValueError: Require start < end <= today in New York. The end date is exclusive.` |
| `silver` | `UPSTREAM_FAILED` (never ran) |
| `gold` | `UPSTREAM_FAILED` (never ran) |

## Bronze wrote the batch, Silver processed the same batch

- `hw2_bronze`: 3 pages, 3 symbols, all with the `batch_id` above (Q1).
- Silver received that ID from the job (see the output above).
- `hw2_api_calls`: 3 Yahoo calls, one per symbol (Q2).

Query results, read from the published tables on 2026-12-28:

```text
Q1   batch_id                                                          pages  symbols
     6a1c1f81adcc17fa4a962d0a5a09d5bc0ddb1c7c20766e6a32ade2ff6691a1b8      3        3
Q2   event  rows
     call      3
Q5   (no rows: no duplicate bar keys)
Q6   (no rows: no rejects)
Q12  warm_up_events
                  0
```

## Silver

Accepted bars in `hw2_silver` (Q3):

| Symbol | Accepted bars | First date | Last date |
| --- | ---: | --- | --- |
| AAPL | 497 | 2025-01-02 | 2026-12-24 |
| MSFT | 497 | 2025-01-02 | 2026-12-24 |
| NVDA | 497 | 2025-01-02 | 2026-12-24 |

Sample dates and volumes (Q4):

| Date | AAPL | MSFT | NVDA |
| --- | ---: | ---: | ---: |
| 2026-12-24 | 12,929,900 | 7,264,200 | 116,821,500 |
| 2026-12-23 | 24,436,300 | 12,493,000 | 200,314,100 |

- Duplicate bar keys: none (Q5).
- Quarantine for this batch: **no rejected rows** (Q6).
- `zero_volume` warnings: **0**.
- Tickers with no accepted rows: none.

## Gold monthly matches Silver

AAPL, October 2025 (Q7):

| Source | Sessions | Total volume |
| --- | ---: | ---: |
| `hw2_gold_monthly` | 23 | 1,097,142,200 |
| sum of `hw2_silver` rows | 23 | 1,097,142,200 |

Across all months and tickers, `observed_sessions` adds up to 1,491, the number of Silver rows (Q8). The Gold notebook stops the job if it does not.

## Crossovers

`hw2_gold_crossovers` has 3 rows (Q9). The previous and current averages are recomputed from `hw2_silver` with separate SQL (Q10).

| Symbol | Date | Session no. | Previous SMA50 / SMA200 | Current SMA50 / SMA200 | Signal |
| --- | --- | ---: | --- | --- | --- |
| MSFT | 2026-01-21 | 263 | 483.7818 / 482.6206 | 482.7220 / 482.9756 | death_cross |
| MSFT | 2026-08-31 | 416 | 430.6526 / 431.1756 | 433.2104 / 431.1687 | golden_cross |
| NVDA | 2026-11-27 | 478 | 203.6544 / 202.8741 | 202.2774 / 202.6763 | death_cross |

- AAPL had no cross in this period.
- pandas computed the same SMA values as Spark for all three tickers.

### Warm-up rows emit nothing

No series has an event in its first 200 sessions (Q12: 0). MSFT in detail (Q11); an empty cell means no value.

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

MSFT around its golden cross (Q11):

| Session no. | Date | SMA50 | SMA200 | Signal |
| ---: | --- | ---: | ---: | --- |
| 415 | 2026-08-28 | 430.6526 | 431.1756 | |
| 416 | 2026-08-31 | 433.2104 | 431.1687 | golden_cross |
| 417 | 2026-09-01 | 435.8840 | 431.1181 | |
| 418 | 2026-09-02 | 438.3416 | 431.0857 | |
| 419 | 2026-09-03 | 441.2348 | 431.0854 | |

SMA50 stays above SMA200 after the cross, and no further event appears.

## Replay of the same batch

The `replay` job ran Silver and Gold again on the saved `batch_id`, with no Yahoo call.

| Table | Rows before | Rows after | Row hash before | Row hash after |
| --- | ---: | ---: | --- | --- |
| Silver | 1491 | 1491 | `-268964906825314057981` | `-268964906825314057981` |
| Quarantine (this batch) | 0 | 0 | empty | empty |
| Gold monthly | 72 | 72 | `5190664002730360226` | `5190664002730360226` |
| Gold crossovers | 3 | 3 | `-7786178017409789215` | `-7786178017409789215` |

The hash is the sum of `xxhash64` over every row, with decimals rounded to 6 places. Duplicate bar keys in Silver after replay: **0**.

## Inline checks (practice data, never saved)

These run inside the notebooks on every job run, using the same functions as the live data. All passed.

| Notebook | Input | Result |
| --- | --- | --- |
| Silver | Saturday AAPL, volume 10.5 | only `weekend_session` |
| Silver | Monday AAPL, volume 10.5 | `fractional_volume` |
| Silver | AAPL, volume 0 | accepted, counted as 1 warning |
| Silver → Gold rollup | that accepted zero-volume row | 1 session, volume 0.0 |
| Silver | AAPL, volume 1200.0 | accepted |
| Silver | negative volume; missing volume | `invalid_ohlcv` |
| Silver | date outside the request | `invalid_session_date` |
| Silver | two versions of one MSFT day | both `conflicting_bar_key` |
| Silver | Saturday `BTC-USD` | accepted (weekend rule covers three stocks) |
| Gold | flat, jump, collapse price series | golden cross at bar 201, death cross at bar 243; none in warm-up or on the same side |
| Gold | averages exactly equal on bar 202, after being above | no event on bar 202; death cross on bar 203 |
| Gold | averages exactly equal on bar 202, after being below | no event on bar 202; golden cross on bar 203 |
| Bronze | limiter with a fake clock | pause, hourly budget and cooldown behave as designed |

## Demo run: a bad row, live

The same pipeline under prefix `hw2demo`, with one test row of volume `-1` added to the downloaded data. It leaves the `hw2` tables alone.

```bash
databricks bundle run pipeline -p free --notebook-params prefix=hw2demo,inject_bad_bar=yes
```

| Check | Result |
| --- | --- |
| `hw2demo_quarantine` | 1 row: `__DQ_TEST__`, 2025-01-02, volume -1.0, `invalid_ohlcv` |
| `hw2demo_silver` | 1491 rows, none of them the test symbol |
| Direct write of a negative volume into `hw2demo_silver` | rejected by the `valid_ohlcv` constraint |
| Gold monthly and crossover hashes | identical to the clean run, so the rejected row did not reach Gold |

## Printed check results

Lines printed by the notebook cells of these runs.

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
tickers in this batch with no accepted rows: none
Accepted zero-volume bar in the rollup: 1 session, volume 0.0
Inline checks passed (practice data, not live data).

# Gold
SAME RESULT in SQL and Python: monthly summary (72 rows)
Gold monthly covers all 1491 Silver bars.
SAME RESULT in SQL and Python: crossover events (3 rows)
Spark and pandas agree on both averages for AAPL.
Spark and pandas agree on both averages for MSFT.
Spark and pandas agree on both averages for NVDA.
up, level, down: [(201, 'golden_cross'), (203, 'death_cross')], bar 202 is level and silent
down, level, up: [(201, 'death_cross'), (203, 'golden_cross')], bar 202 is level and silent
Inline checks passed (practice data, not live data): [(201, 'golden_cross'), (243, 'death_cross')]

# Silver, demo run
SAME RESULT in SQL and Python: rejected rows (DQX vs SQL) (1 rows)
Delta rejected the direct write: valid_ohlcv
quarantined rows by reason: {'invalid_ohlcv': 1}
```

## Not covered

- Real Yahoo data triggered no rejection and no zero-volume warning. Rejections are shown by the inline checks and the injected test row; the weekend, fractional-volume and zero-volume rules only by inline checks.
- Tickers other than the three defaults were not run.

## Screenshots

Account details are cropped out. Each caption says which run it shows.

### Pipeline run (`hw2`): all three tasks succeed

The run reported above: `bronze`, `silver` and `gold` ran in order.

![Job run graph with bronze, silver and gold all succeeded](images/01-job-graph.png)

### Failed run: Silver and Gold never start

The run started with `end` before `start`. Bronze was attempted twice and failed; the other tasks were skipped.

![Bronze failed, silver and gold marked upstream failed](images/06-failed-run.png)

### Demo run (`hw2demo`): Silver report and practice checks

The one quarantined row is the injected bad row. Below the report are the practice rows with their reasons, and the accepted zero-volume row in the rollup.

![Silver report showing one rejected row, and the practice row results](images/03-silver-checks.png)

### Demo run (`hw2demo`): the injected bad row in quarantine

![One quarantined row with reason invalid_ohlcv](images/05-quarantine.png)

### Earlier run of the same batch (prefix `hw1`)

The Silver notebook's rules and flow, and the crossover events. The events match the current run.

![Silver banner, rule table and flow diagram](images/02-silver-diagram.png)

![Three crossover events](images/04-crossovers.png)
