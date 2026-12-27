# Spark Homework 1: Data quality for Yahoo Finance bars

## Submission: start here

| Graded item | Points | Code | Proof |
| --- | ---: | --- | --- |
| Silver checks and routing | 30 | [02_silver.py](02_silver.py) | [Silver](evidence.md#silver), [inline checks](evidence.md#inline-checks-practice-data-never-saved), [bad row demo](evidence.md#demo-run-a-bad-row-live) |
| End-to-end pipeline and lab behavior | 25 | [databricks.yml](databricks.yml), [01_bronze.py](01_bronze.py) | [job output](evidence.md#job-output), [failed run stops downstream](evidence.md#a-failed-bronze-stops-the-pipeline) |
| Gold crossover calculation and publication | 15 | [03_gold.py](03_gold.py) | [crossovers](evidence.md#crossovers) |
| Run evidence and replay | 20 | [checks.sql](checks.sql) | [replay](evidence.md#replay-of-the-same-batch), [all evidence](evidence.md) |
| Lake flow diagram | 10 | | [lake-flow.md](lake-flow.md) |

**Setup and launch:** [GUIDE.md, How to run it](GUIDE.md#how-to-run-it). The assignment text follows.

## What you’ll build

Starting with [Spark Lab 1](https://github.com/EcZachly/medallion-architecture-lab), you’ll turn three notebooks into one Databricks pipeline that takes raw Yahoo Finance data and produces monthly stock summaries and daily crossover signals.

- **Bronze** downloads and saves daily stock bars for AAPL, MSFT, and NVDA. It passes the batch ID to Silver so Silver knows which download to process.
- **Silver** checks whether each bar is fit to use. It sends weekend bars and bars with fractional volume to quarantine, but keeps otherwise valid bars with zero volume and reports a warning count.
- **Gold** uses only the accepted bars. It keeps the monthly summary and adds two signals based on closing prices: a [golden cross](https://www.investopedia.com/terms/g/goldencross.asp) when the 50-session simple moving average crosses above the 200-session average, and a [death cross](https://www.investopedia.com/terms/d/deathcross.asp) when it crosses below.

Run all three stages from one entry point. Use the published tables to show what went through the pipeline, replay the same batch to check that the results stay the same, and draw a diagram showing where accepted and rejected rows go. If the live run doesn’t cover every quality rule or signal, use inline Spark checks to demonstrate the missing cases.

## 1. Wire the pipeline

Provide one runnable entry point: a Databricks job definition with task dependencies or a driver notebook. It must run all three stages in order, use the same `catalog`, `schema`, and `prefix` throughout, and pass the `batch_id` produced by Bronze to Silver automatically. A list of notebooks to run by hand does not meet this requirement. Downstream stages should not run if an upstream stage fails.

| Stage | Required behavior |
| --- | --- |
| Bronze (`01_bronze.py`) | Fetch daily bars from Yahoo Finance, write the raw snapshots to `<prefix>_bronze`, and expose the resulting `batch_id` to the pipeline. |
| Silver (`02_silver.py`) | Read that Bronze batch, validate the bars, write rejects to `<prefix>_quarantine`, and merge accepted daily bars into `<prefix>_silver`. |
| Gold (`03_gold.py`) | Read the published Silver table and write the monthly rollup to `<prefix>_gold_monthly` and the daily crossover events to `<prefix>_gold_crossovers`. Quarantine does not feed either output. |

You may reuse the lab's Bronze ingestion and monthly aggregation. Extend Gold to publish the crossover events, and submit all three notebooks and their local dependencies, including `fetch_yahoo.py` if you use it.

## 2. Extend Silver

The bar key is `(source, symbol, bar_interval, bar_date)`.

| New rule | What to check | What to do |
| --- | --- | --- |
| Weekend bar | An otherwise valid Yahoo `1d` bar for `AAPL`, `MSFT`, or `NVDA` falls on a Saturday or Sunday. | Quarantine it as `weekend_session`. No holiday or missing-session check is required. |
| Fractional volume | A Yahoo `1d` bar has nonnegative, finite `volume` with a fractional part. Zero and whole-valued doubles such as `1200.0` pass. | Quarantine it as `fractional_volume`. Do not round it into a valid value. |
| Zero volume | An accepted Yahoo `1d` bar has `volume = 0`. | Keep it in Silver and count it as a session in Gold. Report a `zero_volume` warning count for the selected batch, even when the count is zero. |

Use Spark DataFrame operations or Spark SQL. Preserve the lab's exact-duplicate collapse, baseline row checks and rejection reasons, conflict handling, Delta constraints, merge key, and per-batch quarantine replacement. Apply the baseline row checks first, then the weekend check, then the fractional-volume check. Detect conflicts among the remaining bars. Assign one reason per rejected row and count warnings only after conflict handling.

## 3. Extend Gold

Keep the monthly rollup. Calculate crossovers separately from the accepted daily Silver bars, using Spark DataFrame operations or Spark SQL.

- Partition by `(source, symbol, bar_interval)` and order by `bar_date`. Compute `sma_50` and `sma_200` as the arithmetic means of `close` over the last 50 and 200 accepted daily bars, including the current bar. These are observed sessions, not calendar days. Do not fill in missing dates or use a partial window.
- Compare each session with the previous observed session in the same series. Emit `golden_cross` when the previous `sma_50` was at or below the previous `sma_200` and the current `sma_50` is strictly above the current `sma_200`. Emit `death_cross` when the previous `sma_50` was at or above the previous `sma_200` and the current `sma_50` is strictly below the current `sma_200`.
- Require both averages to be available on both sessions. The 200th bar is the first with a full `sma_200`; the 201st is the first that can signal. Equality on the current session does not signal, and staying strictly on the same side does not create another event.
- Publish one row per event in the Delta table `<prefix>_gold_crossovers`, with `source`, `symbol`, `bar_interval`, `bar_date`, `sma_50`, `sma_200`, and `signal_type`. Publish the table even if it is empty, and make reruns produce the same rows when Silver is unchanged.

## 4. Run and verify

Use a fresh prefix in a writable Unity Catalog schema. Run the pipeline entry point with Yahoo Finance data for `AAPL`, `MSFT`, and `NVDA`. Choose a date range long enough to yield at least 201 accepted daily bars per ticker; the lab's default 90-day range is too short. Record the `symbols`, `start`, and exclusive `end` you used, along with the `catalog`, `schema`, `prefix`, Bronze `batch_id`, and any other run parameters. If you retain the lab's `inject_bad_bar` and `run_storage_lab` widgets, set both to `no` for this run.

- Show that Bronze wrote snapshots for the batch and that Silver processed that same `batch_id`. From the published Silver table, show the accepted daily bar count per ticker and sample dates and volumes. Show the quarantine counts by reason for the batch (or that it has no rejects) and the warning count.
- Pick one ticker and month. Compare the published Gold `observed_sessions` and `total_volume` with the count and sum of the corresponding published Silver rows.
- Query the published crossover table and show the events or an empty result. For each signal type, show a reproducible example with the previous and current SMA values. Also show that warm-up rows and consecutive sessions strictly on the same side do not emit events. If the live run does not cover a case, exercise the same Gold calculation with inline Spark data, separate from the live tables.
- Replay Silver with the saved `batch_id` and rerun Gold without refetching Yahoo data. Compare Silver and batch quarantine row counts, the published monthly Gold metrics, and the crossover rows before and after replay. Check that Silver has no duplicate bar keys after replay.
- Live data may not exercise the new Silver rules. For any case missing from the live run, run a small Spark check against the same validation logic with rows you construct inline. Show a weekend bar with fractional volume receiving only `weekend_session`, a weekday bar with fractional volume receiving `fractional_volume`, and an accepted zero-volume bar contributing one session and zero volume to the rollup. Keep these checks separate from the live tables.

## 5. Draw the lake flow

Show Yahoo Finance, the published Bronze and Silver tables, and the `batch_id` handoff. From the published Silver table, show the monthly rollup and the daily SMA calculation feeding their respective Gold tables. Place the three Silver checks in the order they run. Show where the warning is reported, how a warned bar still reaches Gold, and where rejected bars go with their reason and `batch_id`. Trace a rejected weekend bar and an accepted zero-volume bar through the diagram; label examples from inline checks as such. Mermaid or a PNG, SVG, or PDF is fine.

## Submit

- `01_bronze.py`, `02_silver.py`, and `03_gold.py`: the full Databricks source notebooks and any local dependencies.
- A runnable Databricks job definition or driver notebook. Include the setup and launch instructions.
- `evidence.md`: run settings, job/task or notebook output, published table checks, replay comparison, and the results of any inline Spark checks. Include any files needed to rerun those checks and any screenshots you link to.
- `lake-flow.md`, `lake-flow.png`, `lake-flow.svg`, or `lake-flow.pdf`: the diagram. A Markdown submission should include renderable Mermaid.

| What we grade | Points |
| --- | ---: |
| Silver checks and routing | 30 |
| End-to-end pipeline and lab behavior | 25 |
| Gold crossover calculation and publication | 15 |
| Run evidence and replay | 20 |
| Lake flow diagram | 10 |
| **Total** | **100** |
