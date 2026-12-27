# Guide: building a data pipeline the way you would for production

Written for any reader. The project began as a course assignment ([README.md](README.md)) and is meant as a lesson for anyone learning to build production-grade pipelines.

## Built with production in mind

Each choice answers a question you would face with a real system.

| Production question | What this flow does |
| --- | --- |
| What if the source sends bad data? | Every row is checked; rejects are kept with a reason |
| What if someone bypasses the checks? | The table itself refuses impossible rows (`CHECK`, `NOT NULL`) |
| What if a step fails halfway? | Later steps do not run |
| What if we must run it again? | Replay from the saved raw data gives the same tables, with no duplicates |
| What if the source limits how often we call? | A call budget with pauses and a cooldown, remembered between runs |
| How is it installed the same way every time? | The jobs are written as code in an asset bundle |
| How do we know it works? | Built-in checks on invented rows, and two implementations (SQL and Python) compared |
| How can a reviewer trust a result? | Run settings, batch ID and row hashes are recorded |

### What a real production system would still need

This is a lesson, not a finished production service. Before relying on it, you would add:

- alerts when a job fails or rejects more rows than usual, and a schedule;
- automated tests run on every change, and separate development and production environments;
- a service account to run the jobs, with limited permissions;
- a licensed data source with a service guarantee (Yahoo Finance offers none);
- shared library code in place of repeated notebook code, and protection against two writers at once;
- a market calendar, to notice missing trading days.

## The one-minute version

We collect daily stock prices, reject the ones that cannot be right (and record why), and publish two reports: a monthly summary and a list of days when a stock's trend changed direction. One button runs the three steps in order. Running it again on the same data gives the same answer.

| Question a decision maker might ask | Answer |
| --- | --- |
| Can we trust the numbers? | Every row is checked before it reaches a report. Rejected rows are kept with a reason, not deleted. |
| What happens if a step fails? | The steps after it do not run, so reports are not built on half-finished data. |
| Can we repeat a result? | Yes. The raw download is kept, and replaying it gave identical tables. |
| What does it depend on? | Yahoo Finance (free, no guarantee) and a Databricks workspace. |
| What did the real run show? | 1,491 daily rows for three stocks, no real row rejected, three trend signals. See [evidence.md](evidence.md). |

This is a learning project, not investment advice.

## The three layers

| Layer | Like a kitchen | Notebook | Saved tables |
| --- | --- | --- | --- |
| Bronze | groceries as delivered | [01_bronze.py](01_bronze.py) | `hw2_bronze`, `hw2_api_calls` |
| Silver | washed, bad items set aside | [02_silver.py](02_silver.py) | `hw2_silver`, `hw2_quarantine` |
| Gold | the served dish | [03_gold.py](03_gold.py) | `hw2_gold_monthly`, `hw2_gold_crossovers` |

The picture of the whole flow is in [lake-flow.md](lake-flow.md).

## Words used here

| Word | Meaning |
| --- | --- |
| Ticker | short name of a stock (`AAPL` is Apple) |
| Daily bar | one day of one stock: open, high, low, close and volume |
| Quarantine | where rejected rows wait, each with a reason |
| Batch ID | fingerprint of one download |
| Replay | run again on a saved download, without asking Yahoo |
| SMA 50 / SMA 200 | average closing price of the last 50 / 200 trading days |
| Golden / death cross | the 50-day average moves above / below the 200-day average |
| DQX | a Databricks Labs library that applies data-quality rules |
| Asset bundle | a text file that describes a job so it can be installed the same way every time |
| Merge | add new rows and update existing ones, without duplicates |

## How to run it

You need a Databricks workspace (Free Edition works) and the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/) signed in under a profile. Below, the profile is called `free`.

```bash
databricks bundle validate -p free
databricks bundle deploy -p free
databricks bundle run pipeline -p free
```

The last command prints a link to the run. Open it to see each notebook with its diagrams and tables. The `batch_id` is in the Bronze output. To replay it:

```bash
databricks bundle run replay -p free --params batch_id=<id from Bronze>
```

Settings are at the top of [databricks.yml](databricks.yml). Change them when you deploy, for example other stocks:

```bash
databricks bundle deploy -p free --var="symbols=AAPL,TSLA" --var="prefix=trial"
```

- The defaults are AAPL, MSFT and NVDA. Any Yahoo ticker can be given.
- `end` is not included and cannot be later than today in New York.
- A stock needs at least 201 trading days before it can show a signal.
- Banners and diagrams appear when a notebook cell runs. The diagrams load a script from the internet; without it you see the diagram as text.

## Playing around

Open the notebooks in a Databricks Git folder and run them in order: Bronze, Silver, Gold. Their `prefix` box starts as `play`, so you get your own `play_...` tables, while the job keeps writing `hw2_...`. Copy the `batch_id` from Bronze into Silver (and into Gold, to see that batch's quarantine). One Bronze run uses 3 of the 30 hourly Yahoo calls for that prefix.

## Files

| File | What it is |
| --- | --- |
| `01_bronze.py`, `02_silver.py`, `03_gold.py` | the three notebooks |
| `fetch_yahoo.py` | the Yahoo download |
| `monthly_rollup.py` | the Gold monthly rollup, shared so Silver's practice rows can use it |
| `checks.sql` | the table checks quoted in the evidence |
| `call_limiter.py` | keeps us from calling Yahoo too often |
| `lesson_ui.py` | banners, diagrams and the SQL-versus-Python comparison |
| `databricks.yml` | the job definition |

## Design choices worth learning from

1. **SQL cells only display; Python cells write.** The data transformations are shown both ways and a check proves they agree.
2. **One reason per rejected row.** DQX runs every rule, so later rules skip rows an earlier rule failed.
3. **Unknown is not good.** DQX lets a rule that evaluates to `NULL` pass, so every rule says what unknown means.
4. **A warning is not a rejection.** DQX puts warned rows in both outputs, so quarantine keeps only rows with errors.
5. **Weekend rule for three stocks only.** Crypto such as `BTC-USD` really trades at weekends.
6. **Dates come from the stock's own exchange**, so Asian and crypto prices are not moved to the previous day.
7. **Test with invented rows.** Real data was clean, so practice rows prove each rule, and they are never saved.

## Common problems

| Message | What to do |
| --- | --- |
| `Hourly budget ... is spent` or `Cooling down` | wait for the time shown; do not retry at once |
| `Yahoo returned no daily bars` | check the ticker and dates, then retry later |
| `Set batch_id to the 64-character ID` | copy the ID from the Bronze output |
