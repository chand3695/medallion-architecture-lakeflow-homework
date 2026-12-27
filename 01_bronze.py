# Databricks notebook source
# MAGIC %pip install yfinance==1.9.0

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
from lesson_ui import assert_same_rows, banner, mermaid

displayHTML(banner("bronze", "Bronze: capture the raw data",
                   "Download daily stock prices and keep an exact copy of what arrived."))

# COMMAND ----------
# MAGIC %md
# MAGIC > **Playing around?** The `prefix` box at the top starts as `play`, so running by hand creates your own
# MAGIC > `play_...` tables and leaves the job's `hw2_...` tables alone. Run Bronze first and copy its `batch_id`. The job sets its own prefix.
# MAGIC > If a box still shows an old value, type `play` into it.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Read this first (no technical background needed)
# MAGIC **What this project does:** it turns daily stock prices into monthly summaries and two well-known
# MAGIC trend signals, and it keeps a record of every row it refused and why.
# MAGIC
# MAGIC **Why three notebooks?** Think of a kitchen: groceries arrive (**Bronze**), they are washed and bad
# MAGIC items are set aside (**Silver**), then a dish is served (**Gold**).
# MAGIC
# MAGIC | Word | Meaning |
# MAGIC | --- | --- |
# MAGIC | Ticker / symbol | Short name of a stock, e.g. `AAPL` for Apple |
# MAGIC | Daily bar | One day of one stock: open, high, low, close price and volume |
# MAGIC | Volume | Number of shares traded that day |
# MAGIC | Table | Rows and columns saved in the platform |
# MAGIC | Delta table | A table that stays consistent even if a write fails halfway |
# MAGIC | Batch | Everything downloaded in one go |
# MAGIC | Batch ID | The batch's fingerprint: same data gives the same ID |
# MAGIC
# MAGIC **How to read a section:** *In plain words* is for everyone. *How it works* is for people who code.
# MAGIC
# MAGIC **SQL and Python:** most steps are shown twice. **SQL cells only display.** **Python cells display
# MAGIC and write.** A check then confirms both give the same rows.

# COMMAND ----------
displayHTML(mermaid("""flowchart LR
  Y([Yahoo Finance]):::src --> L{{Call limiter}}:::chk --> B[(Bronze table)]:::bz
  B -. batch_id .-> S[Silver notebook]:::sv
  L --- H[(API call history)]:::sv
  classDef src fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e
  classDef chk fill:#ede9fe,stroke:#6d28d9,color:#2e1065
  classDef bz fill:#f3d9b8,stroke:#8c5a2b,color:#4a2c0f
  classDef sv fill:#e5e7eb,stroke:#6b7280,color:#111827"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 1. Choose what to download
# MAGIC **In plain words:** these boxes at the top of the page are the settings.
# MAGIC
# MAGIC **How it works:** `widgets` are notebook input boxes. The job fills them in automatically. The
# MAGIC default symbols are `AAPL,MSFT,NVDA`, and you may type any Yahoo ticker. `end` is *exclusive*: that
# MAGIC day itself is not downloaded. Gold needs more than 200 trading days, so the range is about two years.

# COMMAND ----------
import re
from datetime import date, datetime
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F, types as T

for name, default in {"catalog": "workspace", "schema": "default", "prefix": "play",
                      "symbols": "AAPL,MSFT,NVDA", "start": "2025-01-01", "end": "2026-12-25"}.items():
    dbutils.widgets.text(name, default)

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to a writable Unity Catalog catalog.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

symbols = sorted({s.strip().upper() for s in dbutils.widgets.get("symbols").split(",") if s.strip()})
if not symbols or not all(re.fullmatch(r"[A-Z0-9.^=_-]+", s) and s != "__DQ_TEST__" for s in symbols):
    raise ValueError("Set symbols to a comma-separated list of Yahoo tickers, e.g. AAPL,MSFT,NVDA.")
start, end = (date.fromisoformat(dbutils.widgets.get(k).strip()) for k in ("start", "end"))
if not start < end <= datetime.now(ZoneInfo("America/New_York")).date():
    raise ValueError("Require start < end <= today in New York. The end date is exclusive.")
print(f"Symbols {symbols}, from {start} up to (not including) {end}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 2. Be a polite caller: the API limiter
# MAGIC **In plain words:** we ask Yahoo for data for free. If we ask too often it blocks us, sometimes for a
# MAGIC day. So we keep count and stop ourselves first.
# MAGIC
# MAGIC | Rule | Value | What happens |
# MAGIC | --- | --- | --- |
# MAGIC | Pause between calls | 2 seconds | we wait |
# MAGIC | Calls in any rolling hour | 30 | the run stops without calling |
# MAGIC | Cooldown after "too many requests" | 30 minutes | all calls are refused |
# MAGIC
# MAGIC **How it works:** `call_limiter.py` saves every call in the `<prefix>_api_calls` table, so the count
# MAGIC survives between runs. A normal run makes 3 calls, one per symbol. A new prefix starts a new count.

# COMMAND ----------
from call_limiter import BudgetExceeded, CallBudget, DeltaCallStore, MemoryCallStore

budget = CallBudget(DeltaCallStore(spark, table("api_calls")))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Check the limiter (practice data, no real calls)
# MAGIC A fake clock lets us "wait" an hour instantly.

# COMMAND ----------
class FakeClock:
    now = 1_000_000.0
    def time(self): return self.now
    def sleep(self, seconds): self.now += seconds

clock = FakeClock()
practice = CallBudget(MemoryCallStore(), max_per_hour=2, clock=clock.time, sleep=clock.sleep)

def refused():
    try:
        practice.acquire()
        return False
    except BudgetExceeded as exc:
        print("Refused:", exc)
        return True

practice.acquire()
practice.acquire()
assert clock.now == 1_000_002.0, "the second call should wait 2 seconds"
assert refused(), "a third call in the hour must be refused"
clock.now += 3600
assert not refused(), "an hour later we may call again"
practice.trip_cooldown()
assert refused(), "a cooldown refuses every call"
print("Limiter checks passed.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 3. Download
# MAGIC **In plain words:** ask Yahoo for each stock's daily prices and pack each answer as one text "page".
# MAGIC
# MAGIC **How it works:** `fetch_yahoo.py` returns one row per symbol, with the prices as JSON text in
# MAGIC `payload`. The `batch_id` is a SHA-256 fingerprint of the data, so identical downloads share an ID.
# MAGIC This step is Python only, because `yfinance` is a Python library.

# COMMAND ----------
import yfinance as yf

from fetch_yahoo import fetch_pages

page_fields = ("batch_id", "source", "symbol", "bar_interval", "requested_from",
               "requested_to_exclusive", "fetched_at", "payload")
page_schema = T.StructType([T.StructField(name, T.StringType()) for name in page_fields])
snapshots = fetch_pages(yf, symbols, start, end, budget)
pages = spark.createDataFrame([tuple(p[n] for n in page_fields) for p in snapshots], page_schema)
if pages.where(" OR ".join(f"{n} IS NULL OR trim({n}) = ''" for n in page_fields)).take(1):
    raise ValueError("A downloaded page has an empty field.")
wrong_metadata = F.expr("""source != 'yahoo' OR bar_interval != '1d'
    OR try_cast(requested_from AS DATE) IS NULL OR try_cast(requested_to_exclusive AS DATE) IS NULL
    OR try_cast(requested_from AS DATE) >= try_cast(requested_to_exclusive AS DATE)""")
if pages.where(wrong_metadata).take(1) or pages.groupBy("symbol").count().where("count > 1").take(1):
    raise ValueError("Invalid Yahoo Finance snapshot metadata.")
if pages.select("batch_id").distinct().count() != 1 or pages.count() != len(symbols):
    raise ValueError("Expected one batch ID and one page per symbol.")
batch_id = pages.first()["batch_id"]
print("batch_id:", batch_id)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 4. Save the raw copy
# MAGIC **In plain words:** file the download away untouched, so we can always go back to it.
# MAGIC
# MAGIC **How it works:** an *insert-only merge* adds a page only if that batch and symbol are not there yet.
# MAGIC Running the same download twice therefore adds nothing.

# COMMAND ----------
from delta.tables import DeltaTable

builder = DeltaTable.createIfNotExists(spark).tableName(table("bronze"))
for name in page_fields:
    builder = builder.addColumn(name, "STRING", nullable=False)
builder.execute()

(DeltaTable.forName(spark, table("bronze")).alias("t")
 .merge(pages.alias("s"), "t.batch_id = s.batch_id AND t.source = s.source AND t.symbol = s.symbol")
 .whenNotMatchedInsertAll()
 .execute())

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 5. Look at what was saved (SQL and Python)
# MAGIC **What you should see:** one row per symbol, with the number of days downloaded.

# COMMAND ----------
batch = spark.table(table("bronze")).where(F.col("batch_id") == batch_id)
batch.createOrReplaceTempView("v_batch")  # a temporary name, so the SQL cell can read it

# COMMAND ----------
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW sql_saved AS
# MAGIC SELECT source, symbol, requested_from, requested_to_exclusive,
# MAGIC        size(from_json(payload, 'array<struct<date:string>>')) AS downloaded_days
# MAGIC FROM v_batch;
# MAGIC SELECT * FROM sql_saved ORDER BY symbol;

# COMMAND ----------
python_saved = batch.select(
    "source", "symbol", "requested_from", "requested_to_exclusive",
    F.size(F.from_json("payload", "array<struct<date:string>>")).alias("downloaded_days"))
display(python_saved.orderBy("symbol"))
assert_same_rows(python_saved, spark.table("sql_saved"), "saved pages")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 6. Hand the batch ID to Silver
# MAGIC **In plain words:** tell the next step which delivery to work on.
# MAGIC
# MAGIC **How it works:** `taskValues.set` publishes a value inside a job run. The job definition
# MAGIC (`databricks.yml`) passes it to Silver. If this notebook fails, Silver and Gold do not run.
# MAGIC
# MAGIC **Check yourself:** if you download the same dates twice, how many rows does Bronze gain?
# MAGIC (None, if Yahoo returns identical data.)

# COMMAND ----------
import json

dbutils.jobs.taskValues.set(key="batch_id", value=batch_id)
dbutils.notebook.exit(json.dumps({
    "batch_id": batch_id, "symbols": symbols, "start": str(start), "end_exclusive": str(end),
    "catalog": catalog, "schema": schema, "prefix": prefix,
    "days_per_symbol": {r.symbol: r.downloaded_days for r in python_saved.collect()},
}))
