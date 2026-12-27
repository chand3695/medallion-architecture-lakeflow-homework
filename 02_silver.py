# Databricks notebook source
# MAGIC %pip install databricks-labs-dqx==0.17.2

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
from lesson_ui import assert_same_rows, banner, mermaid
from monthly_rollup import monthly_summary

displayHTML(banner("silver", "Silver: check every row",
                   "Good rows move on. Bad rows are set aside with the reason."))

# COMMAND ----------
# MAGIC %md
# MAGIC > **Playing around?** The `prefix` box at the top starts as `play`, so running by hand creates your own
# MAGIC > `play_...` tables and leaves the job's `hw2_...` tables alone. Paste the `batch_id` printed by Bronze into its box. The job sets its own prefix.
# MAGIC > If a box still shows an old value, type `play` into it.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Read this first
# MAGIC **In plain words:** this is quality control. Every daily price row is inspected. A row that fails goes
# MAGIC to **quarantine**, a holding area, with one reason written on it. Nothing is silently thrown away.
# MAGIC
# MAGIC | Order | Rule | In plain words | Result |
# MAGIC | --- | --- | --- | --- |
# MAGIC | 0 | exact duplicates | the same row twice | keep one |
# MAGIC | 1 | `missing_or_unparseable_record` | the record cannot be read | quarantine |
# MAGIC | 2 | `invalid_session_date` | the date is unreadable or outside what we asked for | quarantine |
# MAGIC | 3 | `invalid_ohlcv` | impossible numbers, e.g. price of zero or high below low | quarantine |
# MAGIC | 4 | `weekend_session` | AAPL, MSFT or NVDA traded on a Saturday or Sunday | quarantine |
# MAGIC | 5 | `fractional_volume` | part of a share, e.g. 10.5 | quarantine |
# MAGIC | 6 | `conflicting_bar_key` | two different answers for the same stock and day | quarantine |
# MAGIC | 7 | `zero_volume` | nobody traded | **warning only**, row is kept |
# MAGIC
# MAGIC The weekend rule covers only those three stocks. Some things, such as crypto, really trade at weekends.

# COMMAND ----------
displayHTML(mermaid("""flowchart TB
  P[Bronze pages of one batch] --> X[Unpack into daily rows, drop exact duplicates]
  X --> C1{Readable?}:::chk --> C2{Date valid?}:::chk --> C3{Numbers possible?}:::chk
  C3 --> C4{Weekend?}:::chk --> C5{Fractional volume?}:::chk --> C6{Conflicting copies?}:::chk
  C6 -->|no| S[(Silver)]:::sv
  C1 & C2 & C3 & C4 & C5 & C6 -.->|fails| Q[(Quarantine: reason + batch_id)]:::bad
  S -.->|volume = 0| W[/Warning count/]:::warn
  classDef chk fill:#ede9fe,stroke:#6d28d9,color:#2e1065
  classDef sv fill:#e5e7eb,stroke:#6b7280,color:#111827
  classDef bad fill:#fee2e2,stroke:#b91c1c,color:#450a0a
  classDef warn fill:#ffedd5,stroke:#ea580c,color:#431407"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 1. Settings and the batch to check
# MAGIC **How it works:** `batch_id` comes from Bronze through the job. To run again on the same data
# MAGIC (a **replay**), give the same ID. No new download happens.

# COMMAND ----------
import re
from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window

for name, default in {"catalog": "workspace", "schema": "default", "prefix": "play", "batch_id": ""}.items():
    dbutils.widgets.text(name, default)
dbutils.widgets.dropdown("inject_bad_bar", "no", ["yes", "no"])

catalog, schema, prefix, batch_id = (dbutils.widgets.get(k).strip()
                                     for k in ("catalog", "schema", "prefix", "batch_id"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to a writable Unity Catalog catalog.")
if not re.fullmatch(r"[0-9a-f]{64}", batch_id):
    raise ValueError("Set batch_id to the 64-character ID printed by Bronze.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

batch = spark.table(table("bronze")).where(F.col("batch_id") == batch_id)
if not batch.take(1):
    raise ValueError(f"Batch {batch_id} is not in Bronze.")
batch.createOrReplaceTempView("v_batch")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 2. Unpack the pages into daily rows
# MAGIC **In plain words:** each downloaded page holds many days. Spread them out, one row per day.
# MAGIC
# MAGIC **How it works:** `from_json` reads the text, `explode_outer` makes one row per item (and keeps a
# MAGIC row even when a page is empty, so the problem stays visible). `try_cast` gives `NULL` instead of
# MAGIC crashing on a bad date.

# COMMAND ----------
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW sql_bars AS
# MAGIC WITH exploded AS (
# MAGIC   SELECT source, symbol, bar_interval, requested_from, requested_to_exclusive,
# MAGIC     explode_outer(from_json(payload,
# MAGIC       'array<struct<date:string,open:double,high:double,low:double,close:double,volume:double>>')) AS r
# MAGIC   FROM v_batch
# MAGIC )
# MAGIC SELECT DISTINCT source, symbol, bar_interval, requested_from, requested_to_exclusive,
# MAGIC   r IS NULL AS missing_record, r.date AS raw_date, try_cast(r.date AS DATE) AS bar_date,
# MAGIC   r.open AS open, r.high AS high, r.low AS low, r.close AS close, r.volume AS volume
# MAGIC FROM exploded;
# MAGIC SELECT * FROM sql_bars ORDER BY symbol, bar_date LIMIT 10;

# COMMAND ----------
prices = ("open", "high", "low", "close", "volume")
bar_schema = "array<struct<date:string,open:double,high:double,low:double,close:double,volume:double>>"
columns_in = ["source", "symbol", "bar_interval", "requested_from", "requested_to_exclusive",
              "missing_record", "raw_date", "bar_date", *prices]

def parse(pages):
    return (pages.withColumn("r", F.explode_outer(F.from_json("payload", bar_schema)))
            .withColumn("missing_record", F.col("r").isNull())
            .withColumn("raw_date", F.col("r.date"))
            .withColumn("bar_date", F.expr("try_cast(r.date AS DATE)"))
            .select(*columns_in[:8], *(F.col(f"r.{p}").alias(p) for p in prices))
            .dropDuplicates())

bars = parse(batch)
if dbutils.widgets.get("inject_bad_bar") == "yes":  # optional demo row with negative volume
    bars = bars.unionByName(bars.limit(1).withColumn("symbol", F.lit("__DQ_TEST__"))
                            .withColumn("volume", F.lit(-1.0)))
display(bars.orderBy("symbol", "bar_date").limit(10))
assert_same_rows(parse(batch), spark.table("sql_bars"), "unpacked daily rows")
bars.createOrReplaceTempView("v_bars")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 3. Write the rules for DQX
# MAGIC **In plain words:** we hand a quality-control library our checklist, and it sorts the rows for us.
# MAGIC
# MAGIC **How it works:** [DQX](https://databrickslabs.github.io/dqx/) takes a list of rules. Each
# MAGIC `sql_expression` says what must be **true for a good row**. Three things to know, all tested here:
# MAGIC
# MAGIC 1. DQX runs **every** rule on **every** row. We want one reason per row, so each rule also passes
# MAGIC    rows that an earlier rule already failed.
# MAGIC 2. If a rule works out to `NULL` ("unknown"), DQX lets the row **pass**. So every rule uses
# MAGIC    `coalesce(..., false)` to decide what unknown means.
# MAGIC 3. A row with only a *warning* appears in **both** the good and the bad output. Quarantine must keep
# MAGIC    only rows that have errors.

# COMMAND ----------
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient

finite = " AND ".join(f"abs({p}) <= 1.7976931348623157E308D" for p in prices)
valid_ohlcv = f"""{finite} AND open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume >= 0
  AND high >= greatest(open, close, low) AND low <= least(open, close, high)"""
yahoo_daily = "source = 'yahoo' AND bar_interval = '1d'"

# (reason, what a GOOD row looks like), in the order the rules apply
rules = [
    ("missing_or_unparseable_record", "NOT missing_record"),
    ("invalid_session_date", """coalesce(raw_date = CAST(bar_date AS STRING)
        AND bar_date >= CAST(requested_from AS DATE)
        AND bar_date < CAST(requested_to_exclusive AS DATE), false)"""),
    ("invalid_ohlcv", f"coalesce({valid_ohlcv}, false)"),
    ("weekend_session", f"""NOT coalesce({yahoo_daily} AND symbol IN ('AAPL', 'MSFT', 'NVDA')
        AND dayofweek(bar_date) IN (1, 7), false)"""),          # 1 = Sunday, 7 = Saturday
    ("fractional_volume", f"NOT coalesce({yahoo_daily} AND volume % 1 <> 0, false)"),
]

def dqx_check(name, expression, level):
    return {"name": name, "criticality": level, "check": {
        "function": "sql_expression", "arguments": {"expression": expression, "msg": name}}}

checks, earlier = [], []
for reason, good in rules:
    skip = f"NOT ({' AND '.join(earlier)}) OR " if earlier else ""
    checks.append(dqx_check(reason, f"{skip}({good})", "error"))
    earlier.append(f"({good})")
checks.append(dqx_check("zero_volume", f"NOT coalesce({yahoo_daily} AND volume = 0, false)", "warn"))
engine = DQEngine(WorkspaceClient())

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 4. Split into good and bad
# MAGIC **In plain words:** two piles. Then one extra rule that needs to compare rows with each other: if the
# MAGIC same stock and day still has two *different* versions, we cannot know which is right, so both go out.
# MAGIC
# MAGIC **How it works:** a *window* counts the surviving rows per key `(source, symbol, bar_interval,
# MAGIC bar_date)`. The SQL cell does all the rules with one `CASE`, which stops at the first match.

# COMMAND ----------
key = ["source", "symbol", "bar_interval", "bar_date"]
silver_columns = [*key, *prices]
quarantine_columns = [*silver_columns, "raw_date", "reject_reason"]

def split(rows):
    """Return (accepted, rejected) for any set of parsed rows: live data or practice data."""
    good, bad = engine.apply_checks_by_metadata_and_split(rows, checks)
    failed = (bad.where(F.size("_errors") > 0)  # warning-only rows have no errors
              .withColumn("reject_reason", F.col("_errors")[0]["name"])
              .select(*quarantine_columns))
    counted = good.withColumn("versions", F.count(F.lit(1)).over(Window.partitionBy(*key)))
    accepted = counted.where("versions = 1").select(*silver_columns)
    conflicts = (counted.where("versions > 1")
                 .withColumn("reject_reason", F.lit("conflicting_bar_key"))
                 .select(*quarantine_columns))
    return accepted, failed.unionByName(conflicts)

accepted, rejected = split(bars)

# COMMAND ----------
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW sql_classified AS
# MAGIC WITH first_pass AS (
# MAGIC   SELECT *, CASE
# MAGIC     WHEN missing_record THEN 'missing_or_unparseable_record'
# MAGIC     WHEN NOT coalesce(raw_date = CAST(bar_date AS STRING)
# MAGIC          AND bar_date >= CAST(requested_from AS DATE)
# MAGIC          AND bar_date < CAST(requested_to_exclusive AS DATE), false) THEN 'invalid_session_date'
# MAGIC     WHEN NOT coalesce(
# MAGIC          abs(open) <= 1.7976931348623157E308D AND abs(high) <= 1.7976931348623157E308D
# MAGIC          AND abs(low) <= 1.7976931348623157E308D AND abs(close) <= 1.7976931348623157E308D
# MAGIC          AND abs(volume) <= 1.7976931348623157E308D
# MAGIC          AND open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume >= 0
# MAGIC          AND high >= greatest(open, close, low) AND low <= least(open, close, high), false)
# MAGIC       THEN 'invalid_ohlcv'
# MAGIC     WHEN coalesce(source = 'yahoo' AND bar_interval = '1d' AND symbol IN ('AAPL','MSFT','NVDA')
# MAGIC          AND dayofweek(bar_date) IN (1, 7), false) THEN 'weekend_session'
# MAGIC     WHEN coalesce(source = 'yahoo' AND bar_interval = '1d' AND volume % 1 <> 0, false)
# MAGIC       THEN 'fractional_volume'
# MAGIC   END AS first_reason
# MAGIC   FROM v_bars
# MAGIC ), counted AS (
# MAGIC   SELECT *, count_if(first_reason IS NULL)
# MAGIC     OVER (PARTITION BY source, symbol, bar_interval, bar_date) AS versions
# MAGIC   FROM first_pass
# MAGIC )
# MAGIC SELECT source, symbol, bar_interval, bar_date, open, high, low, close, volume, raw_date,
# MAGIC   coalesce(first_reason, CASE WHEN versions > 1 THEN 'conflicting_bar_key' END) AS reject_reason
# MAGIC FROM counted;
# MAGIC SELECT coalesce(reject_reason, 'accepted') AS outcome, count(*) AS rows
# MAGIC FROM sql_classified GROUP BY 1 ORDER BY 1;

# COMMAND ----------
classified = spark.table("sql_classified")
assert_same_rows(accepted, classified.where("reject_reason IS NULL"), "accepted rows (DQX vs SQL)")
assert_same_rows(rejected, classified.where("reject_reason IS NOT NULL"), "rejected rows (DQX vs SQL)")
display(rejected.groupBy("reject_reason").count())

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 5. Save the bad rows
# MAGIC **In plain words:** file the rejected rows, with their reason, under this batch.
# MAGIC
# MAGIC **How it works:** `replaceWhere` swaps out only this batch's rows. A replay therefore does not pile
# MAGIC up copies, and other batches are untouched.

# COMMAND ----------
(DeltaTable.createIfNotExists(spark).tableName(table("quarantine"))
 .addColumns(rejected.withColumn("batch_id", F.lit(batch_id)).schema)
 .execute())
(rejected.withColumn("batch_id", F.lit(batch_id)).write.format("delta").mode("overwrite")
 .option("replaceWhere", f"batch_id = '{batch_id}'")
 .saveAsTable(table("quarantine")))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 6. Save the good rows
# MAGIC **In plain words:** add new days, and update days we already had. Never two rows for one stock and day.
# MAGIC
# MAGIC **How it works:** `MERGE` on the key. The table also has its own guard rails (`NOT NULL` and a
# MAGIC `CHECK` constraint), so a bad row is refused even if someone skips the checks above.

# COMMAND ----------
builder = DeltaTable.createIfNotExists(spark).tableName(table("silver"))
for name, kind in [("source", "STRING"), ("symbol", "STRING"), ("bar_interval", "STRING"),
                   ("bar_date", "DATE"), *[(p, "DOUBLE") for p in prices]]:
    builder = builder.addColumn(name, kind, nullable=False)
builder.execute()
properties = {r.key.lower() for r in spark.sql(f"SHOW TBLPROPERTIES {table('silver')}").collect()}
if "delta.constraints.valid_ohlcv" not in properties:
    spark.sql(f"ALTER TABLE {table('silver')} ADD CONSTRAINT valid_ohlcv CHECK ({valid_ohlcv})")

(DeltaTable.forName(spark, table("silver")).alias("t")
 .merge(accepted.alias("s"), " AND ".join(f"t.{k} = s.{k}" for k in key))
 .whenMatchedUpdateAll().whenNotMatchedInsertAll()
 .execute())

stored = spark.table(table("silver"))
assert not stored.groupBy(*key).count().where("count > 1").take(1), "duplicate keys in Silver"
stored.createOrReplaceTempView("v_silver")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Optional demo: the table defends itself
# MAGIC **In plain words:** even if someone skips every check above, the table itself refuses an impossible row.
# MAGIC
# MAGIC **How it works:** with `inject_bad_bar` set to `yes`, we try to write a row with negative volume straight
# MAGIC into Silver. The `CHECK` constraint must reject it.

# COMMAND ----------
constraint_demo = "not run"
if dbutils.widgets.get("inject_bad_bar") == "yes":
    bad_row = spark.createDataFrame(
        [("constraint_test", "__DQ_TEST__", "1d", date(2025, 1, 30), 100.0, 102.0, 99.0, 101.0, -1.0)],
        stored.schema)
    try:
        bad_row.write.mode("append").saveAsTable(table("silver"))
    except Exception as exc:
        if "valid_ohlcv" not in str(exc):
            raise  # failed for some other reason
        constraint_demo = "Delta rejected the direct write: valid_ohlcv"
        print(constraint_demo)
    else:
        raise AssertionError("The CHECK constraint did not reject a negative volume.")
    assert not spark.table(table("silver")).where("symbol = '__DQ_TEST__'").take(1)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 7. Report: accepted, rejected, warned
# MAGIC **In plain words:** the scorecard for this batch. The warning count is printed even when it is zero.
# MAGIC
# MAGIC **How it works:** warnings are counted on the *accepted* rows, after the conflict rule, so a rejected
# MAGIC row is never counted.

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT symbol, count(*) AS silver_bars, min(bar_date) AS first_day, max(bar_date) AS last_day,
# MAGIC        min(volume) AS lowest_volume, max(volume) AS highest_volume
# MAGIC FROM v_silver GROUP BY symbol ORDER BY symbol;

# COMMAND ----------
per_symbol = accepted.groupBy("symbol").count()
display(per_symbol.orderBy("symbol"))
display(stored.select("symbol", "bar_date", "volume").orderBy(F.desc("bar_date"), "symbol").limit(9))
zero_volume = accepted.where(f"{yahoo_daily} AND volume = 0").count()
reasons = {r.reject_reason: r["count"] for r in rejected.groupBy("reject_reason").count().collect()}
print(f"zero_volume warnings for this batch: {zero_volume}")
print(f"quarantined rows by reason: {reasons or 'none'}")
no_valid_rows = sorted(r.symbol for r in batch.select("source", "symbol").distinct()
                       .join(accepted.select("source", "symbol").distinct(), ["source", "symbol"], "left_anti")
                       .collect())
print(f"tickers in this batch with no accepted rows: {no_valid_rows or 'none'}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 8. Prove the rules with practice rows
# MAGIC **In plain words:** real data is usually clean, so we invent bad rows to show each rule works. These
# MAGIC **practice rows are never saved**.
# MAGIC
# MAGIC **How it works:** they go through the very same `split` function as the real data.

# COMMAND ----------
def practice_row(symbol, day, volume, close=101.0):
    return (symbol, "yahoo", "1d", "2025-01-01", "2025-03-01", False, day, day,
            100.0, 102.0, 99.0, close, volume)

practice = spark.createDataFrame([
    practice_row("AAPL", "2025-01-04", 10.5),            # Saturday AND fractional
    practice_row("AAPL", "2025-01-06", 10.5),            # Monday, fractional
    practice_row("AAPL", "2025-01-07", 0.0),             # accepted with warning
    practice_row("AAPL", "2025-01-08", 1200.0),          # whole number: fine
    practice_row("AAPL", "2025-01-09", -1.0),            # impossible
    practice_row("AAPL", "2025-01-10", None),            # unknown volume
    practice_row("AAPL", "2025-04-01", 10.0),            # outside the requested dates
    practice_row("MSFT", "2025-01-06", 10.0),            # two versions of one day
    practice_row("MSFT", "2025-01-06", 10.0, 100.5),
    practice_row("BTC-USD", "2025-01-04", 10.0),         # weekend, but not one of the three
], "symbol string, source string, bar_interval string, requested_from string, "
   "requested_to_exclusive string, missing_record boolean, raw_date string, bar_date string, "
   "open double, high double, low double, close double, volume double"
).withColumn("bar_date", F.col("bar_date").cast("date"))

practice_ok, practice_bad = split(practice)
display(practice_bad.select("symbol", "raw_date", "volume", "reject_reason").orderBy("raw_date"))
display(practice_ok.select("symbol", "bar_date", "volume").orderBy("bar_date"))
got = sorted((r.symbol, r.raw_date, r.reject_reason) for r in practice_bad.collect())
assert got == sorted([
    ("AAPL", "2025-01-04", "weekend_session"), ("AAPL", "2025-01-06", "fractional_volume"),
    ("AAPL", "2025-01-09", "invalid_ohlcv"), ("AAPL", "2025-01-10", "invalid_ohlcv"),
    ("AAPL", "2025-04-01", "invalid_session_date"),
    ("MSFT", "2025-01-06", "conflicting_bar_key"), ("MSFT", "2025-01-06", "conflicting_bar_key"),
]), got
assert sorted((r.symbol, r.volume) for r in practice_ok.collect()) == [
    ("AAPL", 0.0), ("AAPL", 1200.0), ("BTC-USD", 10.0)]
assert practice_ok.where("volume = 0").count() == 1

# Follow the accepted zero-volume row on into Gold's own monthly rollup.
zero_month = monthly_summary(practice_ok.where("symbol = 'AAPL' AND volume = 0")).first()
assert (zero_month.observed_sessions, zero_month.total_volume) == (1, 0.0), "a zero-volume day still counts"
print(f"Accepted zero-volume bar in the rollup: {zero_month.observed_sessions} session, "
      f"volume {zero_month.total_volume}")
print("Inline checks passed (practice data, not live data).")

# COMMAND ----------
# MAGIC %md
# MAGIC **Check yourself:** why does the Saturday row with volume 10.5 show only `weekend_session`?
# MAGIC (The weekend rule runs first, and each later rule skips rows that already failed.)

# COMMAND ----------
import json

dbutils.notebook.exit(json.dumps({
    "batch_id": batch_id,
    "accepted_per_symbol": {r.symbol: r["count"] for r in per_symbol.collect()},
    "quarantined_by_reason": reasons, "zero_volume_warnings": zero_volume,
    "tickers_without_accepted_rows": no_valid_rows,
    "inline_checks": "passed", "constraint_demo": constraint_demo,
}))
