# Databricks notebook source
from lesson_ui import assert_same_rows, banner, mermaid

displayHTML(banner("gold", "Gold: answer the business questions",
                   "Monthly summaries, plus the days when the trend changed direction."))

# COMMAND ----------
# MAGIC %md
# MAGIC > **Playing around?** The `prefix` box at the top starts as `play`, so running by hand creates your own
# MAGIC > `play_...` tables and leaves the job's `hw1_...` tables alone. Run Bronze and Silver with the same prefix first. The job sets its own prefix.
# MAGIC > If a box still shows an old value, type `play` into it.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Read this first
# MAGIC **In plain words:** Gold reads only the rows that passed quality control and produces two reports.
# MAGIC
# MAGIC 1. **Monthly summary:** for each stock and month, days traded, highest and lowest price, total volume
# MAGIC    and price change.
# MAGIC 2. **Crossovers:** we follow two averages of the closing price, over the last **50** and **200**
# MAGIC    trading days. A **golden cross** is the day the short one moves above the long one (often read as
# MAGIC    strength). A **death cross** is the day it moves below (often read as weakness).
# MAGIC
# MAGIC This is a learning exercise, not investment advice.

# COMMAND ----------
displayHTML(mermaid("""flowchart LR
  S[(Silver: accepted bars)]:::sv --> M[Group by month]:::calc --> GM[(gold_monthly)]:::gold
  S --> A[Average of last 50 and 200 closes]:::calc --> C[Compare with previous day]:::calc --> GC[(gold_crossovers)]:::gold
  classDef sv fill:#e5e7eb,stroke:#6b7280,color:#111827
  classDef calc fill:#dcfce7,stroke:#15803d,color:#052e16
  classDef gold fill:#fde68a,stroke:#b45309,color:#451a03"""))

# COMMAND ----------
import json
import re

from pyspark.sql import functions as F, Window

for name, default in {"catalog": "workspace", "schema": "default", "prefix": "play", "batch_id": ""}.items():
    dbutils.widgets.text(name, default)
catalog, schema, prefix, batch_id = (dbutils.widgets.get(k).strip()
                                     for k in ("catalog", "schema", "prefix", "batch_id"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

silver = spark.table(table("silver"))
silver.createOrReplaceTempView("v_silver")
series = ["source", "symbol", "bar_interval"]

# COMMAND ----------
# MAGIC %md
# MAGIC ## Part 1. Monthly summary
# MAGIC **How it works:** `min_by(open, bar_date)` means "the opening price on the earliest day".
# MAGIC `close_change_pct` is empty when a month has only one day. A month may be incomplete.

# COMMAND ----------
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW sql_monthly AS
# MAGIC WITH monthly AS (
# MAGIC   SELECT source, symbol, bar_interval, trunc(bar_date, 'MONTH') AS bar_month,
# MAGIC     min(bar_date) AS first_session, max(bar_date) AS last_session, count(*) AS observed_sessions,
# MAGIC     min_by(open, bar_date) AS first_open, max(high) AS period_high, min(low) AS period_low,
# MAGIC     min_by(close, bar_date) AS first_close, max_by(close, bar_date) AS last_close,
# MAGIC     sum(volume) AS total_volume
# MAGIC   FROM v_silver GROUP BY ALL
# MAGIC )
# MAGIC SELECT *, CASE WHEN observed_sessions > 1
# MAGIC   THEN 100.0 * (last_close / first_close - 1.0) END AS close_change_pct
# MAGIC FROM monthly;
# MAGIC SELECT * FROM sql_monthly ORDER BY symbol, bar_month;

# COMMAND ----------
def monthly_summary(bars):
    return (bars.groupBy(*series, F.trunc("bar_date", "month").alias("bar_month"))
            .agg(F.min("bar_date").alias("first_session"), F.max("bar_date").alias("last_session"),
                 F.count(F.lit(1)).alias("observed_sessions"),
                 F.min_by("open", "bar_date").alias("first_open"),
                 F.max("high").alias("period_high"), F.min("low").alias("period_low"),
                 F.min_by("close", "bar_date").alias("first_close"),
                 F.max_by("close", "bar_date").alias("last_close"),
                 F.sum("volume").alias("total_volume"))
            .withColumn("close_change_pct", F.when(
                F.col("observed_sessions") > 1,
                100.0 * (F.col("last_close") / F.col("first_close") - 1.0))))

monthly = monthly_summary(silver)
assert_same_rows(monthly, spark.table("sql_monthly"), "monthly summary")
monthly.write.mode("overwrite").saveAsTable(table("gold_monthly"))
gold_monthly = spark.table(table("gold_monthly"))
display(gold_monthly.orderBy("symbol", "bar_month"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Part 2. Moving averages
# MAGIC **In plain words:** an average of the last 50 closing prices smooths out daily noise. We wait until we
# MAGIC really have 50 (or 200) days before showing a number. Days means *trading* days, not calendar days.
# MAGIC
# MAGIC **How it works:** a *window* looks at the current row and the 49 (or 199) rows before it, separately
# MAGIC for each stock. `lag` fetches yesterday's averages. A golden cross needs *yesterday at or below* and
# MAGIC *today strictly above*. The 200th day is the first with both averages, so the 201st is the first that
# MAGIC can signal.

# COMMAND ----------
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW sql_crossovers AS
# MAGIC WITH averages AS (
# MAGIC   SELECT source, symbol, bar_interval, bar_date,
# MAGIC     CASE WHEN count(close) OVER w50 = 50 THEN avg(close) OVER w50 END AS sma_50,
# MAGIC     CASE WHEN count(close) OVER w200 = 200 THEN avg(close) OVER w200 END AS sma_200
# MAGIC   FROM v_silver
# MAGIC   WINDOW
# MAGIC     w50 AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date
# MAGIC             ROWS BETWEEN 49 PRECEDING AND CURRENT ROW),
# MAGIC     w200 AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date
# MAGIC              ROWS BETWEEN 199 PRECEDING AND CURRENT ROW)
# MAGIC ), with_previous AS (
# MAGIC   SELECT *, lag(sma_50) OVER s AS prev_sma_50, lag(sma_200) OVER s AS prev_sma_200
# MAGIC   FROM averages
# MAGIC   WINDOW s AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date)
# MAGIC )
# MAGIC SELECT source, symbol, bar_interval, bar_date, sma_50, sma_200,
# MAGIC   CASE WHEN prev_sma_50 <= prev_sma_200 AND sma_50 > sma_200 THEN 'golden_cross'
# MAGIC        WHEN prev_sma_50 >= prev_sma_200 AND sma_50 < sma_200 THEN 'death_cross'
# MAGIC   END AS signal_type
# MAGIC FROM with_previous
# MAGIC WHERE (prev_sma_50 <= prev_sma_200 AND sma_50 > sma_200)
# MAGIC    OR (prev_sma_50 >= prev_sma_200 AND sma_50 < sma_200);
# MAGIC SELECT * FROM sql_crossovers ORDER BY symbol, bar_date;

# COMMAND ----------
def with_signals(bars):
    """Every bar with today's and yesterday's averages, and a signal when they cross."""
    order = Window.partitionBy(*series).orderBy("bar_date")
    result = bars
    for days in (50, 200):
        window = order.rowsBetween(-(days - 1), 0)
        result = result.withColumn(f"sma_{days}", F.when(
            F.count("close").over(window) == days, F.avg("close").over(window)))
    for days in (50, 200):
        result = result.withColumn(f"prev_sma_{days}", F.lag(f"sma_{days}").over(order))
    return result.withColumn("signal_type", F.expr("""
        CASE WHEN prev_sma_50 <= prev_sma_200 AND sma_50 > sma_200 THEN 'golden_cross'
             WHEN prev_sma_50 >= prev_sma_200 AND sma_50 < sma_200 THEN 'death_cross' END"""))

event_columns = [*series, "bar_date", "sma_50", "sma_200", "signal_type"]
signals = with_signals(silver)
crossovers = signals.where("signal_type IS NOT NULL").select(*event_columns)
assert_same_rows(crossovers, spark.table("sql_crossovers"), "crossover events")
crossovers.write.mode("overwrite").saveAsTable(table("gold_crossovers"))
published = spark.table(table("gold_crossovers"))

# COMMAND ----------
# MAGIC %md
# MAGIC ### The events, with yesterday and today side by side
# MAGIC **What you should see:** on every golden cross the short average moves from at-or-below to above.
# MAGIC An empty result means no cross happened in this period.

# COMMAND ----------
events = (signals.where("signal_type IS NOT NULL")
          .select("symbol", "bar_date", "prev_sma_50", "prev_sma_200", "sma_50", "sma_200",
                  "signal_type").orderBy("symbol", "bar_date"))
display(events)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Part 3. Do the numbers add up?
# MAGIC **In plain words:** pick one stock and one month, add up the detail rows, and compare with the report.
# MAGIC Then recompute the averages with a completely different tool (pandas).

# COMMAND ----------
sample = gold_monthly.orderBy("symbol", F.desc("observed_sessions"), "bar_month").first()
detail = (silver.where((F.col("symbol") == sample.symbol)
                       & (F.trunc("bar_date", "month") == F.lit(sample.bar_month)))
          .agg(F.count(F.lit(1)).alias("sessions"), F.sum("volume").alias("volume")).first())
reconciliation = {"symbol": sample.symbol, "month": str(sample.bar_month),
                  "gold_sessions": sample.observed_sessions, "silver_rows": detail.sessions,
                  "gold_volume": sample.total_volume, "silver_volume": detail.volume}
print(reconciliation)
assert sample.observed_sessions == detail.sessions and sample.total_volume == detail.volume

one = (signals.where(F.col("symbol") == sample.symbol).orderBy("bar_date")
       .select("close", "sma_50", "sma_200").toPandas())
for days in (50, 200):
    independent = one["close"].rolling(days, min_periods=days).mean()
    assert (independent.isna() == one[f"sma_{days}"].isna()).all()
    assert ((independent - one[f"sma_{days}"]).abs().fillna(0) < 1e-6).all()
print(f"Spark and pandas agree on both averages for {sample.symbol}.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Part 4. Prove the signal rules with practice prices
# MAGIC **In plain words:** an invented price history that is flat, then jumps, then collapses. It must produce
# MAGIC exactly one golden cross and one death cross. **Practice data only, never saved.**

# COMMAND ----------
from datetime import date, timedelta

closes = [100.0] * 200 + [200.0] * 20 + [10.0] * 60
practice = spark.createDataFrame(
    [("inline", "DEMO", "1d", date(2025, 1, 1) + timedelta(days=i), c) for i, c in enumerate(closes)],
    "source string, symbol string, bar_interval string, bar_date date, close double")
demo = with_signals(practice)
display(demo.where("signal_type IS NOT NULL")
        .select("bar_date", "prev_sma_50", "prev_sma_200", "sma_50", "sma_200", "signal_type")
        .orderBy("bar_date"))
rows = demo.orderBy("bar_date").collect()
found = [(i + 1, r.signal_type) for i, r in enumerate(rows) if r.signal_type]
assert [kind for _, kind in found] == ["golden_cross", "death_cross"], found
assert found[0][0] == 201, "bar 201 is the first that can signal"
assert all(r.signal_type is None for r in rows[:200]), "warm-up rows must stay silent"
assert rows[201].sma_50 > rows[201].sma_200 and rows[201].signal_type is None, "same side: silent"

zero_day = spark.createDataFrame(
    [("inline", "DEMO", "1d", date(2025, 1, 2), 1.0, 1.0, 1.0, 1.0, 0.0)],
    "source string, symbol string, bar_interval string, bar_date date, open double, high double, "
    "low double, close double, volume double")
only = monthly_summary(zero_day).first()
assert (only.observed_sessions, only.total_volume) == (1, 0.0), "a zero-volume day still counts"
print("Inline checks passed (practice data, not live data):", found)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Fingerprint of the published tables
# MAGIC **In plain words:** a short summary of what is stored. Run the pipeline again on the same batch and
# MAGIC this summary must not change.
# MAGIC
# MAGIC **Check yourself:** why can the replay not create duplicates? (Silver merges on the key, quarantine
# MAGIC replaces this batch, and Gold is rebuilt from Silver.)

# COMMAND ----------
def fingerprint(df):
    """Row count and an order-independent hash of the rows (decimals rounded to 6 places)."""
    cells = [F.round(n, 6) if t == "double" else F.col(n) for n, t in df.dtypes]
    row = df.agg(F.count(F.lit(1)).alias("rows"),
                 F.sum(F.xxhash64(*cells).cast("decimal(38,0)")).alias("hash")).first()
    return {"rows": row.rows, "hash": str(row.hash)}

quarantine = spark.table(table("quarantine")).where(F.col("batch_id") == batch_id)
duplicates = silver.groupBy(*series, "bar_date").count().where("count > 1").count()
dbutils.notebook.exit(json.dumps({
    "silver": fingerprint(silver), "quarantine_this_batch": fingerprint(quarantine),
    "gold_monthly": fingerprint(gold_monthly), "gold_crossovers": fingerprint(published),
    "silver_duplicate_keys": duplicates,
    "events": [f"{r.symbol} {r.bar_date} {r.signal_type}" for r in events.collect()],
    "reconciliation": reconciliation, "inline_checks": "passed",
}))
