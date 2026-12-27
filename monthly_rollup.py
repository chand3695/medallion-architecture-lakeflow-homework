"""The Gold monthly rollup, kept here so that Silver's practice rows can go through the very same code."""

from pyspark.sql import functions as F

SERIES = ("source", "symbol", "bar_interval")


def monthly_summary(bars):
    """One row per series and month, built from accepted daily bars."""
    return (bars.groupBy(*SERIES, F.trunc("bar_date", "month").alias("bar_month"))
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
