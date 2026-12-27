"""A polite-caller guard for Yahoo Finance.

Yahoo publishes no rate limit and can block an address that calls too often, so we limit
ourselves in three ways:

1. a minimum pause between two calls,
2. a budget of calls in any rolling hour,
3. a cooldown after Yahoo answers "too many requests".

The call history lives in a Delta table because the local disk of serverless compute
disappears after each run.
"""

import time

from pyspark.sql import functions as F

HOUR = 3600.0


class BudgetExceeded(RuntimeError):
    """We must not call Yahoo right now. Waiting is the only fix, so never retry this."""


class MemoryCallStore:
    """Call history kept in memory. Used by the checks, so they never touch real tables."""

    def __init__(self):
        self.calls, self.blocked_until = [], 0.0

    def load(self, since):
        return sorted(t for t in self.calls if t > since), self.blocked_until

    def record_call(self, at):
        self.calls.append(at)

    def record_cooldown(self, at, until):
        self.blocked_until = until


class DeltaCallStore:
    """Call history kept in a Delta table. Rows are only ever added."""

    def __init__(self, spark, table):
        from delta.tables import DeltaTable

        self.spark, self.table = spark, table
        (DeltaTable.createIfNotExists(spark).tableName(table)
         .addColumn("event", "STRING", nullable=False)
         .addColumn("at_epoch", "DOUBLE", nullable=False)
         .addColumn("blocked_until", "DOUBLE")
         .execute())

    def load(self, since):
        history = self.spark.table(self.table)
        calls = [row.at_epoch for row in history
                 .where((F.col("event") == "call") & (F.col("at_epoch") > since))
                 .orderBy("at_epoch").collect()]
        blocked_until = history.agg(F.max("blocked_until")).first()[0]
        return calls, blocked_until or 0.0

    def _add(self, event, at, until):
        row = self.spark.createDataFrame(
            [(event, float(at), until)], "event string, at_epoch double, blocked_until double")
        row.write.mode("append").saveAsTable(self.table)

    def record_call(self, at):
        self._add("call", at, None)

    def record_cooldown(self, at, until):
        self._add("cooldown", at, float(until))


class CallBudget:
    """Ask `acquire()` for permission before every call. Clock and sleep can be faked."""

    def __init__(self, store, *, min_interval=2.0, max_per_hour=30, cooldown_seconds=1800.0,
                 clock=time.time, sleep=time.sleep):
        self.store = store
        self.min_interval, self.max_per_hour = min_interval, max_per_hour
        self.cooldown_seconds = cooldown_seconds
        self.clock, self.sleep = clock, sleep

    def acquire(self):
        now = self.clock()
        calls, blocked_until = self.store.load(now - HOUR)
        if blocked_until > now:
            raise BudgetExceeded(f"Cooling down for another {blocked_until - now:.0f}s.")
        if len(calls) >= self.max_per_hour:
            raise BudgetExceeded(
                f"Hourly budget of {self.max_per_hour} calls is spent; "
                f"next slot in {calls[0] + HOUR - now:.0f}s.")
        if calls and (pause := calls[-1] + self.min_interval - now) > 0:
            self.sleep(pause)
        self.store.record_call(self.clock())

    def trip_cooldown(self):
        now = self.clock()
        self.store.record_cooldown(now, now + self.cooldown_seconds)


def call_with_budget(budget, call, *, rate_limit_errors, attempts=3, base_delay=1.0,
                     sleep=time.sleep):
    """Run `call` under the budget, retrying passing failures but never a rate limit."""
    for attempt in range(1, attempts + 1):
        budget.acquire()  # every attempt spends one call
        try:
            return call()
        except rate_limit_errors as exc:
            budget.trip_cooldown()
            raise BudgetExceeded("Yahoo said 'too many requests'; cooling down.") from exc
        except Exception:
            if attempt == attempts:
                raise
            sleep(base_delay * 2 ** (attempt - 1))  # wait 1s, then 2s
