-- Every table check quoted in evidence.md. Run in the Databricks SQL editor, one statement at a time.
-- Tables: workspace.default.hw2_*

-- 1. Bronze: one batch, one page per symbol
SELECT batch_id, count(*) AS pages, count(DISTINCT symbol) AS symbols
FROM workspace.default.hw2_bronze GROUP BY batch_id;

-- 2. Yahoo calls made
SELECT event, count(*) AS rows FROM workspace.default.hw2_api_calls GROUP BY event;

-- 3. Silver: accepted bars per symbol
SELECT symbol, count(*) AS bars, min(bar_date) AS first_day, max(bar_date) AS last_day
FROM workspace.default.hw2_silver GROUP BY symbol ORDER BY symbol;

-- 4. Silver: sample dates and volumes
SELECT bar_date, symbol, volume FROM workspace.default.hw2_silver
ORDER BY bar_date DESC, symbol LIMIT 6;

-- 5. Silver: duplicate bar keys (expect no rows)
SELECT source, symbol, bar_interval, bar_date FROM workspace.default.hw2_silver
GROUP BY ALL HAVING count(*) > 1;

-- 6. Quarantine counts by reason (no rows means no rejects)
SELECT batch_id, reject_reason, count(*) AS rows FROM workspace.default.hw2_quarantine
GROUP BY ALL;

-- 7. Gold monthly against Silver, one ticker and month (the two rows must match)
SELECT 'gold_monthly' AS source_table, observed_sessions AS sessions, total_volume
FROM workspace.default.hw2_gold_monthly WHERE symbol = 'AAPL' AND bar_month = DATE '2025-10-01'
UNION ALL
SELECT 'silver rows', count(*), sum(volume)
FROM workspace.default.hw2_silver WHERE symbol = 'AAPL' AND trunc(bar_date, 'MONTH') = DATE '2025-10-01';

-- 8. Gold monthly covers every Silver bar (the two numbers must match)
SELECT (SELECT sum(observed_sessions) FROM workspace.default.hw2_gold_monthly) AS gold_sessions,
       (SELECT count(*) FROM workspace.default.hw2_silver) AS silver_rows;

-- 9. Published crossover events
SELECT * FROM workspace.default.hw2_gold_crossovers ORDER BY symbol, bar_date;

-- 10. Previous and current averages for each published event
WITH averages AS (
  SELECT source, symbol, bar_interval, bar_date,
    row_number() OVER s AS session_no,
    CASE WHEN count(close) OVER w50 = 50
         THEN avg(close) OVER w50 END AS sma_50,
    CASE WHEN count(close) OVER w200 = 200
         THEN avg(close) OVER w200 END AS sma_200
  FROM workspace.default.hw2_silver
  WINDOW s AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date),
    w50 AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date
            ROWS BETWEEN 49 PRECEDING AND CURRENT ROW),
    w200 AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date
             ROWS BETWEEN 199 PRECEDING AND CURRENT ROW)
), paired AS (
  SELECT *, lag(sma_50) OVER s AS prev_sma_50, lag(sma_200) OVER s AS prev_sma_200
  FROM averages
  WINDOW s AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date)
)
SELECT p.symbol, p.bar_date, p.session_no,
  round(prev_sma_50, 4) AS prev_sma_50, round(prev_sma_200, 4) AS prev_sma_200,
  round(p.sma_50, 4) AS sma_50, round(p.sma_200, 4) AS sma_200, x.signal_type
FROM paired p JOIN workspace.default.hw2_gold_crossovers x
  USING (source, symbol, bar_interval, bar_date)
ORDER BY p.symbol, p.bar_date;

-- 11. Warm-up and same-side rows for MSFT: chosen session numbers, with their signal (empty = none)
WITH averages AS (
  SELECT source, symbol, bar_interval, bar_date,
    row_number() OVER s AS session_no,
    CASE WHEN count(close) OVER w50 = 50
         THEN avg(close) OVER w50 END AS sma_50,
    CASE WHEN count(close) OVER w200 = 200
         THEN avg(close) OVER w200 END AS sma_200
  FROM workspace.default.hw2_silver WHERE symbol = 'MSFT'
  WINDOW s AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date),
    w50 AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date
            ROWS BETWEEN 49 PRECEDING AND CURRENT ROW),
    w200 AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date
             ROWS BETWEEN 199 PRECEDING AND CURRENT ROW)
)
SELECT a.session_no, a.bar_date, round(a.sma_50, 4) AS sma_50, round(a.sma_200, 4) AS sma_200,
  x.signal_type
FROM averages a LEFT JOIN workspace.default.hw2_gold_crossovers x
  USING (source, symbol, bar_interval, bar_date)
WHERE session_no IN (1, 49, 50, 199, 200, 201) OR session_no BETWEEN 415 AND 419
ORDER BY session_no;

-- 12. Events in any series during warm-up (expect 0)
WITH numbered AS (
  SELECT source, symbol, bar_interval, bar_date,
    row_number() OVER (PARTITION BY source, symbol, bar_interval ORDER BY bar_date) AS session_no
  FROM workspace.default.hw2_silver
)
SELECT count(*) AS warm_up_events FROM numbered n
JOIN workspace.default.hw2_gold_crossovers x USING (source, symbol, bar_interval, bar_date)
WHERE session_no <= 200;
