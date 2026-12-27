# Plan: Spark Homework 1, built as a lesson

Status: **built and run, 2026-12-27.** Results are in [`../evidence.md`](../evidence.md). Layout, quarantine, DQX and diagram decisions are made (section 10).

The spec and rubric are in [`../README.md`](../README.md). If this plan disagrees with it, the README wins.

**Guiding idea:** build this the way we would build a real production flow (checked inputs, safe reruns, kept rejects, jobs as code, recorded evidence), and write it so others can learn from it. See [`../GUIDE.md`](../GUIDE.md), including what production would still need.

## 1. What we will build

One Databricks job, deployed with an asset bundle, that runs three notebooks on serverless compute:

| Task | Reads | Writes | Hands over |
| --- | --- | --- | --- |
| `bronze` (`01_bronze.py`) | Yahoo Finance | `<prefix>_bronze`, `<prefix>_api_calls` | `batch_id` as a task value |
| `silver` (`02_silver.py`) | that Bronze batch | `<prefix>_silver`, `<prefix>_quarantine` | `batch_id` |
| `gold` (`03_gold.py`) | `<prefix>_silver` | `<prefix>_gold_monthly`, `<prefix>_gold_crossovers` | nothing |

A failed task stops the tasks after it.

## 2. Design requirements

| # | Requirement | How the plan meets it |
| --- | --- | --- |
| 1 | Python way and SQL way; SQL only displays | Each transformation is shown twice. Same notebook, paired: SQL cell, Python cell, then a check that both give the same rows. Python displays and writes; SQL cells only read and display. |
| 2 | Explain every section | Every heading has a markdown cell: why, concept, code, what to expect, check yourself. |
| 3 | DQX for Silver quarantine | Checks written as DQX metadata; split into good and bad rows. See section 4. |
| 4 | Mermaid diagrams and banners | A banner at the top of each notebook and a diagram where it helps. See section 7. |
| 5 | Don't reinvent what exists | Start from the lab notebooks. See section 6. |
| 6 | An excellent lake flow diagram | Grouped by layer, color coded, with a legend. Draft in section 8. |
| 7 | Asset bundle job passing `batch_id` | `databricks.yml` with three dependent tasks. See section 3. |
| 8 | A lesson for others | Plain words, run order, common mistakes, and check questions. |
| 9 | Ask, don't assume | Open decisions are in section 10. |

## 3. Job and `batch_id` handoff

- `bronze` calls `dbutils.jobs.taskValues.set(key="batch_id", value=batch_id)`.
- `silver` receives it as a parameter: `batch_id: "{{tasks.bronze.values.batch_id}}"`.
- `silver` depends on `bronze`, and `gold` depends on `silver`.
- `catalog`, `schema` and `prefix` are bundle variables, so all three tasks get the same values.
- Replay: run `silver` and `gold` with a saved `batch_id`, without fetching from Yahoo again.

Planned run settings (**proposed**):

| Setting | Value |
| --- | --- |
| catalog / schema | `workspace` / `default` |
| prefix | `hw1` |
| symbols | default `AAPL,MSFT,NVDA`; any Yahoo ticker can be given |
| start / end (exclusive) | `2025-01-01` / `2026-12-25`, about two years, well over 201 bars |
| `inject_bad_bar`, `run_storage_lab` | `no` |

## 3a. Bronze: Yahoo API limiter

The lab's Bronze code has no call limiter, so we add one (`CallBudget`).

**Why:** Yahoo publishes no rate limit and can block an IP that calls too often. We ration ourselves. The notebook explains this in a short section.

| Guard | Default | What happens |
| --- | --- | --- |
| Minimum pause between calls | 2 seconds | the limiter waits |
| Rolling hourly budget | 30 calls | the task fails without calling Yahoo |
| Cooldown after a rate-limit (429) answer | 30 minutes | all calls are refused; never retried |

- `acquire()` runs before every Yahoo call: one per symbol, so 3 per normal run. A retry also spends a call.
- **Storage (decided):** a Delta table `<prefix>_api_calls` in place of the JSON file, because serverless local disk does not survive between runs. Python loads and saves the call history with DataFrame operations.
- A new `prefix` starts with an empty budget. The job allows one run at a time, so two runs cannot both take the last slot.
- A failed Bronze task stops Silver and Gold. Replaying a saved `batch_id` makes no Yahoo call.
- Inline checks with a fake clock: pacing, spent budget, cooldown.

## 4. Silver: checks, DQX and quarantine

Order matters: a rejected row gets exactly one reason.

**Who writes:** Python. DQX splits the rows into good and bad DataFrames; Python merges the good rows into Silver (`DeltaTable.merge`) and replaces this batch's rows in the single `<prefix>_quarantine` table. A SQL cell shows the same checks as a `CASE` expression, only to display and compare.

The `CHECK` constraint has no DataFrame method, so a Python cell adds it with `spark.sql`.

| Order | Check | Level | Result |
| --- | --- | --- | --- |
| 0 | Collapse exact duplicates | not a check | one copy stays |
| 1 | `missing_or_unparseable_record` | error | quarantine |
| 2 | `invalid_session_date` | error | quarantine |
| 3 | `invalid_ohlcv` | error | quarantine |
| 4 | `weekend_session` | error | quarantine |
| 5 | `fractional_volume` | error | quarantine |
| 6 | `conflicting_bar_key`, among the rows that survived | error | quarantine |
| 7 | `zero_volume`, among accepted rows | warning | kept in Silver and counted |

Things DQX does that we must handle, and will explain in the notebook:

- DQX evaluates every check on its own, so a Saturday bar with volume `10.5` would collect two errors. Each check's expression will pass rows that an earlier check already rejected.
- According to the DQX reference, a `warn` row lands in both the good and the bad DataFrame. Quarantine must keep only rows with errors. We will test this.
- How `sql_expression` treats `NULL` is not documented in the pages read. Every expression will handle `NULL` explicitly, and an inline check will test it.
- `conflicting_bar_key` depends on other rows, so it runs as a window step after the DQX split.
- Version: `databricks-labs-dqx==0.17.2` (latest on PyPI, needs Python 3.10 to 3.12).

Kept from the lab: exact-duplicate collapse, rejection reasons, Delta `NOT NULL` and `CHECK` constraints, the merge key `(source, symbol, bar_interval, bar_date)`, and per-batch quarantine replacement.

## 5. Gold

- Monthly rollup, as in the lab.
- `sma_50` and `sma_200`: window partitioned by `(source, symbol, bar_interval)`, ordered by `bar_date`, null until the window is full.
- `lag` gets the previous session; emit `golden_cross` or `death_cross` only on a strict cross.
- `CREATE OR REPLACE TABLE`, so reruns give the same rows.

## 6. Starting point

From `medallion-architecture-lab`: the Bronze fetch, `fetch_yahoo.py`, Silver checks, merge and monthly rollup. Added: the call limiter, a retry that never retries a rate limit, and a pandas cross-check of the Spark SMA.

## 7. Banners and diagrams in notebooks

Databricks documentation does not say that `%md` cells render Mermaid, so we treat it as unsupported. **Decided:** a `displayHTML` cell that loads `mermaid.js` from a CDN and renders each banner and diagram.

- They appear only after the cell runs.
- Loading a CDN script is not confirmed in the docs, so we test it first. If it is blocked, we stop and choose again.
- `lake-flow.md` holds the same Mermaid source, which GitHub renders.

## 8. Lake flow diagram (first draft; the final one is in [`../lake-flow.md`](../lake-flow.md))

```mermaid
flowchart LR
    Y([Yahoo Finance<br/>AAPL · MSFT · NVDA]):::source

    subgraph BZ[BRONZE: capture]
        B[(prefix_bronze<br/>raw snapshots)]:::bronze
    end

    subgraph SV[SILVER: validate]
        direction TB
        BASE{Baseline checks}:::check
        WK{1 · Weekend?}:::check
        FR{2 · Fractional volume?}:::check
        CF{3 · Conflicting key?}:::check
        ZV[/zero_volume warning count/]:::warn
        S[(prefix_silver)]:::silver
        Q[(prefix_quarantine<br/>reject_reason + batch_id)]:::reject
    end

    subgraph GD[GOLD: serve]
        direction TB
        M[(prefix_gold_monthly)]:::gold
        SMA[SMA 50 / 200<br/>compare with previous session]:::calc
        X[(prefix_gold_crossovers)]:::gold
    end

    Y -->|daily bars| B
    B ==>|batch_id| BASE
    BASE -->|pass| WK -->|weekday| FR -->|whole| CF -->|unique| S
    BASE -.->|baseline reason| Q
    WK -.->|weekend_session| Q
    FR -.->|fractional_volume| Q
    CF -.->|conflicting_bar_key| Q
    S -.->|volume = 0, row stays| ZV
    S --> M
    S --> SMA --> X

    classDef source fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e
    classDef bronze fill:#f3d9b8,stroke:#8c5a2b,color:#4a2c0f
    classDef silver fill:#e5e7eb,stroke:#6b7280,color:#111827
    classDef gold fill:#fde68a,stroke:#b45309,color:#451a03
    classDef check fill:#ede9fe,stroke:#6d28d9,color:#2e1065
    classDef reject fill:#fee2e2,stroke:#b91c1c,color:#450a0a
    classDef warn fill:#ffedd5,stroke:#ea580c,color:#431407
    classDef calc fill:#dcfce7,stroke:#15803d,color:#052e16
```

The final version will add a legend and trace two example rows: a rejected weekend bar and an accepted zero-volume bar, labeled as inline-check examples if the live data has none.

## 9. Build order, testing and deliverables

1. Branch `feat/lakeflow-pipeline`.
2. First, small tests in the workspace: Yahoo is reachable, DQX installs on serverless, diagrams display.
3. Bronze, Silver, Gold, then the bundle.
4. Inline checks on constructed rows: weekend + fractional gets only `weekend_session`; weekday fractional gets `fractional_volume`; zero volume counts as one session; golden and death cross; warm-up and same-side rows emit nothing.
5. Deploy and run the job, replay the same `batch_id`, compare.
6. `evidence.md` with real output only, personal account details removed; `lake-flow.md`.

Files: `01_bronze.py`, `02_silver.py`, `03_gold.py`, `fetch_yahoo.py`, `call_limiter.py`, `lesson_ui.py`, `databricks.yml`, `GUIDE.md`, `evidence.md`, `lake-flow.md`.

## 10. Decisions

| Decision | Choice (2026-12-27) |
| --- | --- |
| Python and SQL layout | Same notebook, paired cells |
| Quarantine | One `<prefix>_quarantine` table with `reject_reason` |
| Who writes | Python (DQX splits, Python writes); SQL cells only display |
| Banners and diagrams | Live `displayHTML` with Mermaid |
| Yahoo limiter | `CallBudget`, stored in a Delta table |
| Tickers | Default AAPL, MSFT, NVDA; not restricted to them |

Also decided: `weekend_session` covers only AAPL, MSFT and NVDA, and the run settings in section 3.

One limit of the SQL way: the Yahoo download and DQX are Python libraries. Bronze shows both ways only after the download.
