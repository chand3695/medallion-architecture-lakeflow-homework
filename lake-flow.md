# Lake flow: from Yahoo Finance to signals

**In one sentence:** daily stock prices are copied as they arrive, checked row by row, and only the rows that pass are turned into monthly summaries and trend signals.

```mermaid
flowchart TB
    Y([Yahoo Finance<br/>daily bars: AAPL, MSFT, NVDA by default]):::source
    LIM{{Call limiter<br/>2 s pause · 30 per hour · cooldown}}:::check
    CALLS[(hw2_api_calls)]:::silver

    subgraph BZ[" 🥉 BRONZE · keep what arrived "]
        B[(hw2_bronze<br/>one raw page per symbol and batch)]:::bronze
    end

    subgraph SV[" 🥈 SILVER · check every row &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp; "]
        U[Unpack into daily rows<br/>drop exact duplicates]:::calc
        BASE{Baseline checks<br/>readable · date · prices}:::check
        WK{① Weekend?}:::check
        FR{② Fractional volume?}:::check
        CF{Two different versions<br/>of one day?}:::check
        S[(hw2_silver<br/>accepted bars)]:::silver
        W[/③ zero_volume warning count<br/>reported in Silver's output/]:::warn
        Q[(hw2_quarantine<br/>row + reject_reason + batch_id)]:::reject
    end

    subgraph GD[" 🥇 GOLD · answer questions "]
        AGG[Group by month]:::calc
        SMA[SMA 50 and SMA 200<br/>compare with previous session]:::calc
        M[(hw2_gold_monthly)]:::gold
        X[(hw2_gold_crossovers<br/>golden_cross · death_cross)]:::gold
    end

    Y --> LIM --> B
    LIM <--> CALLS
    B == "batch_id handoff (job task value)" ==> U
    U --> BASE
    BASE -- pass --> WK
    WK -- weekday --> FR
    FR -- whole number --> CF
    CF -- one version --> S
    BASE -. "missing_or_unparseable_record<br/>invalid_session_date · invalid_ohlcv" .-> Q
    WK -. weekend_session .-> Q
    FR -. fractional_volume .-> Q
    CF -. conflicting_bar_key .-> Q
    S -. "volume = 0: row stays in Silver" .-> W
    S --> AGG --> M
    S --> SMA --> X

    classDef source fill:#e0f2fe,stroke:#0369a1,stroke-width:2px,color:#0c4a6e
    classDef bronze fill:#f3d9b8,stroke:#8c5a2b,stroke-width:2px,color:#4a2c0f
    classDef silver fill:#e5e7eb,stroke:#4b5563,stroke-width:2px,color:#111827
    classDef gold fill:#fde68a,stroke:#b45309,stroke-width:2px,color:#451a03
    classDef check fill:#ede9fe,stroke:#6d28d9,stroke-width:2px,color:#2e1065
    classDef reject fill:#fee2e2,stroke:#b91c1c,stroke-width:2px,color:#450a0a
    classDef warn fill:#ffedd5,stroke:#ea580c,stroke-width:2px,color:#431407
    classDef calc fill:#dcfce7,stroke:#15803d,stroke-width:2px,color:#052e16
    style BZ fill:#fdf6ee,stroke:#8c5a2b,stroke-width:2px
    style SV fill:#f8fafc,stroke:#4b5563,stroke-width:2px
    style GD fill:#fffbeb,stroke:#b45309,stroke-width:2px
```

## Legend

| Color | Meaning |
| --- | --- |
| Blue | outside source |
| Bronze, grey, gold | saved tables of each layer (the call history is grey too) |
| Purple | a yes/no check or guard |
| Green | a calculation |
| Red | rejected rows |
| Orange | warning, not a rejection |
| Dotted arrow | something set aside or reported |
| Thick arrow | the `batch_id` handoff |

The circled numbers are the three new Silver checks, in the order they run. The other boxes are the checks kept from the starting lab.

Quarantine has no arrow into Gold: rejected rows never reach a report.

## Follow two rows

Both examples are **inline checks** (invented practice rows, never saved). The live run had no rejected and no zero-volume rows.

```mermaid
flowchart TB
    subgraph R["inline check: rejected weekend bar"]
        direction LR
        A[/"AAPL, Saturday 2025-01-04<br/>volume 10.5"/]:::warn --> A1{Baseline}:::check -- pass --> A2{"① Weekend?"}:::check -- yes --> A3[(Quarantine<br/>weekend_session + batch_id)]:::reject
    end
    subgraph K["inline check: accepted zero-volume bar"]
        direction LR
        Z[/"AAPL, Tuesday 2025-01-07<br/>volume 0"/]:::warn --> Z1{Baseline}:::check -- pass --> Z2{"① Weekend?"}:::check -- weekday --> Z3{"② Fractional?"}:::check -- "0 is whole" --> Z4{Conflicting<br/>versions?}:::check -- "only one" --> Z5[(Silver)]:::silver --> Z6[(Gold monthly rollup<br/>1 session, volume 0)]:::gold
        Z5 -.-> Z7[/"③ zero_volume count +1"/]:::warn
    end
    R ~~~ K

    classDef silver fill:#e5e7eb,stroke:#4b5563,color:#111827
    classDef gold fill:#fde68a,stroke:#b45309,color:#451a03
    classDef check fill:#ede9fe,stroke:#6d28d9,color:#2e1065
    classDef reject fill:#fee2e2,stroke:#b91c1c,color:#450a0a
    classDef warn fill:#ffedd5,stroke:#ea580c,color:#431407
```

The Saturday row also has a fractional volume, but it gets only one reason, because the weekend check runs first.
