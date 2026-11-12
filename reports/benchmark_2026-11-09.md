# Spark versus single-node benchmark, snapshot 2026-11-09

One full silver + gold rebuild of the 2026-11-09 snapshot (median wall-clock, peak resident memory of the whole process tree): Spark (local[*]) 259 s at 4.2 GiB peak; pandas 81 s at 6.2 GiB peak; DuckDB 16 s at 6.2 GiB peak. Spark is 16.4x slower than DuckDB on this input.

## Results

| Engine | Runs ok | Median wall s | Median build s | Peak memory GiB (median) | Rows out | Differing building-years vs Spark gold (core / all columns) |
|---|---|---|---|---|---|---|
| Spark (local[*]) | 3/3 | 259.3 | 258.9 | 4.19 | 4,595,719 | 0 / 0 |
| pandas | 3/3 | 80.8 | 80.3 | 6.15 | 4,595,719 | 0 / 0 |
| DuckDB | 3/3 | 15.8 | 15.4 | 6.25 | 4,595,719 | 0 / 0 |

Wall seconds is the whole subprocess, from launch to exit, so it includes interpreter start, imports and, for Spark, JVM and session start. Build seconds is measured inside the worker from the start of the pipeline (Spark session creation included, imports excluded) to the last output write.

Every run:

| Engine | Run | Status | Wall s | Build s | Peak memory GiB | Differing building-years (core / all) |
|---|---|---|---|---|---|---|
| Spark (local[*]) | 1 | ok | 235.6 | 235.3 | 4.61 | 0 / 0 |
| Spark (local[*]) | 2 | ok | 275.2 | 274.6 | 4.19 | 0 / 0 |
| Spark (local[*]) | 3 | ok | 259.3 | 258.9 | 3.73 | 0 / 0 |
| pandas | 1 | ok | 80.8 | 80.3 | 6.15 | 0 / 0 |
| pandas | 2 | ok | 75.2 | 74.9 | 6.31 | 0 / 0 |
| pandas | 3 | ok | 96.4 | 96.0 | 5.83 | 0 / 0 |
| DuckDB | 1 | ok | 19.2 | 18.8 | 5.18 | 0 / 0 |
| DuckDB | 2 | ok | 15.8 | 15.4 | 6.25 | 0 / 0 |
| DuckDB | 3 | ok | 15.4 | 14.9 | 7.04 | 0 / 0 |

## Correctness gate

Each engine's gold is compared with data/gold/2026-11-09/building_year.parquet (the committed Spark output) by full outer join on (year, bbl). A building-year differs when it is missing on either side or any compared column is not equal (null-safe). "Core" is complaints, problems, problems_violation_issued, problems_no_access, problems_heat, viol_condition, viol_admin, viol_orders, viol_bc, viol_bc_open_dec31. "All" is every column the reference has and the engine also produced.

- Spark (local[*]): 4,595,719 rows against 4,595,719 in the reference; 0 only in the reference, 0 only in the engine; 53 columns compared; no differing column.
- pandas: 4,595,719 rows against 4,595,719 in the reference; 0 only in the reference, 0 only in the engine; 53 columns compared; no differing column.
- DuckDB: 4,595,719 rows against 4,595,719 in the reference; 0 only in the reference, 0 only in the engine; 53 columns compared; no differing column.

## Machine and versions

- Machine: Apple M5, 10 logical cores, 16.0 GiB RAM, Darwin 25.4.0 (arm64).
- Python 3.12.12; pyspark 4.1.4, pandas 3.1.1, duckdb 2.0.0, pyarrow 26.0.1, numpy 2.5.4, psutil 7.2.2.
- Spark: local[*], driver memory 8g, spark.sql.shuffle.partitions 64, default parallelism 10, Java 21.0.12.1.
- DuckDB memory_limit 8GB (same budget as the Spark driver heap); pandas has no limit of its own.
- Analysis period 2020 to 2025. Bronze inputs: complaints 543 MB, violations 560 MB, pluto 205 MB, hpd_buildings 8 MB.

## Method

- Work done by every engine: read bronze complaints, violations, PLUTO and the HPD building list; fill missing BBLs from the HPD crosswalk; classify complaint outcomes and violation kinds with the rules in rules.py; write silver (partitioned by year); tag records against the PLUTO-based universe; compute building-year complaint and violation metrics and the December 31 open-violation stock; write the rejects and the building-year gold.
- Spark runs the functions in silver.py unchanged. pandas (single_node.py) uses the Python reference rules per distinct text and vectorised pandas for the rest. DuckDB (single_node_duckdb.py) reuses the SQL strings from rules.py and hand-written SQL for the joins and aggregates.
- Not timed and not run: the invariant checks and manifest assembly of scripts/build_gold.py (row reconciliation, duplicate keys, vocabulary checks, the summary tables). They are Spark actions on the same data and would add to the Spark time only.
- Each run is a fresh subprocess; outputs go to a temporary directory under the system temp dir (removed after the comparison), so the real silver and gold are untouched.
- Memory: the parent samples the resident set size of the worker and every child process (the Spark JVM included) every 0.2 s with psutil and reports the peak of the sum. Runs above 13.0 GiB are killed. Sampling can miss spikes shorter than the interval, and macOS may compress idle pages, which lowers RSS compared with the true footprint.
- File cache: all four bronze inputs (1.23 GiB) were read once before the first run (0.19 s), so every run starts with a warm OS file cache. A cold-cache run was not attempted because dropping the macOS cache needs root.
- Runs per engine: 3; the machine was otherwise idle. Date: 2026-11-12.

## What this means for the choice of Spark

At this size (1.3 GB of bronze parquet) on one 16 GB machine the ranking by median wall-clock is DuckDB 16 s, pandas 81 s, Spark (local[*]) 259 s. The lowest peak memory is Spark (local[*]) at 4.2 GiB. Spark is therefore not the fastest choice here. Plausible reasons, which this benchmark does not isolate: local mode pays for JVM and session start, task scheduling and shuffle files on local disk, work that a single in-process engine does not need when the whole input fits in one machine's memory.

What Spark buys is not visible in a single-machine timing: the same silver.py and build_gold.py code runs unchanged on a cluster, so a larger input such as the raw 311 service-request history or many more snapshots would not need a rewrite, whereas the pandas version holds its working set in RAM and would need to be redesigned once it no longer fits. DuckDB can spill to disk and stretches further on one machine, but it does not scale out. Spark is also a course requirement, and the Spark implementation is the reference these benchmark gold comparisons are checked against.

Limits of the comparison: one machine, Spark in local mode only (so no network or cluster overhead is measured, and none of its scale-out benefit), default-ish tuning for all engines (the Spark shuffle partition count and driver memory are the project's settings, not tuned for this benchmark), a warm file cache, three runs per engine with a median rather than a distribution, memory measured by sampled RSS, and a pandas and DuckDB implementation written for this benchmark by the same author as the Spark one. The numbers describe this snapshot and this logic, not the engines in general.

## Phase timings of the first successful run (seconds from start)

- Spark (local[*]): start Spark session 0.04; read bronze PLUTO and HPD 5.43; crosswalk 10.92; write silver complaints 12.74; write silver violations 83.84; universe, tagging and metrics 131.49; write gold 133.22; write rejects 227.99; finished 235.3.
- pandas: load pluto and hpd_buildings 0.37; crosswalk and universe 0.6; load complaints 5.17; complaints silver 7.29; write complaints silver 9.4; complaints tag and metrics 15.15; write complaints rejects 16.88; load violations 17.01; violations silver 17.56; write violations silver 42.55; violations tag and metrics 68.35; open at year end 70.48; building-year gold 75.12; finished 80.3.
- DuckDB: pluto years check 0.17; crosswalk 0.18; complaints silver 0.19; violations silver 9.02; universe 14.53; complaints tag and metrics 15.07; write complaints rejects 15.73; violations tag and metrics 15.97; open at year end 17.15; building-year gold 17.48; finished 18.8.
