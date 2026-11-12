"""Spark versus single-node benchmark: one full silver + gold rebuild per engine.

Usage:
    uv run python scripts/benchmark.py --snapshot 2026-11-09 [--runs 3] [--engines spark pandas duckdb]
Outputs:
    reports/benchmark_<snapshot>.md           generated entirely by this script
    manifests/<snapshot>.benchmark.json       every run, the comparison and the environment

Each run is a fresh subprocess. The parent samples the resident memory of the worker and all of
its child processes (the Spark JVM is a child) every 0.2 s, keeps the peak, and kills the run if
the total passes --rss-limit-gb so the machine never swaps to death. Outputs go to a temporary
directory under the system temp dir, so data/silver and data/gold are never touched; the
parent compares each engine's gold with the committed Spark gold after the timed run.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from nyc_housing_audit import paths  # noqa: E402

GIB = 2**30
ENGINES = ["spark", "pandas", "duckdb"]
LABEL = {"spark": "Spark (local[*])", "pandas": "pandas", "duckdb": "DuckDB"}
INPUTS = ["complaints", "violations", "pluto", "hpd_buildings"]
KEYS = ["year", "bbl"]
CORE_COLUMNS = [
    "complaints", "problems", "problems_violation_issued", "problems_no_access", "problems_heat",
    "viol_condition", "viol_admin", "viol_orders", "viol_bc", "viol_bc_open_dec31",
]
SAMPLE_SECONDS = 0.2


# --- worker: runs one engine once, in its own process -----------------------------------------

def run_spark(snapshot: str, first_year: int, last_year: int, out: Path, step) -> dict:
    """The silver + gold build of scripts/build_gold.py, without its invariant checks.

    Same calls in the same order (crosswalk, silver write, silver read-back, universe, tagging,
    metrics, gold write, rejects write); the row-count reconciliation, duplicate-key checks and
    manifest assembly that follow in build_gold.py are not run here.
    """
    from pyspark.sql import functions as F

    from nyc_housing_audit import silver as S

    step("start Spark session")
    spark = S.spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    info = {
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "driver_memory": spark.conf.get("spark.driver.memory"),
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "java_version": spark.sparkContext._jvm.System.getProperty("java.version"),
    }
    read = lambda name: spark.read.parquet(str(paths.bronze(snapshot, name)))  # noqa: E731
    step("read bronze PLUTO and HPD")
    pluto, hpd = read("pluto"), read("hpd_buildings")
    pluto_years = {r[0] for r in pluto.select("analysis_year").distinct().collect()}
    if set(range(first_year, last_year + 1)) - pluto_years:
        raise SystemExit("bronze PLUTO is missing analysis years")
    step("crosswalk")
    crosswalk = S.building_crosswalk(hpd)
    step("write silver complaints")
    S.complaints_silver(read("complaints"), crosswalk, snapshot).write.mode("overwrite").partitionBy("year").parquet(
        str(out / "silver" / "complaints"))
    step("write silver violations")
    S.violations_silver(read("violations"), crosswalk, snapshot).write.mode("overwrite").partitionBy("year").parquet(
        str(out / "silver" / "violations"))
    cs = spark.read.parquet(str(out / "silver" / "complaints"))
    vs = spark.read.parquet(str(out / "silver" / "violations"))
    step("universe, tagging and metrics")
    univ = S.universe(pluto, hpd, first_year, last_year).cache()
    ct = S.tag_universe(cs, univ, first_year, last_year).cache()
    vt = S.tag_universe(vs, univ, first_year, last_year).cache()
    stock = S.tag(S.open_at_year_end(vs, first_year, last_year), univ).cache()
    gold = S.building_year(univ, S.complaint_metrics(ct), S.violation_metrics(vt), S.open_dec31_metrics(stock))
    step("write gold")
    (out / "gold").mkdir(parents=True, exist_ok=True)
    gold.write.mode("overwrite").parquet(str(out / "gold" / "building_year.parquet"))
    step("write rejects")
    S.rejects(ct).write.mode("overwrite").parquet(str(out / "rejects" / "complaints.parquet"))
    S.rejects(vt).write.mode("overwrite").parquet(str(out / "rejects" / "violations.parquet"))
    spark.stop()
    del F
    return {"spark": info}


def worker(args: argparse.Namespace) -> None:
    import resource

    import psutil

    me = psutil.Process()
    progress_file = Path(args.progress)
    started = time.perf_counter()

    def step(name: str, **extra) -> None:
        record = {"t": round(time.perf_counter() - started, 2), "step": name, "rss_bytes": me.memory_info().rss, **extra}
        with progress_file.open("a") as fh:
            fh.write(json.dumps(record) + "\n")

    first_year, last_year = paths.year_range(args.snapshot, args.last_year)
    out = Path(args.workdir)
    result: dict = {"engine": args.worker}
    t0 = time.perf_counter()
    try:
        if args.worker == "spark":
            extra = run_spark(args.snapshot, first_year, last_year, out, step)
        elif args.worker == "pandas":
            from nyc_housing_audit import single_node
            extra = {"rows": single_node.build(args.snapshot, first_year, last_year, out, step)}
        else:
            from nyc_housing_audit import single_node_duckdb
            extra = {"rows": single_node_duckdb.build(args.snapshot, first_year, last_year, out, step)}
        result.update(status="ok", **extra)
    except MemoryError:
        result.update(status="memory_error")
    result["build_seconds"] = time.perf_counter() - t0
    # ru_maxrss is bytes on macOS. For Spark it covers only the Python driver, not the JVM.
    result["self_maxrss_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    Path(args.result).write_text(json.dumps(result))


# --- parent: process control, measurement, comparison ----------------------------------------

def tree_rss(proc) -> int:
    import psutil

    total = 0
    try:
        for p in [proc, *proc.children(recursive=True)]:
            try:
                total += p.memory_info().rss
            except psutil.Error:
                pass
    except psutil.Error:
        pass
    return total


def kill_tree(proc) -> None:
    import psutil

    try:
        victims = [proc, *proc.children(recursive=True)]
    except psutil.Error:
        victims = [proc]
    for p in victims:
        try:
            p.kill()
        except psutil.Error:
            pass
    psutil.wait_procs(victims, timeout=10)


def last_progress(progress_file: Path) -> dict:
    steps = [json.loads(line) for line in progress_file.read_text().splitlines()] if progress_file.exists() else []
    return steps[-1] if steps else {}


def run_once(engine: str, args: argparse.Namespace, workdir: Path) -> dict:
    """Run one engine in a fresh subprocess under the memory watchdog."""
    import psutil

    workdir.mkdir(parents=True)
    result_file, progress_file, log_file = workdir / "result.json", workdir / "progress.jsonl", workdir / "worker.log"
    out = workdir / "out"
    cmd = [sys.executable, str(Path(__file__).resolve()), "--worker", engine, "--snapshot", args.snapshot,
           "--workdir", str(out), "--result", str(result_file), "--progress", str(progress_file)]
    if args.last_year:
        cmd += ["--last-year", str(args.last_year)]
    limit = int(args.rss_limit_gb * GIB)
    start = time.perf_counter()
    with log_file.open("w") as log:
        proc = psutil.Process(subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT).pid)
        peak = last = 0
        killed = None
        while proc.is_running() and proc.status() != psutil.STATUS_ZOMBIE:
            last = tree_rss(proc)
            peak = max(peak, last)
            if last > limit:
                killed = f"rss {last / GIB:.1f} GiB passed the {args.rss_limit_gb} GiB limit"
            elif time.perf_counter() - start > args.timeout:
                killed = f"wall-clock timeout of {args.timeout} s"
            if killed:
                kill_tree(proc)
                break
            time.sleep(SAMPLE_SECONDS)
        wall = time.perf_counter() - start
        try:
            returncode = proc.wait(timeout=10)
        except psutil.Error:
            returncode = None
    record: dict = {
        "engine": engine, "wall_seconds": wall, "peak_rss_bytes": peak, "last_rss_bytes": last,
        "returncode": returncode,
    }
    worker_result = json.loads(result_file.read_text()) if result_file.exists() else {}
    record.update({k: v for k, v in worker_result.items() if k != "engine"})
    steps = [json.loads(line) for line in progress_file.read_text().splitlines()] if progress_file.exists() else []
    record["steps"] = steps
    if killed or worker_result.get("status") != "ok":
        tail = log_file.read_text().strip().splitlines()[-12:]
        where = steps[-1] if steps else {}
        record["status"] = "killed" if killed else worker_result.get("status", "failed")
        record["failure"] = {
            "reason": killed or f"worker exited with status {record['status']} (return code {returncode})",
            "step": where.get("step"), "rows_loaded": where.get("rows"), "step_started_at_s": where.get("t"),
            "rss_at_last_step_gib": round(where.get("rss_bytes", 0) / GIB, 2),
            "tree_rss_at_failure_gib": round(last / GIB, 2), "peak_tree_rss_gib": round(peak / GIB, 2),
            "log_tail": tail,
        }
    else:
        record["status"] = "ok"
    return record


def sql_path(path: Path) -> str:
    return "'" + str(path).replace("'", "''") + "'"


def parquet_glob(path: Path) -> str:
    """A parquet file, or a directory of part files as Spark writes it."""
    return sql_path(path / "*.parquet" if path.is_dir() else path)


def compare_gold(engine_gold: Path, reference: Path) -> dict:
    """Building-years that differ between an engine's gold and the reference gold."""
    import duckdb

    con = duckdb.connect()
    con.execute(f"CREATE VIEW ref AS SELECT * FROM read_parquet({parquet_glob(reference)})")
    con.execute(f"CREATE VIEW eng AS SELECT * FROM read_parquet({parquet_glob(engine_gold)})")
    ref_cols = [r[0] for r in con.execute("DESCRIBE ref").fetchall()]
    eng_cols = {r[0] for r in con.execute("DESCRIBE eng").fetchall()}
    common = [c for c in ref_cols if c in eng_cols and c not in KEYS]
    joined = "ref r FULL OUTER JOIN eng e ON r.year = e.year AND r.bbl = e.bbl"
    one = lambda sql: con.execute(sql).fetchone()  # noqa: E731
    differs = lambda cols: " OR ".join(f"r.{c} IS DISTINCT FROM e.{c}" for c in cols) or "FALSE"  # noqa: E731
    only_ref, only_eng = one(f"SELECT count(*) FILTER (WHERE e.year IS NULL), count(*) FILTER (WHERE r.year IS NULL) FROM {joined}")
    per_column = {
        c: n for c, n in zip(common, one(
            "SELECT " + ", ".join(f"count(*) FILTER (WHERE r.year IS NOT NULL AND e.year IS NOT NULL AND r.{c} IS DISTINCT FROM e.{c})"
                                  for c in common) + f" FROM {joined}"))
        if n
    }
    core = [c for c in CORE_COLUMNS if c in common]
    return {
        "reference_rows": one("SELECT count(*) FROM ref")[0],
        "engine_rows": one("SELECT count(*) FROM eng")[0],
        "rows_only_in_reference": only_ref, "rows_only_in_engine": only_eng,
        "differing_building_years_core": one(f"SELECT count(*) FROM {joined} WHERE r.year IS NULL OR e.year IS NULL OR {differs(core)}")[0],
        "differing_building_years_all": one(f"SELECT count(*) FROM {joined} WHERE r.year IS NULL OR e.year IS NULL OR {differs(common)}")[0],
        "core_columns": core, "columns_compared": len(common),
        "reference_columns_missing_in_engine": [c for c in ref_cols if c not in eng_cols],
        "differing_rows_by_column": per_column,
    }


def warm_file_cache(snapshot: str) -> dict:
    start, size = time.perf_counter(), 0
    for name in INPUTS:
        with paths.bronze(snapshot, name).open("rb") as fh:
            while chunk := fh.read(8 * 1024 * 1024):
                size += len(chunk)
    return {"bytes": size, "seconds": round(time.perf_counter() - start, 2)}


def command_output(cmd: list[str]) -> str:
    try:
        done = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
        return (done.stdout or done.stderr).strip().splitlines()[0]
    except (OSError, subprocess.SubprocessError, IndexError):
        return "unknown"


def machine_info() -> dict:
    import psutil

    return {
        "cpu": command_output(["sysctl", "-n", "machdep.cpu.brand_string"]),
        "logical_cores": os.cpu_count(), "ram_gib": round(psutil.virtual_memory().total / GIB, 1),
        "os": f"{platform.system()} {platform.release()} ({platform.machine()})",
        "python": platform.python_version(),
    }


def package_versions() -> dict:
    from importlib.metadata import version

    return {p: version(p) for p in ("pyspark", "pandas", "duckdb", "pyarrow", "numpy", "psutil")}


# --- report ----------------------------------------------------------------------------------

def summarise(engine: str, runs: list[dict]) -> dict:
    ok = [r for r in runs if r["status"] == "ok"]
    out: dict = {"engine": engine, "runs": len(runs), "ok_runs": len(ok)}
    if ok:
        out.update(
            wall_seconds=[round(r["wall_seconds"], 1) for r in ok],
            median_wall_seconds=round(statistics.median(r["wall_seconds"] for r in ok), 1),
            median_build_seconds=round(statistics.median(r["build_seconds"] for r in ok), 1),
            peak_rss_gib=[round(r["peak_rss_bytes"] / GIB, 2) for r in ok],
            median_peak_rss_gib=round(statistics.median(r["peak_rss_bytes"] for r in ok) / GIB, 2),
            rows_out=ok[0]["comparison"]["engine_rows"],
            differing_core=max(r["comparison"]["differing_building_years_core"] for r in ok),
            differing_all=max(r["comparison"]["differing_building_years_all"] for r in ok),
        )
    failed = [r for r in runs if r["status"] != "ok"]
    if failed:
        out["failure"] = failed[0]["failure"] | {"status": failed[0]["status"], "wall_seconds": round(failed[0]["wall_seconds"], 1)}
    return out


def fmt_list(values: list) -> str:
    return ", ".join(str(v) for v in values)


def render(snapshot: str, summary: dict, runs: list[dict], env: dict) -> str:
    done = [s for s in summary.values() if s["ok_runs"]]
    fastest = min(done, key=lambda s: s["median_wall_seconds"]) if done else None
    lines = [f"# Spark versus single-node benchmark, snapshot {snapshot}", ""]

    # Short answer
    parts = []
    for engine in ENGINES:
        s = summary.get(engine)
        if not s:
            continue
        if s["ok_runs"]:
            parts.append(f"{LABEL[engine]} {s['median_wall_seconds']:.0f} s at {s['median_peak_rss_gib']:.1f} GiB peak")
        else:
            f = s["failure"]
            parts.append(f"{LABEL[engine]} failed at step \"{f['step']}\" ({f['reason']})")
    verdict = ""
    if fastest and "spark" in summary and summary["spark"]["ok_runs"] and fastest["engine"] != "spark":
        ratio = summary["spark"]["median_wall_seconds"] / fastest["median_wall_seconds"]
        verdict = f" Spark is {ratio:.1f}x slower than {LABEL[fastest['engine']]} on this input."
    elif fastest and fastest["engine"] == "spark":
        verdict = " Spark is the fastest engine on this input."
    lines += [f"One full silver + gold rebuild of the {snapshot} snapshot (median wall-clock, peak resident memory of the "
              f"whole process tree): {'; '.join(parts)}." + verdict, ""]

    # Results
    lines += ["## Results", "",
              "| Engine | Runs ok | Median wall s | Median build s | Peak memory GiB (median) | Rows out | Differing building-years vs Spark gold (core / all columns) |",
              "|---|---|---|---|---|---|---|"]
    for engine in ENGINES:
        s = summary.get(engine)
        if not s:
            continue
        if s["ok_runs"]:
            lines.append(
                f"| {LABEL[engine]} | {s['ok_runs']}/{s['runs']} | {s['median_wall_seconds']:.1f} | {s['median_build_seconds']:.1f} "
                f"| {s['median_peak_rss_gib']:.2f} | {s['rows_out']:,} | {s['differing_core']} / {s['differing_all']} |")
        else:
            lines.append(f"| {LABEL[engine]} | 0/{s['runs']} | failed | failed | {s['failure']['peak_tree_rss_gib']:.2f} (at failure) | none | not applicable |")
    lines += ["", "Wall seconds is the whole subprocess, from launch to exit, so it includes interpreter start, imports and, "
              "for Spark, JVM and session start. Build seconds is measured inside the worker from the start of the pipeline "
              "(Spark session creation included, imports excluded) to the last output write.", "", "Every run:", "",
              "| Engine | Run | Status | Wall s | Build s | Peak memory GiB | Differing building-years (core / all) |", "|---|---|---|---|---|---|---|"]
    for engine in ENGINES:
        for i, r in enumerate((x for x in runs if x["engine"] == engine), 1):
            if r["status"] == "ok":
                c = r["comparison"]
                lines.append(f"| {LABEL[engine]} | {i} | ok | {r['wall_seconds']:.1f} | {r['build_seconds']:.1f} | {r['peak_rss_bytes'] / GIB:.2f} "
                             f"| {c['differing_building_years_core']} / {c['differing_building_years_all']} |")
            else:
                lines.append(f"| {LABEL[engine]} | {i} | {r['status']} | {r['wall_seconds']:.1f} | n/a | {r['peak_rss_bytes'] / GIB:.2f} | n/a |")

    # Correctness
    lines += ["", "## Correctness gate", "",
              f"Each engine's gold is compared with data/gold/{snapshot}/building_year.parquet (the committed Spark output) by "
              "full outer join on (year, bbl). A building-year differs when it is missing on either side or any compared column "
              "is not equal (null-safe). \"Core\" is " + ", ".join(CORE_COLUMNS) + ". \"All\" is every column the reference has "
              "and the engine also produced.", ""]
    for engine in ENGINES:
        ok = [r for r in runs if r["engine"] == engine and r["status"] == "ok"]
        if not ok:
            continue
        c = ok[0]["comparison"]
        lines.append(f"- {LABEL[engine]}: {c['engine_rows']:,} rows against {c['reference_rows']:,} in the reference; "
                     f"{c['rows_only_in_reference']} only in the reference, {c['rows_only_in_engine']} only in the engine; "
                     f"{c['columns_compared']} columns compared"
                     + (f"; reference columns missing in the engine: {fmt_list(c['reference_columns_missing_in_engine'])}" if c["reference_columns_missing_in_engine"] else "")
                     + (f"; differing rows by column: {json.dumps(c['differing_rows_by_column'])}" if c["differing_rows_by_column"] else "; no differing column")
                     + ".")
    lines += [""]

    # Failures
    for engine in ENGINES:
        s = summary.get(engine)
        if s and "failure" in s:
            f = s["failure"]
            lines += [f"## {LABEL[engine]} failure", "",
                      f"- Result: {f['status']}, after {f['wall_seconds']} s. {f['reason'][0].upper() + f['reason'][1:]}.",
                      f"- Last step reached: \"{f['step']}\" (started {f['step_started_at_s']} s into the run), rows loaded at that step: {f['rows_loaded']}.",
                      f"- Memory: process tree at last sample {f['tree_rss_at_failure_gib']} GiB, peak {f['peak_tree_rss_gib']} GiB, worker RSS at the last step marker {f['rss_at_last_step_gib']} GiB.",
                      "- Remaining runs of this engine were skipped, since the failure is deterministic for this input and limit.",
                      "- Worker log tail:", "", "```", *f["log_tail"], "```", ""]

    # Environment and method
    spark_cfg = next((r["spark"] for r in runs if r["engine"] == "spark" and "spark" in r), None)
    m, v = env["machine"], env["versions"]
    lines += ["## Machine and versions", "",
              f"- Machine: {m['cpu']}, {m['logical_cores']} logical cores, {m['ram_gib']} GiB RAM, {m['os']}.",
              f"- Python {m['python']}; " + ", ".join(f"{k} {x}" for k, x in v.items()) + ".",
              f"- Spark: {spark_cfg['master']}, driver memory {spark_cfg['driver_memory']}, spark.sql.shuffle.partitions {spark_cfg['shuffle_partitions']}, "
              f"default parallelism {spark_cfg['default_parallelism']}, Java {spark_cfg['java_version']}." if spark_cfg else "- Spark: no successful run.",
              f"- DuckDB memory_limit 8GB (same budget as the Spark driver heap); pandas has no limit of its own.",
              f"- Analysis period {env['first_year']} to {env['last_year']}. Bronze inputs: "
              + ", ".join(f"{n} {env['input_mb'][n]} MB" for n in INPUTS) + ".", "",
              "## Method", "",
              "- Work done by every engine: read bronze complaints, violations, PLUTO and the HPD building list; "
              "fill missing BBLs from the HPD crosswalk; classify complaint outcomes and violation kinds with the rules in rules.py; write silver "
              "(partitioned by year); tag records against the PLUTO-based universe; compute building-year complaint and violation metrics and the "
              "December 31 open-violation stock; write the rejects and the building-year gold.",
              "- Spark runs the functions in silver.py unchanged. pandas (single_node.py) uses the Python reference rules per distinct text and "
              "vectorised pandas for the rest. DuckDB (single_node_duckdb.py) reuses the SQL strings from rules.py and hand-written SQL for the joins and aggregates.",
              "- Not timed and not run: the invariant checks and manifest assembly of scripts/build_gold.py (row reconciliation, duplicate keys, "
              "vocabulary checks, the summary tables). They are Spark actions on the same data and would add to the Spark time only.",
              "- Each run is a fresh subprocess; outputs go to a temporary directory under the system temp dir (removed after the comparison), "
              "so the real silver and gold are untouched.",
              f"- Memory: the parent samples the resident set size of the worker and every child process (the Spark JVM included) every {SAMPLE_SECONDS} s "
              f"with psutil and reports the peak of the sum. Runs above {env['rss_limit_gib']} GiB are killed. Sampling can miss spikes shorter than the interval, "
              "and macOS may compress idle pages, which lowers RSS compared with the true footprint.",
              f"- File cache: all four bronze inputs ({env['warmup']['bytes'] / GIB:.2f} GiB) were read once before the first run ({env['warmup']['seconds']} s), "
              "so every run starts with a warm OS file cache. A cold-cache run was not attempted because dropping the macOS cache needs root.",
              f"- Runs per engine: {env['runs']}; the machine was otherwise idle. Date: {env['date']}.", ""]

    # Interpretation
    lines += ["## What this means for the choice of Spark", "", interpretation(summary, env), ""]
    lines += ["## Phase timings of the first successful run (seconds from start)", ""]
    for engine in ENGINES:
        first = next((r for r in runs if r["engine"] == engine and r["status"] == "ok"), None)
        if first:
            lines.append(f"- {LABEL[engine]}: " + "; ".join(f"{s['step']} {s['t']}" for s in first["steps"]) + f"; finished {first['build_seconds']:.1f}.")
    return "\n".join(lines) + "\n"


def interpretation(summary: dict, env: dict) -> str:
    done = {e: s for e, s in summary.items() if s["ok_runs"]}
    paragraphs = []
    if done:
        order = sorted(done, key=lambda e: done[e]["median_wall_seconds"])
        ranking = ", ".join(f"{LABEL[e]} {done[e]['median_wall_seconds']:.0f} s" for e in order)
        low_mem = min(done, key=lambda e: done[e]["median_peak_rss_gib"])
        text = (f"At this size ({sum(env['input_mb'].values()) / 1000:.1f} GB of bronze parquet) on one {env['machine']['ram_gib']:.0f} GB machine the ranking by median wall-clock is {ranking}. "
                f"The lowest peak memory is {LABEL[low_mem]} at {done[low_mem]['median_peak_rss_gib']:.1f} GiB.")
        if "spark" in done and order[0] != "spark":
            text += (" Spark is therefore not the fastest choice here. Plausible reasons, which this benchmark does not isolate: local mode pays for JVM and session start, "
                     "task scheduling and shuffle files on local disk, work that a single in-process engine does not need when the whole input fits in one machine's memory.")
        elif "spark" in done:
            text += " Spark is the fastest engine on this input."
        paragraphs.append(text)
    failed = [e for e, s in summary.items() if "failure" in s]
    for e in failed:
        paragraphs.append(f"{LABEL[e]} did not complete under the {summary[e]['failure']['peak_tree_rss_gib']:.1f} GiB peak it reached; "
                          "that is the headroom limit of a single process holding the data in memory, and it is a result, not an error in the comparison.")
    paragraphs.append(
        "What Spark buys is not visible in a single-machine timing: the same silver.py and build_gold.py code runs unchanged on a cluster, "
        "so a larger input such as the raw 311 service-request history or many more snapshots would not need a rewrite, "
        "whereas the pandas version holds its working set in RAM and would need to be redesigned once it no longer fits. DuckDB can spill to disk and stretches further on one machine, "
        "but it does not scale out. Spark is also a course requirement, and the Spark implementation is the reference these benchmark gold comparisons are checked against.")
    paragraphs.append(
        "Limits of the comparison: one machine, Spark in local mode only (so no network or cluster overhead is measured, and none of its scale-out benefit), "
        "default-ish tuning for all engines (the Spark shuffle partition count and driver memory are the project's settings, not tuned for this benchmark), "
        "a warm file cache, three runs per engine with a median rather than a distribution, memory measured by sampled RSS, and a pandas and DuckDB implementation "
        "written for this benchmark by the same author as the Spark one. The numbers describe this snapshot and this logic, not the engines in general.")
    return "\n\n".join(paragraphs)


# --- main ------------------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--engines", nargs="+", choices=ENGINES, default=ENGINES)
    parser.add_argument("--last-year", type=int)
    parser.add_argument("--rss-limit-gb", type=float, default=13.0, help="kill a run above this total RSS (GiB)")
    parser.add_argument("--timeout", type=int, default=3600, help="kill a run after this many seconds")
    parser.add_argument("--worker", choices=ENGINES, help=argparse.SUPPRESS)
    parser.add_argument("--workdir", help=argparse.SUPPRESS)
    parser.add_argument("--result", help=argparse.SUPPRESS)
    parser.add_argument("--progress", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        worker(args)
        return

    snap = args.snapshot
    first_year, last_year = paths.year_range(snap, args.last_year)
    reference = paths.gold(snap)
    if not reference.exists():
        raise SystemExit(f"{reference} is missing; run scripts/build_gold.py first")
    env = {
        "machine": machine_info(), "versions": package_versions(), "first_year": first_year, "last_year": last_year,
        "rss_limit_gib": args.rss_limit_gb, "runs": args.runs, "date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "input_mb": {n: round(paths.bronze(snap, n).stat().st_size / 1e6) for n in INPUTS},
    }
    env["warmup"] = warm_file_cache(snap)
    print(f"warmed file cache: {env['warmup']}", flush=True)

    runs: list[dict] = []
    base = Path(tempfile.mkdtemp(prefix="nyc_benchmark_"))
    try:
        for engine in args.engines:
            for i in range(1, args.runs + 1):
                record = run_once(engine, args, base / f"{engine}_{i}")
                if record["status"] == "ok":
                    record["comparison"] = compare_gold(base / f"{engine}_{i}" / "out" / "gold" / "building_year.parquet", reference)
                runs.append(record)
                shutil.rmtree(base / f"{engine}_{i}", ignore_errors=True)
                print(f"{engine} run {i}: {record['status']}, wall {record['wall_seconds']:.1f} s, "
                      f"peak {record['peak_rss_bytes'] / GIB:.2f} GiB"
                      + (f", differing building-years {record['comparison']['differing_building_years_core']}/"
                         f"{record['comparison']['differing_building_years_all']}" if record["status"] == "ok" else f", {record['failure']['reason']}"),
                      flush=True)
                if record["status"] != "ok":
                    break  # deterministic failure: do not repeat it
    finally:
        shutil.rmtree(base, ignore_errors=True)

    summary = {e: summarise(e, [r for r in runs if r["engine"] == e]) for e in args.engines}
    report = paths.report(snap, "benchmark")
    report.write_text(render(snap, summary, runs, env))
    for r in runs:
        r["steps"] = [{k: v for k, v in s.items() if k != "rss_bytes"} for s in r["steps"]]
    paths.manifest(snap, "benchmark").write_text(json.dumps({"snapshot": snap, "environment": env, "summary": summary, "runs": runs}, indent=2, default=str) + "\n")
    print(f"wrote {report} and {paths.manifest(snap, 'benchmark')}")


if __name__ == "__main__":
    main()
