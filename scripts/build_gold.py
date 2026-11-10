"""Build silver and gold layers with Spark, and check that no record is silently dropped.

Usage:
    uv run python scripts/build_gold.py --snapshot 2026-11-09
Outputs:
    data/silver/{complaints,violations}.parquet   (all years, partitioned by year)
    data/gold/building_year.parquet               (BBL x year, 2020-2025, residential lots)
    manifests/<snapshot>.gold.json                (reconciliation and invariant results)
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from pyspark.sql import functions as F

from nyc_housing_audit import silver as S

ROOT = Path(__file__).resolve().parents[1]
STATUSES = ["BAD_DATE", "NO_BBL", "NOT_IN_PLUTO", "NON_RESIDENTIAL", "IN_UNIVERSE"]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    args = parser.parse_args()

    start = time.time()
    spark = S.spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    bronze, silver_dir, gold_dir = (ROOT / "data" / d for d in ("bronze", "silver", "gold"))
    read = lambda name: spark.read.parquet(str(bronze / f"{name}.parquet"))  # noqa: E731

    cs = S.complaints_silver(read("complaints"), args.snapshot)
    vs = S.violations_silver(read("violations"), args.snapshot)
    cs.write.mode("overwrite").partitionBy("year").parquet(str(silver_dir / "complaints.parquet"))
    vs.write.mode("overwrite").partitionBy("year").parquet(str(silver_dir / "violations.parquet"))
    cs = spark.read.parquet(str(silver_dir / "complaints.parquet"))
    vs = spark.read.parquet(str(silver_dir / "violations.parquet"))

    univ = S.universe(read("pluto"), read("hpd_buildings")).cache()
    ct, vt = S.tag_universe(cs, univ).cache(), S.tag_universe(vs, univ).cache()
    gold = S.building_year(univ, S.complaint_metrics(ct), S.violation_metrics(vt))
    gold.write.mode("overwrite").parquet(str(gold_dir / "building_year.parquet"))
    gold = spark.read.parquet(str(gold_dir / "building_year.parquet"))

    # Invariants -----------------------------------------------------------------------------
    recon = {}
    errors = []
    for name, tagged, period_total, gold_col in (
        ("complaints", ct, cs.where(F.col("year").between(S.FIRST_YEAR, S.LAST_YEAR)).count(), "problems"),
        ("violations", vt, vs.where(F.col("year").between(S.FIRST_YEAR, S.LAST_YEAR)).count(),
         "viol_condition + viol_admin"),
    ):
        rows = {r["year"]: {s: r[s] for s in STATUSES} for r in S.reconciliation(tagged, name).collect()}
        recon[name] = dict(sorted(rows.items()))
        tagged_total = sum(sum(v.values()) for v in rows.values())
        gold_total = gold.selectExpr(f"sum({gold_col})").first()[0]
        in_universe = sum(v["IN_UNIVERSE"] for v in rows.values())
        if tagged_total != period_total:
            errors.append(f"{name}: tagged {tagged_total} != silver period rows {period_total}")
        if gold_total != in_universe:
            errors.append(f"{name}: gold sum {gold_total} != in-universe records {in_universe}")
    dupes = gold.groupBy("year", "bbl").count().where("count > 1").count()
    if dupes:
        errors.append(f"gold has {dupes} duplicate (year, bbl) keys")
    unclassified = cs.where("outcome = 'UNCLASSIFIED'").count()

    summary = {
        "snapshot": args.snapshot,
        "gold_rows": gold.count(),
        "gold_rows_by_year": {r["year"]: r["count"] for r in gold.groupBy("year").count().orderBy("year").collect()},
        "complaint_outcomes_unclassified": unclassified,
        "complaint_outcomes": {r["outcome"]: r["count"] for r in cs.groupBy("outcome").count().collect()},
        "reconciliation": recon,
        "errors": errors,
        "seconds": round(time.time() - start, 1),
    }
    (ROOT / "manifests" / f"{args.snapshot}.gold.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps({k: summary[k] for k in ("gold_rows", "gold_rows_by_year", "complaint_outcomes_unclassified",
                                              "errors", "seconds")}, indent=2))
    if errors:
        raise SystemExit("invariant failures: " + "; ".join(errors))


if __name__ == "__main__":
    main()
