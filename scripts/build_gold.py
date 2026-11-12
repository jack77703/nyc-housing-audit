"""Build silver and gold layers with Spark, and check that no record is silently dropped.

Usage:
    uv run python scripts/build_gold.py --snapshot 2026-11-09 [--last-year 2025]
Outputs (all snapshot-scoped):
    data/silver/<snapshot>/{complaints,violations}.parquet          all years, partitioned by year
    data/silver/<snapshot>/rejects/{complaints,violations}.parquet  period records kept out of gold
    data/gold/<snapshot>/building_year.parquet                      BBL x year, residential lots
    manifests/<snapshot>.gold.json                                  reconciliation and invariants

The build exits non-zero when an invariant fails or when new vocabulary appears: an
UNCLASSIFIED complaint outcome in the analysis period, a violation class outside A, B, C, I,
or more class I fallback records in the period than rules.CLASS_I_FALLBACK_TOLERANCE.
"""

from __future__ import annotations

import argparse
import json
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from nyc_housing_audit import paths, rules
from nyc_housing_audit import silver as S

TOP_TEXTS = 20


def by_year(df: DataFrame, *aggs) -> dict:
    """{year: {alias: value}} for the given aggregates, ordered by year."""
    return {r["year"]: {k: v for k, v in r.asDict().items() if k != "year"}
            for r in df.groupBy("year").agg(*aggs).orderBy("year").collect()}


def top_texts(df: DataFrame, col: str) -> list[dict]:
    rows = df.groupBy(F.substring(col, 1, 160).alias("text")).count().orderBy(F.desc("count")).limit(TOP_TEXTS)
    return [{"text": r["text"], "count": r["count"]} for r in rows.collect()]


def n(cond) -> F.Column:
    return F.sum(F.when(cond, 1).otherwise(0))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--last-year", type=int, help="last analysis year (default: last complete year)")
    args = parser.parse_args()
    snap = args.snapshot
    first_year, last_year = paths.year_range(snap, args.last_year)

    start = time.time()
    spark = S.spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    in_period = F.col("year").between(first_year, last_year)
    read = lambda name: spark.read.parquet(str(paths.bronze(snap, name)))  # noqa: E731
    errors: list[str] = []

    pluto, hpd = read("pluto"), read("hpd_buildings")
    pluto_years = {r[0] for r in pluto.select("analysis_year").distinct().collect()}
    missing_years = sorted(set(range(first_year, last_year + 1)) - pluto_years)
    if missing_years:
        raise SystemExit(f"bronze PLUTO has no release for analysis years {missing_years}")

    # Silver --------------------------------------------------------------------------------
    crosswalk = S.building_crosswalk(hpd)  # raises if buildingid is not unique
    bronze_rows = {"complaints": read("complaints").count(), "violations": read("violations").count()}
    S.complaints_silver(read("complaints"), crosswalk, snap).write.mode("overwrite").partitionBy("year").parquet(
        str(paths.silver(snap, "complaints")))
    S.violations_silver(read("violations"), crosswalk, snap).write.mode("overwrite").partitionBy("year").parquet(
        str(paths.silver(snap, "violations")))
    cs = spark.read.parquet(str(paths.silver(snap, "complaints")))
    vs = spark.read.parquet(str(paths.silver(snap, "violations")))
    for name, df in (("complaints", cs), ("violations", vs)):
        rows = df.count()
        if rows != bronze_rows[name]:
            errors.append(f"{name}: silver rows {rows} != bronze rows {bronze_rows[name]} (crosswalk join)")

    # Gold ----------------------------------------------------------------------------------
    univ = S.universe(pluto, hpd, first_year, last_year).cache()
    ct = S.tag_universe(cs, univ, first_year, last_year).cache()
    vt = S.tag_universe(vs, univ, first_year, last_year).cache()
    stock = S.tag(S.open_at_year_end(vs, first_year, last_year), univ).cache()
    gold = S.building_year(
        univ, S.complaint_metrics(ct), S.violation_metrics(vt), S.open_dec31_metrics(stock)
    )
    gold.write.mode("overwrite").parquet(str(paths.gold(snap)))
    gold = spark.read.parquet(str(paths.gold(snap)))

    S.rejects(ct).write.mode("overwrite").parquet(str(paths.rejects(snap, "complaints")))
    S.rejects(vt).write.mode("overwrite").parquet(str(paths.rejects(snap, "violations")))

    # Invariants ----------------------------------------------------------------------------
    recon = {}
    for name, silver, tagged, gold_col in (
        ("complaints", cs, ct, "problems"),
        ("violations", vs, vt, "viol_condition + viol_admin + viol_orders"),
    ):
        period_total = silver.where(in_period).count()
        rows = {r["year"]: {s: r[s] for s in S.STATUSES} for r in S.reconciliation(tagged, name).collect()}
        recon[name] = dict(sorted(rows.items()))
        tagged_total = sum(sum(v.values()) for v in rows.values())
        gold_total = gold.selectExpr(f"sum({gold_col})").first()[0]
        in_universe = sum(v["IN_UNIVERSE"] for v in rows.values())
        reject_rows = spark.read.parquet(str(paths.rejects(snap, name))).count()
        if tagged_total != period_total:
            errors.append(f"{name}: tagged {tagged_total} != silver period rows {period_total}")
        if gold_total != in_universe:
            errors.append(f"{name}: gold sum {gold_total} != in-universe records {in_universe}")
        if in_universe + reject_rows != period_total:
            errors.append(f"{name}: in-universe {in_universe} + rejects {reject_rows} != period rows {period_total}")
        recon[name + "_rejects"] = reject_rows
    dupes = gold.groupBy("year", "bbl").count().where("count > 1").count()
    if dupes:
        errors.append(f"gold has {dupes} duplicate (year, bbl) keys")

    outcome_sum = " + ".join(f"problems_{o.lower()}" for o in S.OUTCOME_COLUMNS)
    heat_sum = " + ".join(f"heat_{o.lower()}" for o in S.OUTCOME_COLUMNS)
    for label, expr in (
        ("outcome columns != problems", f"{outcome_sum} != problems"),
        ("heat outcome columns != problems_heat", f"{heat_sum} != problems_heat"),
        ("problems_duplicate_flag + problems_excl_duplicate != problems",
         "problems_duplicate_flag + problems_excl_duplicate != problems"),
        ("complaints_excl_building_wide > complaints", "complaints_excl_building_wide > complaints"),
    ):
        bad = gold.where(expr).count()
        if bad:
            errors.append(f"{bad} gold rows where {label}")

    stock_in_universe = stock.where("universe_status = 'IN_UNIVERSE'").count()
    gold_stock = gold.selectExpr("sum(viol_bc_open_dec31)").first()[0]
    if gold_stock != stock_in_universe:
        errors.append(f"open at Dec 31: gold sum {gold_stock} != in-universe stock rows {stock_in_universe}")

    # New vocabulary: fail loudly ---------------------------------------------------------------
    unclassified = cs.where(in_period & (F.col("outcome") == "UNCLASSIFIED"))
    n_unclassified = unclassified.count()
    unclassified_texts = top_texts(unclassified, "status_description") if n_unclassified else []
    if n_unclassified:
        errors.append(f"{n_unclassified} UNCLASSIFIED complaint outcomes in {first_year}-{last_year}: "
                      + json.dumps(unclassified_texts))

    class_counts = {r["class"]: r["count"] for r in vs.groupBy("class").count().collect()}
    unknown_classes = {str(k): v for k, v in class_counts.items() if k not in rules.VIOLATION_CLASSES}
    if unknown_classes:
        errors.append(f"violation classes outside {rules.VIOLATION_CLASSES}: {json.dumps(unknown_classes)}")

    fallback = vs.where(F.col("class_i_fallback"))
    n_fallback_all = fallback.count()
    n_fallback_period = fallback.where(in_period).count()
    fallback_texts = top_texts(fallback, "novdescription") if n_fallback_all else []
    if n_fallback_period > rules.CLASS_I_FALLBACK_TOLERANCE:
        errors.append(
            f"{n_fallback_period} class I records in {first_year}-{last_year} match no known pattern "
            f"(tolerance {rules.CLASS_I_FALLBACK_TOLERANCE}): "
            + json.dumps(top_texts(fallback.where(in_period), "novdescription"))
        )

    # Manifest ------------------------------------------------------------------------------
    def class_i(df: DataFrame) -> dict:
        r = df.where("class = 'I'").agg(
            n(F.col("violation_kind") == "ADMIN_FILING").alias("ADMIN_FILING"),
            n((F.col("violation_kind") == "ORDER") & ~F.col("class_i_fallback")).alias("ORDER"),
            n(F.col("class_i_fallback")).alias("ORDER_FALLBACK"),
            n(F.col("violation_kind") == "CONDITION").alias("CONDITION"),
        ).first()
        return {k: v or 0 for k, v in r.asDict().items()}

    def bbl_fill(df: DataFrame) -> dict:
        return by_year(
            df.where(in_period),
            n(F.col("bbl_source") != "RECORD").alias("null_bbl_in_record"),
            n(F.col("bbl_source") == "CROSSWALK").alias("filled_from_crosswalk"),
            n(F.col("bbl_source") == "NO_BBL").alias("still_no_bbl"),
        )

    stock_all = S.open_at_year_end(vs, first_year, last_year)
    stock_by_year = by_year(
        stock,
        F.count("*").alias("citywide_before_universe"),
        n(F.col("pre_period")).alias("citywide_pre_period_inspections"),
        n(F.col("universe_status") == "IN_UNIVERSE").alias("in_universe"),
        n((F.col("universe_status") == "IN_UNIVERSE") & F.col("pre_period")).alias("in_universe_pre_period"),
        *[n(F.col("universe_status") == s).alias(s.lower()) for s in S.STATUSES if s != "IN_UNIVERSE"],
    )
    for v in stock_by_year.values():
        v["in_universe_pre_period_share"] = round(v["in_universe_pre_period"] / max(v["in_universe"], 1), 4)
        v["citywide_pre_period_share"] = round(
            v["citywide_pre_period_inspections"] / max(v["citywide_before_universe"], 1), 4)
    if stock_all.count() != stock.count():
        errors.append("open at Dec 31: tagging changed the stock row count")
    bc_condition = (F.col("violation_kind") == "CONDITION") & F.col("class").isin("B", "C")

    tenure = {}
    for r in gold.where("units_pluto >= 6").groupBy("year", "tenure_group").agg(
        F.count("*").alias("lots"), F.sum("units_pluto").alias("units"), F.sum("complaints").alias("complaints")
    ).orderBy("year", "tenure_group").collect():
        tenure.setdefault(r["year"], {})[r["tenure_group"]] = {
            "lots": r["lots"], "units": r["units"], "complaints": r["complaints"],
            "complaints_per_100_units": round(100 * r["complaints"] / r["units"], 2),
        }

    lots = by_year(
        gold, F.count("*").alias("lots"), n(F.col("nta2020").isNull()).alias("no_nta"),
        n(F.col("multi_building")).alias("multi_building"),
        *[n(F.col("units_flag") == f).alias(f"units_{f.lower()}") for f in rules.UNITS_FLAGS],
    )
    for v in lots.values():
        v["no_nta_share"] = round(v["no_nta"] / v["lots"], 6)

    summary = {
        "snapshot": snap,
        "first_year": first_year,
        "last_year": last_year,
        "gold_rows": gold.count(),
        "gold_columns": gold.columns,
        "gold_rows_by_year": {y: v["lots"] for y, v in lots.items()},
        "gold_lots_by_year": lots,
        "tenure_6plus_units": tenure,
        "bbl_crosswalk": {"complaints": bbl_fill(cs), "violations": bbl_fill(vs)},
        "complaint_outcomes_unclassified_in_period": n_unclassified,
        "complaint_outcomes_unclassified_texts": unclassified_texts,
        "complaint_outcomes_all_years": dict(sorted(
            (r["outcome"], r["count"]) for r in cs.groupBy("outcome").count().collect())),
        "violation_classes_all_years": {str(k): v for k, v in sorted(class_counts.items(), key=lambda kv: str(kv[0]))},
        "class_i": {
            "period": class_i(vs.where(in_period)),
            "all_years": class_i(vs),
            "fallback_tolerance_period": rules.CLASS_I_FALLBACK_TOLERANCE,
            "fallback_texts_all_years": fallback_texts,
        },
        "violation_kinds_in_universe": by_year(
            gold, *[F.sum(c).alias(c) for c in ("viol_condition", "viol_admin", "viol_orders")]),
        "open_dec31": {
            "note": "Class B/C CONDITION violations open on Dec 31, approximated from the current-status "
                    "snapshot. pre_period = inspected before the first analysis year.",
            "excluded_bad_date": vs.where(bc_condition & (F.col("record_status") == "BAD_DATE")).count(),
            "by_year": stock_by_year,
        },
        "reconciliation": recon,
        "errors": errors,
        "seconds": round(time.time() - start, 1),
    }
    paths.manifest(snap, "gold").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps({k: summary[k] for k in ("gold_rows", "gold_rows_by_year",
                                              "complaint_outcomes_unclassified_in_period", "errors", "seconds")},
                     indent=2))
    if errors:
        raise SystemExit("build failed:\n- " + "\n- ".join(errors))


if __name__ == "__main__":
    main()
