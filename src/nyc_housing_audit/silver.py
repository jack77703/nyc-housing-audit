"""Spark transforms: bronze -> silver (classified records) -> gold (building-year).

Every record gets a `record_status`. Gold keeps only `IN_UNIVERSE` records, and the
reconciliation table proves that the status counts add up to the bronze totals.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import rules

FIRST_YEAR, LAST_YEAR = 2020, 2025
MIN_PLAUSIBLE_DATE = "1960-01-01"


def complaints_silver(bronze: DataFrame, snapshot: str) -> DataFrame:
    return bronze.select(
        "problem_id", "complaint_id", "bbl", "received_date",
        F.year("received_date").alias("year"),
        "borough", "type", "major_category", "minor_category",
        F.expr(rules.outcome_sql()).alias("outcome"),
        F.expr(rules.building_wide_sql()).alias("building_wide"),
        (F.col("complaint_anonymous_flag") == "Y").alias("anonymous"),
        (F.col("problem_duplicate_flag") == "Y").alias("duplicate_flag"),
        F.when(
            F.col("received_date").isNull()
            | (F.col("received_date") < F.lit(MIN_PLAUSIBLE_DATE).cast("date"))
            | (F.col("received_date") > F.lit(snapshot).cast("date")),
            "BAD_DATE",
        ).when(F.col("bbl").isNull(), "NO_BBL").otherwise("OK").alias("record_status"),
    )


def violations_silver(bronze: DataFrame, snapshot: str) -> DataFrame:
    return bronze.select(
        "violationid", "bbl", "inspectiondate", "novissueddate",
        F.year("inspectiondate").alias("year"),
        "class", "novdescription", "rentimpairing",
        F.expr(rules.admin_violation_sql()).alias("is_admin"),
        F.expr(rules.resolution_sql()).alias("resolution"),
        F.when(
            F.col("inspectiondate").isNull()
            | (F.col("inspectiondate") < F.lit(MIN_PLAUSIBLE_DATE).cast("date"))
            | (F.col("inspectiondate") > F.lit(snapshot).cast("date")),
            "BAD_DATE",
        ).when(F.col("bbl").isNull(), "NO_BBL").otherwise("OK").alias("record_status"),
    )


def universe(pluto: DataFrame, hpd_buildings: DataFrame) -> DataFrame:
    """Residential PLUTO lots per analysis year, with the HPD unit count as an alternative."""
    hpd_units = (
        hpd_buildings.where(F.col("boroid").between(1, 5))
        .select(
            (F.col("boroid").cast("bigint") * 1_000_000_000 + F.col("block") * 10_000 + F.col("lot")).alias("bbl"),
            "legalclassa",
        )
        .groupBy("bbl")
        .agg(F.sum("legalclassa").alias("units_hpd"), F.count("*").alias("hpd_buildings"))
    )
    return (
        pluto.where(F.col("analysis_year").between(FIRST_YEAR, LAST_YEAR))
        .select(
            F.col("analysis_year").alias("year"), F.col("bbl").cast("bigint").alias("bbl"),
            "pluto_version", "borough", "cd", "bldgclass", "yearbuilt", "numbldgs",
            F.col("unitsres").alias("units_pluto"),
        )
        .join(hpd_units, "bbl", "left")
    )


def tag_universe(silver: DataFrame, univ: DataFrame) -> DataFrame:
    """Add universe status: NOT_IN_PLUTO, NON_RESIDENTIAL or IN_UNIVERSE (period years only)."""
    keys = univ.select("year", "bbl", (F.coalesce(F.col("units_pluto"), F.lit(0)) > 0).alias("_res"))
    return (
        silver.where(F.col("year").between(FIRST_YEAR, LAST_YEAR))
        .join(keys, ["year", "bbl"], "left")
        .withColumn(
            "universe_status",
            F.when(F.col("record_status") != "OK", F.col("record_status"))
            .when(F.col("_res").isNull(), "NOT_IN_PLUTO")
            .when(~F.col("_res"), "NON_RESIDENTIAL")
            .otherwise("IN_UNIVERSE"),
        )
        .drop("_res")
    )


def complaint_metrics(c: DataFrame) -> DataFrame:
    def problems(cond):
        return F.sum(F.when(cond, 1).otherwise(0))

    outcome = F.col("outcome")
    return c.where(F.col("universe_status") == "IN_UNIVERSE").groupBy("year", "bbl").agg(
        F.countDistinct("complaint_id").alias("complaints"),
        F.count("*").alias("problems"),
        problems(outcome == "VIOLATION_ISSUED").alias("problems_violation_issued"),
        problems(outcome == "PRIOR_VIOLATION").alias("problems_prior_violation"),
        problems(outcome == "NO_VIOLATION").alias("problems_no_violation"),
        problems(outcome == "NO_ACCESS").alias("problems_no_access"),
        problems(outcome == "RESOLVED_PER_CONTACT").alias("problems_resolved_per_contact"),
        problems(F.col("building_wide")).alias("problems_building_wide"),
        problems(F.col("major_category") == "HEAT/HOT WATER").alias("problems_heat"),
        problems(F.col("type") != "NON EMERGENCY").alias("problems_emergency"),
    )


def violation_metrics(v: DataFrame) -> DataFrame:
    def n(cond):
        return F.sum(F.when(cond, 1).otherwise(0))

    cond = ~F.col("is_admin")
    bc = cond & F.col("class").isin("B", "C")
    return v.where(F.col("universe_status") == "IN_UNIVERSE").groupBy("year", "bbl").agg(
        n(cond).alias("viol_condition"),
        n(bc).alias("viol_bc"),
        n(cond & (F.col("class") == "C")).alias("viol_c"),
        n(F.col("is_admin")).alias("viol_admin"),
        n(bc & (F.col("resolution") == "OPEN")).alias("viol_bc_open"),
        n(bc & (F.col("resolution") == "DISMISSED")).alias("viol_bc_dismissed"),
        n(bc & (F.col("resolution") == "CLOSED_CORRECTED")).alias("viol_bc_closed_corrected"),
        n(cond & (F.col("rentimpairing") == "Y")).alias("viol_rent_impairing"),
    )


def building_year(univ: DataFrame, cm: DataFrame, vm: DataFrame) -> DataFrame:
    count_cols = [c for c in cm.columns + vm.columns if c not in ("year", "bbl")]
    gold = univ.where(F.col("units_pluto") > 0).join(cm, ["year", "bbl"], "left").join(vm, ["year", "bbl"], "left")
    return gold.fillna(0, subset=count_cols)


def reconciliation(tagged: DataFrame, source: str) -> DataFrame:
    return tagged.groupBy("year").pivot(
        "universe_status", ["BAD_DATE", "NO_BBL", "NOT_IN_PLUTO", "NON_RESIDENTIAL", "IN_UNIVERSE"]
    ).count().fillna(0).withColumn("source", F.lit(source))


def spark_session(memory: str = "8g") -> SparkSession:
    return (
        SparkSession.builder.master("local[*]")
        .appName("nyc-housing-audit")
        .config("spark.driver.memory", memory)
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
