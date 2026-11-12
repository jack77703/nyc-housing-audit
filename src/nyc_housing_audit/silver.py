"""Spark transforms: bronze -> silver (classified records) -> gold (building-year).

Every record gets a `record_status`. Gold keeps only `IN_UNIVERSE` records, and the
reconciliation table proves that the status counts add up to the bronze totals. The analysis
year range is always passed in as (first_year, last_year); see paths.year_range.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import rules

MIN_PLAUSIBLE_DATE = "1960-01-01"
STATUSES = ["BAD_DATE", "NO_BBL", "NOT_IN_PLUTO", "NON_RESIDENTIAL", "IN_UNIVERSE"]
# One gold column per complaint outcome. UNCLASSIFIED has no column: the gold build fails
# when it occurs in the analysis period, so the columns below sum to `problems`.
OUTCOME_COLUMNS = [o for o in rules.OUTCOMES if o != "UNCLASSIFIED"]
HEAT_CATEGORY = "HEAT/HOT WATER"


def hpd_bbl() -> F.Column:
    """BBL of an hpd_buildings row (valid for boroid 1 to 5)."""
    return F.col("boroid").cast("bigint") * 1_000_000_000 + F.col("block") * 10_000 + F.col("lot")


def building_crosswalk(hpd_buildings: DataFrame) -> DataFrame:
    """buildingid -> xw_bbl from HPD's building list, asserted unique per buildingid.

    Raises if a buildingid appears twice, so the crosswalk join can never multiply records.
    """
    xw = hpd_buildings.where(
        F.col("buildingid").isNotNull() & F.col("boroid").between(1, 5)
        & F.col("block").isNotNull() & F.col("lot").isNotNull()
    ).select("buildingid", hpd_bbl().alias("xw_bbl"))
    dupes = xw.groupBy("buildingid").count().where("count > 1").count()
    if dupes:
        raise ValueError(f"hpd_buildings has {dupes} buildingid values with more than one row")
    return xw


def fill_bbl(records: DataFrame, crosswalk: DataFrame, building_col: str) -> DataFrame:
    """Fill a null `bbl` from the crosswalk and add `bbl_source` (RECORD, CROSSWALK, NO_BBL)."""
    xw = F.broadcast(crosswalk.withColumnRenamed("buildingid", "_xw_id"))
    return (
        records.join(xw, records[building_col] == F.col("_xw_id"), "left")
        .withColumn(
            "bbl_source",
            F.when(F.col("bbl").isNotNull(), "RECORD")
            .when(F.col("xw_bbl").isNotNull(), "CROSSWALK")
            .otherwise("NO_BBL"),
        )
        .withColumn("bbl", F.coalesce("bbl", "xw_bbl"))
        .drop("_xw_id", "xw_bbl")
    )


def _record_status(date_col: str, snapshot: str) -> F.Column:
    d = F.col(date_col)
    bad = d.isNull() | (d < F.lit(MIN_PLAUSIBLE_DATE).cast("date")) | (d > F.lit(snapshot).cast("date"))
    return F.when(bad, "BAD_DATE").when(F.col("bbl").isNull(), "NO_BBL").otherwise("OK")


def complaints_silver(bronze: DataFrame, crosswalk: DataFrame, snapshot: str) -> DataFrame:
    return fill_bbl(bronze, crosswalk, "building_id").select(
        "problem_id", "complaint_id", "building_id", "bbl", "bbl_source", "received_date",
        F.year("received_date").alias("year"),
        "borough", "type", "major_category", "minor_category", "status_description",
        F.expr(rules.outcome_sql()).alias("outcome"),
        F.expr(rules.building_wide_sql()).alias("building_wide"),
        F.coalesce(F.col("complaint_anonymous_flag") == "Y", F.lit(False)).alias("anonymous"),
        F.coalesce(F.col("problem_duplicate_flag") == "Y", F.lit(False)).alias("duplicate_flag"),
        _record_status("received_date", snapshot).alias("record_status"),
    )


def violations_silver(bronze: DataFrame, crosswalk: DataFrame, snapshot: str) -> DataFrame:
    return fill_bbl(bronze, crosswalk, "buildingid").select(
        "violationid", "buildingid", "bbl", "bbl_source", "inspectiondate", "novissueddate",
        F.year("inspectiondate").alias("year"),
        "class", "novdescription", "rentimpairing", "violationstatus", "currentstatusdate",
        F.expr(rules.violation_kind_sql()).alias("violation_kind"),
        F.expr(rules.class_i_fallback_sql()).alias("class_i_fallback"),
        F.expr(rules.resolution_sql()).alias("resolution"),
        _record_status("inspectiondate", snapshot).alias("record_status"),
    )


def universe(pluto: DataFrame, hpd_buildings: DataFrame, first_year: int, last_year: int) -> DataFrame:
    """PLUTO lots per analysis year with tenure, NTA and the HPD unit count as an alternative.

    units_pluto (PLUTO unitsres) is the primary denominator. units_hpd sums legalclassa over
    HPD buildings on the lot with recordstatus = 'Active' and lifecycle = 'Building' only, and
    hpd_buildings counts those buildings. The HPD list is a current snapshot, so the same HPD
    figures are attached to every analysis year. multi_building is true when PLUTO numbldgs > 1
    or the lot has more than one active HPD building.
    """
    hpd_units = (
        hpd_buildings.where(
            F.col("boroid").between(1, 5) & (F.col("recordstatus") == "Active") & (F.col("lifecycle") == "Building")
        )
        .select(hpd_bbl().alias("bbl"), "legalclassa")
        .groupBy("bbl")
        .agg(F.sum("legalclassa").alias("units_hpd"), F.count("*").alias("hpd_buildings"))
    )
    return (
        pluto.where(F.col("analysis_year").between(first_year, last_year))
        .select(
            F.col("analysis_year").alias("year"), F.col("bbl").cast("bigint").alias("bbl"),
            "pluto_version", "borough", "cd", "nta2020", "ntaname", "bldgclass", "yearbuilt", "numbldgs",
            F.col("unitsres").alias("units_pluto"),
            F.expr(rules.tenure_group_sql()).alias("tenure_group"),
        )
        .join(hpd_units, "bbl", "left")
        .withColumn("hpd_buildings", F.coalesce("hpd_buildings", F.lit(0)))
        .withColumn("units_flag", F.expr(rules.units_flag_sql()))
        .withColumn(
            "multi_building", (F.coalesce("numbldgs", F.lit(0)) > 1) | (F.col("hpd_buildings") > 1)
        )
    )


def tag(records: DataFrame, univ: DataFrame) -> DataFrame:
    """Add universe_status (one of STATUSES) by joining records to the universe on (year, bbl)."""
    keys = univ.select("year", "bbl", (F.coalesce(F.col("units_pluto"), F.lit(0)) > 0).alias("_res"))
    return (
        records.join(keys, ["year", "bbl"], "left")
        .withColumn(
            "universe_status",
            F.when(F.col("record_status") != "OK", F.col("record_status"))
            .when(F.col("_res").isNull(), "NOT_IN_PLUTO")
            .when(~F.col("_res"), "NON_RESIDENTIAL")
            .otherwise("IN_UNIVERSE"),
        )
        .drop("_res")
    )


def tag_universe(silver: DataFrame, univ: DataFrame, first_year: int, last_year: int) -> DataFrame:
    """Records of the analysis period (by record year) with their universe_status."""
    return tag(silver.where(F.col("year").between(first_year, last_year)), univ)


def rejects(tagged: DataFrame) -> DataFrame:
    """Period records kept out of gold, with universe_status as the reason code."""
    return tagged.where(F.col("universe_status") != "IN_UNIVERSE").withColumnRenamed(
        "universe_status", "reject_reason"
    )


def complaint_metrics(c: DataFrame) -> DataFrame:
    """Complaint counts per (year, bbl) over IN_UNIVERSE records.

    problems_<outcome> covers every outcome and sums to problems; heat_<outcome> does the same
    within major_category = 'HEAT/HOT WATER' and sums to problems_heat. For sensitivity runs:
    problems_excl_duplicate drops problems with problem_duplicate_flag = 'Y', and
    complaints_excl_building_wide counts distinct complaints that have at least one problem
    which is not a building-wide repeat. complaints_anonymous counts distinct complaints with
    the anonymous flag.
    """
    def n(cond):
        return F.sum(F.when(cond, 1).otherwise(0))

    outcome, heat = F.col("outcome"), F.col("major_category") == HEAT_CATEGORY
    problem_aggs = [
        F.count("*").alias("problems"),
        *[n(outcome == o).alias(f"problems_{o.lower()}") for o in OUTCOME_COLUMNS],
        n(F.col("building_wide")).alias("problems_building_wide"),
        n(F.col("duplicate_flag")).alias("problems_duplicate_flag"),
        n(~F.col("duplicate_flag")).alias("problems_excl_duplicate"),
        n(F.col("type") != "NON EMERGENCY").alias("problems_emergency"),
        n(heat).alias("problems_heat"),
        *[n(heat & (outcome == o)).alias(f"heat_{o.lower()}") for o in OUTCOME_COLUMNS],
        n(heat & F.col("building_wide")).alias("heat_building_wide"),
    ]
    per_complaint = c.where(F.col("universe_status") == "IN_UNIVERSE").groupBy("year", "bbl", "complaint_id").agg(
        *problem_aggs,
        F.max(F.col("anonymous").cast("int")).alias("_anonymous"),
        F.max((~F.col("building_wide")).cast("int")).alias("_not_all_building_wide"),
    )
    names = [x for x in per_complaint.columns if x not in ("year", "bbl", "complaint_id") and not x.startswith("_")]
    return per_complaint.groupBy("year", "bbl").agg(
        F.count("*").alias("complaints"),
        F.sum("_anonymous").alias("complaints_anonymous"),
        F.sum("_not_all_building_wide").alias("complaints_excl_building_wide"),
        *[F.sum(x).alias(x) for x in names],
    )


def violation_metrics(v: DataFrame) -> DataFrame:
    """Violation counts per (inspection year, bbl) over IN_UNIVERSE records.

    viol_condition + viol_admin + viol_orders equals the record count. The class B/C columns
    are defined over CONDITION records only. viol_bc_open_now counts B/C violations inspected
    in the year that are open at the snapshot (not a year-end stock; see open_at_year_end).
    """
    def n(cond):
        return F.sum(F.when(cond, 1).otherwise(0))

    kind = F.col("violation_kind")
    cond = kind == "CONDITION"
    bc = cond & F.col("class").isin("B", "C")
    return v.where(F.col("universe_status") == "IN_UNIVERSE").groupBy("year", "bbl").agg(
        n(cond).alias("viol_condition"),
        n(kind == "ADMIN_FILING").alias("viol_admin"),
        n(kind == "ORDER").alias("viol_orders"),
        n(bc).alias("viol_bc"),
        n(cond & (F.col("class") == "C")).alias("viol_c"),
        n(bc & (F.col("resolution") == "OPEN")).alias("viol_bc_open_now"),
        n(bc & (F.col("resolution") == "DISMISSED")).alias("viol_bc_dismissed"),
        n(bc & (F.col("resolution") == "CLOSED_CORRECTED")).alias("viol_bc_closed_corrected"),
        n(cond & (F.col("rentimpairing") == "Y")).alias("viol_rent_impairing"),
    )


def open_at_year_end(violations: DataFrame, first_year: int, last_year: int) -> DataFrame:
    """One row per (class B/C CONDITION violation, year y) that was open on Dec 31 of y.

    A violation is in the stock of year y when inspectiondate <= Dec 31 of y and
    (violationstatus = 'Open' or currentstatusdate > Dec 31 of y). The input must be all-years
    silver, because most of the stock was inspected before the analysis period. The output
    `year` is the stock year (not the inspection year) and `pre_period` marks violations
    inspected before first_year. Records with record_status = BAD_DATE are excluded here and
    counted by the caller.

    This is an approximation from the current-status snapshot: only the latest status and its
    date are known, so a violation that was closed and later reopened, or whose status row was
    touched after closing, cannot be reconstructed for the years in between.
    """
    lo = F.greatest(F.year("inspectiondate"), F.lit(first_year))
    # least() skips nulls, so a closed record without a status date must be guarded explicitly.
    hi = F.when(F.col("violationstatus") == "Open", F.lit(last_year)).when(
        F.col("currentstatusdate").isNotNull(), F.least(F.year("currentstatusdate") - 1, F.lit(last_year))
    )
    return (
        violations.where(
            (F.col("violation_kind") == "CONDITION") & F.col("class").isin("B", "C")
            & (F.col("record_status") != "BAD_DATE")
        )
        .withColumn("_lo", lo).withColumn("_hi", hi)
        .where(F.col("_hi").isNotNull() & (F.col("_lo") <= F.col("_hi")))
        .select(
            "violationid", "bbl", "record_status",
            (F.year("inspectiondate") < first_year).alias("pre_period"),
            F.explode(F.sequence("_lo", "_hi")).alias("year"),
        )
    )


def open_dec31_metrics(stock_tagged: DataFrame) -> DataFrame:
    """Year-end B/C stock per (year, bbl) from tagged open_at_year_end rows."""
    return stock_tagged.where(F.col("universe_status") == "IN_UNIVERSE").groupBy("year", "bbl").agg(
        F.count("*").alias("viol_bc_open_dec31"),
        F.sum(F.col("pre_period").cast("int")).alias("viol_bc_open_dec31_pre_period"),
    )


def building_year(univ: DataFrame, *metrics: DataFrame) -> DataFrame:
    """Residential lots (units_pluto > 0) per year, left-joined to every metric frame."""
    gold = univ.where(F.col("units_pluto") > 0)
    count_cols = []
    for m in metrics:
        count_cols += [c for c in m.columns if c not in ("year", "bbl")]
        gold = gold.join(m, ["year", "bbl"], "left")
    return gold.fillna(0, subset=count_cols)


def reconciliation(tagged: DataFrame, source: str) -> DataFrame:
    return tagged.groupBy("year").pivot("universe_status", STATUSES).count().fillna(0).withColumn(
        "source", F.lit(source)
    )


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
