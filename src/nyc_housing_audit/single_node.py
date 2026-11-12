"""Single-node (pandas) twin of the Spark pipeline in silver.py.

Same stages and same output columns: bronze -> silver (classification, BBL crosswalk fill) ->
universe tagging -> building-year gold. The classification rules are the Python reference
functions in rules.py, applied once per distinct text (a few thousand strings) and broadcast
to the rows, so results match the Spark SQL twins by construction. Everything else is
vectorised pandas and numpy. Function names mirror silver.py so the two can be read side by
side. This module exists for the Spark versus single-node benchmark (scripts/benchmark.py).

Conventions: BBL is a nullable Int64, years are nullable Int32, dates are datetime64, and
low-cardinality labels are categoricals to keep the 16 million row frames small.
"""

from __future__ import annotations

import shutil
from collections.abc import Callable
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from . import paths, rules
from .silver import HEAT_CATEGORY, MIN_PLAUSIBLE_DATE, OUTCOME_COLUMNS, STATUSES

Progress = Callable[..., None]

_NULLABLE_INTS = {pa.int64(): pd.Int64Dtype(), pa.int32(): pd.Int32Dtype()}

COMPLAINT_COLUMNS = [
    "problem_id", "complaint_id", "building_id", "bbl", "received_date", "borough", "type", "major_category",
    "minor_category", "status_description", "complaint_anonymous_flag", "problem_duplicate_flag",
]
VIOLATION_COLUMNS = [
    "violationid", "buildingid", "bbl", "inspectiondate", "novissueddate", "class", "novdescription",
    "rentimpairing", "violationstatus", "currentstatusdate", "currentstatusid",
]
PLUTO_COLUMNS = [
    "analysis_year", "pluto_version", "bbl", "borough", "cd", "nta2020", "ntaname", "bldgclass", "yearbuilt",
    "numbldgs", "unitsres", "ownername",
]
HPD_COLUMNS = ["buildingid", "boroid", "block", "lot", "legalclassa", "recordstatus", "lifecycle"]

# Columns the metric functions need from the tagged silver frames.
COMPLAINT_METRIC_COLUMNS = [
    "year", "bbl", "complaint_id", "outcome", "building_wide", "anonymous", "duplicate_flag", "major_category",
    "type", "record_status",
]
VIOLATION_METRIC_COLUMNS = ["year", "bbl", "violation_kind", "class", "resolution", "rentimpairing", "record_status"]


# --- helpers ---------------------------------------------------------------------------------

def read_parquet(path: Path | str, columns: list[str]) -> pd.DataFrame:
    """Read selected columns; integers stay nullable and dates stay datetimes."""
    table = pq.read_table(str(path), columns=columns)
    return table.to_pandas(types_mapper=_NULLABLE_INTS.get, date_as_object=False, self_destruct=True)


def _true(mask: pd.Series) -> np.ndarray:
    """Boolean ndarray where missing counts as False (SQL three-valued logic in a WHERE)."""
    return mask.fillna(False).to_numpy(dtype=bool)


def _year(dates: pd.Series) -> pd.Series:
    return dates.dt.year.astype("Int32")


def _distinct_codes(s: pd.Series) -> tuple[np.ndarray, list]:
    """Row codes into a list of distinct values, with None as the last value for missing rows."""
    codes, uniques = pd.factorize(s)
    values = list(uniques) + [None]
    return np.where(codes < 0, len(uniques), codes), values


def _labels(codes: np.ndarray, values: list, fn: Callable) -> pd.Categorical:
    """fn applied to each distinct value, broadcast to the rows as a categorical."""
    mapped = np.array([fn(v) for v in values], dtype=object)
    label_codes, labels = pd.factorize(mapped)
    return pd.Categorical.from_codes(label_codes[codes], categories=labels)


def _categorical(codes: np.ndarray, values: list) -> pd.Categorical:
    """The original strings as a categorical, so repeated long texts are stored once."""
    return pd.Categorical.from_codes(np.where(codes == len(values) - 1, -1, codes), categories=values[:-1])


def _flags(codes: np.ndarray, values: list, fn: Callable) -> np.ndarray:
    return np.array([bool(fn(v)) for v in values], dtype=bool)[codes]


def _int_array(values: np.ndarray, missing: np.ndarray) -> pd.array:
    return pd.arrays.IntegerArray(values.astype("int64"), missing)


# --- bronze -> silver ------------------------------------------------------------------------

def building_crosswalk(hpd_buildings: pd.DataFrame) -> pd.DataFrame:
    """buildingid -> xw_bbl from HPD's building list, asserted unique per buildingid."""
    h = hpd_buildings
    ok = _true(h["buildingid"].notna() & h["boroid"].between(1, 5) & h["block"].notna() & h["lot"].notna())
    h = h[ok]
    xw_bbl = (
        h["boroid"].astype("int64") * 1_000_000_000 + h["block"].astype("int64") * 10_000 + h["lot"].astype("int64")
    )
    xw = pd.DataFrame({"buildingid": h["buildingid"].astype("int64"), "xw_bbl": xw_bbl}).reset_index(drop=True)
    dupes = int(xw["buildingid"].duplicated().sum())
    if dupes:
        raise ValueError(f"hpd_buildings has {dupes} buildingid values with more than one row")
    return xw


def fill_bbl(records: pd.DataFrame, crosswalk: pd.DataFrame, building_col: str) -> tuple[pd.array, pd.Categorical]:
    """Filled bbl and bbl_source (RECORD, CROSSWALK, NO_BBL) for each record.

    A null bbl is filled from the crosswalk; an existing bbl is never overwritten.
    """
    position = pd.Index(crosswalk["buildingid"].to_numpy()).get_indexer(
        records[building_col].to_numpy(dtype="int64", na_value=-1)
    )
    from_crosswalk = position >= 0
    xw_values = crosswalk["xw_bbl"].to_numpy()[np.where(from_crosswalk, position, 0)]
    has_bbl = records["bbl"].notna().to_numpy()
    values = np.where(has_bbl, records["bbl"].to_numpy(dtype="int64", na_value=0), xw_values)
    missing = ~(has_bbl | from_crosswalk)
    source = np.where(has_bbl, 0, np.where(from_crosswalk, 1, 2))
    return _int_array(values, missing), pd.Categorical.from_codes(source, ["RECORD", "CROSSWALK", "NO_BBL"])


def _record_status(dates: pd.Series, bbl: pd.array, snapshot: str) -> pd.Categorical:
    bad = (
        dates.isna().to_numpy()
        | (dates < pd.Timestamp(MIN_PLAUSIBLE_DATE)).to_numpy()
        | (dates > pd.Timestamp(snapshot)).to_numpy()
    )
    codes = np.where(bad, 0, np.where(bbl.isna(), 1, 2))
    return pd.Categorical.from_codes(codes, ["BAD_DATE", "NO_BBL", "OK"])


def complaints_silver(bronze: pd.DataFrame, crosswalk: pd.DataFrame, snapshot: str) -> pd.DataFrame:
    bbl, source = fill_bbl(bronze, crosswalk, "building_id")
    codes, values = _distinct_codes(bronze["status_description"])
    return pd.DataFrame({
        "problem_id": bronze["problem_id"], "complaint_id": bronze["complaint_id"],
        "building_id": bronze["building_id"], "bbl": bbl, "bbl_source": source,
        "received_date": bronze["received_date"], "year": _year(bronze["received_date"]),
        "borough": bronze["borough"], "type": bronze["type"], "major_category": bronze["major_category"],
        "minor_category": bronze["minor_category"], "status_description": _categorical(codes, values),
        "outcome": _labels(codes, values, rules.classify_outcome),
        "building_wide": _flags(codes, values, rules.is_building_wide),
        "anonymous": _true(bronze["complaint_anonymous_flag"] == "Y"),
        "duplicate_flag": _true(bronze["problem_duplicate_flag"] == "Y"),
        "record_status": _record_status(bronze["received_date"], bbl, snapshot),
    })


def violations_silver(bronze: pd.DataFrame, crosswalk: pd.DataFrame, snapshot: str) -> pd.DataFrame:
    bbl, source = fill_bbl(bronze, crosswalk, "buildingid")
    codes, values = _distinct_codes(bronze["novdescription"])
    is_class_i = _true(bronze["class"] == "I")
    # The kind depends on the class only through "class I", so evaluate the reference rule for
    # both cases per distinct text and pick per row.
    kind_other = np.array([rules.violation_kind("A", v) for v in values], dtype=object)[codes]
    kind_i = np.array([rules.violation_kind("I", v) for v in values], dtype=object)[codes]
    kind_codes, kinds = pd.factorize(np.where(is_class_i, kind_i, kind_other))
    # Resolution: Open wins, then the status id map, else OTHER_CLOSED.
    labels = ["OPEN", *dict.fromkeys(rules.RESOLUTION_BY_STATUS_ID.values()), "OTHER_CLOSED"]
    resolution = np.full(len(bronze), labels.index("OTHER_CLOSED"), dtype="int8")
    status_id = bronze["currentstatusid"]
    for sid, label in rules.RESOLUTION_BY_STATUS_ID.items():
        resolution[_true(status_id == sid)] = labels.index(label)
    resolution[_true(bronze["violationstatus"] == "Open")] = 0
    return pd.DataFrame({
        "violationid": bronze["violationid"], "buildingid": bronze["buildingid"], "bbl": bbl,
        "bbl_source": source, "inspectiondate": bronze["inspectiondate"], "novissueddate": bronze["novissueddate"],
        "year": _year(bronze["inspectiondate"]), "class": bronze["class"], "novdescription": bronze["novdescription"],
        "rentimpairing": bronze["rentimpairing"], "violationstatus": bronze["violationstatus"],
        "currentstatusdate": bronze["currentstatusdate"],
        "violation_kind": pd.Categorical.from_codes(kind_codes, categories=kinds),
        "class_i_fallback": is_class_i & _flags(codes, values, lambda v: rules.is_class_i_fallback("I", v)),
        "resolution": pd.Categorical.from_codes(resolution, labels),
        "record_status": _record_status(bronze["inspectiondate"], bbl, snapshot),
    })


# --- universe and tagging --------------------------------------------------------------------

def _tenure_group(pluto: pd.DataFrame) -> pd.Categorical:
    """rules.tenure_group per row, evaluated per distinct owner name and per (class, unit bucket).

    Only the NYCHA rule reads the owner name, so it is evaluated on distinct names alone; the
    other rules read the building class and whether unitsres is missing, below 3 or at least 3.
    """
    o_codes, o_values = _distinct_codes(pluto["ownername"])
    nycha = _flags(o_codes, o_values, lambda v: rules.tenure_group(v, None, None) == "NYCHA")
    c_codes, c_values = _distinct_codes(pluto["bldgclass"])
    units = pluto["unitsres"]
    bucket = np.where(units.isna().to_numpy(), 0, np.where(_true(units < 3), 1, 2))  # missing, below 3, 3 or more
    representative = [None, 0, 3]
    table = np.array(
        [[rules.tenure_group(None, c, representative[b]) for b in range(3)] for c in c_values], dtype=object
    )
    labels = np.where(nycha, "NYCHA", table[c_codes, bucket])
    codes, categories = pd.factorize(labels)
    return pd.Categorical.from_codes(codes, categories=categories)


def universe(pluto: pd.DataFrame, hpd_buildings: pd.DataFrame, first_year: int, last_year: int) -> pd.DataFrame:
    """PLUTO lots per analysis year with tenure, NTA and the HPD unit count (see silver.universe)."""
    h = hpd_buildings
    h = h[_true(h["boroid"].between(1, 5) & (h["recordstatus"] == "Active") & (h["lifecycle"] == "Building"))]
    h_bbl = (
        h["boroid"].astype("int64") * 1_000_000_000
        + h["block"].astype("Int64") * 10_000 + h["lot"].astype("Int64")
    )
    hpd_units = (
        pd.DataFrame({"bbl": h_bbl, "legalclassa": h["legalclassa"]}).dropna(subset=["bbl"])
        .groupby("bbl")["legalclassa"].agg(units_hpd=lambda s: s.sum(min_count=1), hpd_buildings="size")
        .reset_index()
    )
    hpd_units = hpd_units.astype({"bbl": "Int64", "units_hpd": "Int64", "hpd_buildings": "int64"})

    p = pluto[pluto["analysis_year"].between(first_year, last_year).to_numpy(dtype=bool, na_value=False)]
    p = p.reset_index(drop=True)
    u = pd.DataFrame({
        "year": p["analysis_year"], "bbl": pd.to_numeric(p["bbl"], errors="coerce").astype("Int64"),
        "pluto_version": p["pluto_version"], "borough": p["borough"], "cd": p["cd"], "nta2020": p["nta2020"],
        "ntaname": p["ntaname"], "bldgclass": p["bldgclass"], "yearbuilt": p["yearbuilt"],
        "numbldgs": p["numbldgs"], "units_pluto": p["unitsres"], "tenure_group": _tenure_group(p),
    })
    u = u.merge(hpd_units, on="bbl", how="left")
    u["hpd_buildings"] = u["hpd_buildings"].fillna(0).astype("int64")
    hpd, units = u["units_hpd"], u["units_pluto"]
    no_hpd = _true(hpd.isna() | (hpd <= 0))
    disagree = _true(units.isna() | (10 * (hpd - units).abs() > units))
    u["units_flag"] = pd.Categorical.from_codes(
        np.where(no_hpd, 1, np.where(disagree, 2, 0)), rules.UNITS_FLAGS
    )
    u["multi_building"] = _true(u["numbldgs"].fillna(0) > 1) | (u["hpd_buildings"] > 1).to_numpy()
    return u


def tag(records: pd.DataFrame, univ: pd.DataFrame) -> pd.DataFrame:
    """Add universe_status (one of STATUSES) by joining records to the universe on (year, bbl).

    Needs columns year, bbl and record_status. The universe must be unique per (year, bbl).
    """
    keys = pd.DataFrame({
        "year": univ["year"].astype("Int32"), "bbl": univ["bbl"],
        "_res": (univ["units_pluto"].fillna(0) > 0).to_numpy().astype("int8"),
    })
    keys = keys[keys["bbl"].notna()]
    if keys.duplicated(["year", "bbl"]).any():
        raise ValueError("universe has duplicate (year, bbl) keys")
    res = records[["year", "bbl"]].merge(keys, on=["year", "bbl"], how="left", validate="m:1")["_res"].to_numpy()
    in_pluto = ~np.isnan(res)
    ok = (records["record_status"] == "OK").to_numpy()
    codes = np.where(
        ok, np.where(~in_pluto, 2, np.where(res == 0, 3, 4)),
        np.where((records["record_status"] == "BAD_DATE").to_numpy(), 0, 1),
    )
    return records.assign(universe_status=pd.Categorical.from_codes(codes, STATUSES))


def _in_period(silver: pd.DataFrame, first_year: int, last_year: int) -> np.ndarray:
    return _true(silver["year"].between(first_year, last_year))


def tag_universe(silver: pd.DataFrame, univ: pd.DataFrame, first_year: int, last_year: int) -> pd.DataFrame:
    """Records of the analysis period (by record year) with their universe_status."""
    return tag(silver[_in_period(silver, first_year, last_year)], univ)


def rejects(tagged: pd.DataFrame) -> pd.DataFrame:
    """Period records kept out of gold, with universe_status as the reason code."""
    out = tagged[(tagged["universe_status"] != "IN_UNIVERSE").to_numpy()]
    return out.rename(columns={"universe_status": "reject_reason"})


# --- metrics ---------------------------------------------------------------------------------

def _sum_by_year_bbl(keys: pd.DataFrame, indicators: dict[str, np.ndarray]) -> pd.DataFrame:
    """Per (year, bbl) sums of 0/1 indicator columns, as int64."""
    frame = pd.DataFrame({k: v.astype("int32") for k, v in indicators.items()})
    out = frame.groupby([keys["year"].array, keys["bbl"].array], sort=False).sum().astype("int64")
    out.index.names = ["year", "bbl"]
    return out.reset_index().astype({"year": "Int32", "bbl": "Int64"})


def complaint_metrics(c: pd.DataFrame) -> pd.DataFrame:
    """Complaint counts per (year, bbl) over IN_UNIVERSE records (see silver.complaint_metrics)."""
    c = c[(c["universe_status"] == "IN_UNIVERSE").to_numpy()]
    outcome, building_wide = c["outcome"], c["building_wide"].to_numpy()
    heat = _true(c["major_category"] == HEAT_CATEGORY)
    dup = c["duplicate_flag"].to_numpy()
    ind: dict[str, np.ndarray] = {"problems": np.ones(len(c), dtype="int8")}
    for o in OUTCOME_COLUMNS:
        ind[f"problems_{o.lower()}"] = (outcome == o).to_numpy()
    ind["problems_building_wide"] = building_wide
    ind["problems_duplicate_flag"] = dup
    ind["problems_excl_duplicate"] = ~dup
    ind["problems_emergency"] = _true(c["type"].notna() & (c["type"] != "NON EMERGENCY"))
    ind["problems_heat"] = heat
    for o in OUTCOME_COLUMNS:
        ind[f"heat_{o.lower()}"] = heat & (outcome == o).to_numpy()
    ind["heat_building_wide"] = heat & building_wide
    problems = _sum_by_year_bbl(c, ind)

    per_complaint = pd.DataFrame({
        "year": c["year"].array, "bbl": c["bbl"].array, "complaint_id": c["complaint_id"].array,
        "_anonymous": c["anonymous"].to_numpy().astype("int8"), "_not_all_building_wide": (~building_wide).astype("int8"),
    }).groupby(["year", "bbl", "complaint_id"], dropna=False, sort=False)[["_anonymous", "_not_all_building_wide"]].max()
    per_complaint = per_complaint.astype("int32").reset_index()
    by_complaint = per_complaint.groupby(["year", "bbl"], sort=False).agg(
        complaints=("complaint_id", "size"), complaints_anonymous=("_anonymous", "sum"),
        complaints_excl_building_wide=("_not_all_building_wide", "sum"),
    ).astype("int64").reset_index().astype({"year": "Int32", "bbl": "Int64"})
    return by_complaint.merge(problems, on=["year", "bbl"], how="outer", validate="1:1")


def violation_metrics(v: pd.DataFrame) -> pd.DataFrame:
    """Violation counts per (inspection year, bbl) over IN_UNIVERSE records."""
    v = v[(v["universe_status"] == "IN_UNIVERSE").to_numpy()]
    kind = v["violation_kind"]
    cond = (kind == "CONDITION").to_numpy()
    bc = cond & _true(v["class"].isin(["B", "C"]))
    resolution = v["resolution"]
    return _sum_by_year_bbl(v, {
        "viol_condition": cond,
        "viol_admin": (kind == "ADMIN_FILING").to_numpy(),
        "viol_orders": (kind == "ORDER").to_numpy(),
        "viol_bc": bc,
        "viol_c": cond & _true(v["class"] == "C"),
        "viol_bc_open_now": bc & (resolution == "OPEN").to_numpy(),
        "viol_bc_dismissed": bc & (resolution == "DISMISSED").to_numpy(),
        "viol_bc_closed_corrected": bc & (resolution == "CLOSED_CORRECTED").to_numpy(),
        "viol_rent_impairing": cond & _true(v["rentimpairing"] == "Y"),
    })


def open_at_year_end(violations: pd.DataFrame, first_year: int, last_year: int) -> pd.DataFrame:
    """One row per (class B/C CONDITION violation, year y) that was open on Dec 31 of y.

    Same definition as silver.open_at_year_end: inspectiondate <= Dec 31 of y and (open, or
    currentstatusdate after Dec 31 of y). A closed record without a status date cannot be placed.
    """
    keep = (
        (violations["violation_kind"] == "CONDITION").to_numpy()
        & _true(violations["class"].isin(["B", "C"]))
        & (violations["record_status"] != "BAD_DATE").to_numpy()
    )
    s = violations[keep]
    inspected = s["inspectiondate"].dt.year.to_numpy(dtype="float64", na_value=np.nan)
    lo = np.maximum(inspected, first_year)
    status_year = s["currentstatusdate"].dt.year.to_numpy(dtype="float64", na_value=np.nan)
    is_open = _true(s["violationstatus"] == "Open")
    hi = np.where(is_open, last_year, np.minimum(status_year - 1, last_year))  # NaN when no status date
    valid = ~np.isnan(hi) & ~np.isnan(lo) & (lo <= hi)
    lo, hi, inspected = lo[valid].astype("int64"), hi[valid].astype("int64"), inspected[valid]
    s = s[valid]
    span = hi - lo + 1
    row = np.repeat(np.arange(len(s)), span)
    offset = np.arange(span.sum()) - np.repeat(np.cumsum(span) - span, span)
    return pd.DataFrame({
        "violationid": s["violationid"].array.take(row), "bbl": s["bbl"].array.take(row),
        "record_status": s["record_status"].array.take(row),
        "pre_period": (inspected < first_year)[row],
        "year": pd.array(lo[row] + offset, dtype="Int32"),
    })


def open_dec31_metrics(stock_tagged: pd.DataFrame) -> pd.DataFrame:
    """Year-end B/C stock per (year, bbl) from tagged open_at_year_end rows."""
    s = stock_tagged[(stock_tagged["universe_status"] == "IN_UNIVERSE").to_numpy()]
    return _sum_by_year_bbl(s, {
        "viol_bc_open_dec31": np.ones(len(s), dtype="int8"), "viol_bc_open_dec31_pre_period": s["pre_period"].to_numpy(),
    })


def building_year(univ: pd.DataFrame, *metrics: pd.DataFrame) -> pd.DataFrame:
    """Residential lots (units_pluto > 0) per year, left-joined to every metric frame."""
    gold = univ[_true(univ["units_pluto"] > 0)]
    count_cols: list[str] = []
    for m in metrics:
        count_cols += [c for c in m.columns if c not in ("year", "bbl")]
        gold = gold.merge(m, on=["year", "bbl"], how="left", validate="1:1")
    gold[count_cols] = gold[count_cols].fillna(0).astype("int64")
    return gold.reset_index(drop=True)


# --- the full pipeline -----------------------------------------------------------------------

def _write_partitioned(df: pd.DataFrame, directory: Path, column: str = "year") -> None:
    """Hive-style partitioned parquet, one slice at a time so the arrow copy stays small."""
    directory.mkdir(parents=True, exist_ok=True)
    codes, values = pd.factorize(df[column])
    order = np.argsort(codes, kind="stable")  # missing values (code -1) sort first
    bounds = np.concatenate([[0], np.cumsum(np.bincount(codes + 1, minlength=len(values) + 1))])
    for i in range(len(values) + 1):
        if bounds[i + 1] == bounds[i]:
            continue
        name = "__HIVE_DEFAULT_PARTITION__" if i == 0 else values[i - 1]
        _write_part(df.take(order[bounds[i]:bounds[i + 1]]), directory / f"{column}={name}", column)


def _write_part(df: pd.DataFrame, directory: Path, column: str) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(df.drop(columns=[column]), preserve_index=False), directory / "part-0.parquet")


def _write_rejects(silver: pd.DataFrame, tagged: pd.DataFrame, path: Path) -> int:
    """Write the period records kept out of gold (all silver columns plus reject_reason)."""
    out = tagged[(tagged["universe_status"] != "IN_UNIVERSE").to_numpy()]
    rej = silver.loc[out.index].assign(reject_reason=out["universe_status"].to_numpy())
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(rej, preserve_index=False), path)
    return len(rej)


def build(snapshot: str, first_year: int, last_year: int, out_dir: Path, progress: Progress | None = None) -> dict:
    """Rebuild silver, rejects and gold in memory with pandas and write them under out_dir.

    Mirrors scripts/build_gold.py without the invariant checks. Returns row counts.
    """
    step = progress or (lambda *a, **k: None)
    out_dir = Path(out_dir)
    shutil.rmtree(out_dir, ignore_errors=True)
    bronze = lambda name, cols: read_parquet(paths.bronze(snapshot, name), cols)  # noqa: E731

    step("load pluto and hpd_buildings")
    pluto, hpd = bronze("pluto", PLUTO_COLUMNS), bronze("hpd_buildings", HPD_COLUMNS)
    pluto_years = set(pluto["analysis_year"].dropna().unique())
    missing = sorted(set(range(first_year, last_year + 1)) - pluto_years)
    if missing:
        raise SystemExit(f"bronze PLUTO has no release for analysis years {missing}")
    step("crosswalk and universe", rows=len(pluto))
    crosswalk = building_crosswalk(hpd)
    univ = universe(pluto, hpd, first_year, last_year)
    del pluto, hpd

    step("load complaints")
    raw = bronze("complaints", COMPLAINT_COLUMNS)
    rows = {"complaints_bronze": len(raw)}
    step("complaints silver", rows=len(raw))
    cs = complaints_silver(raw, crosswalk, snapshot)
    del raw
    step("write complaints silver", rows=len(cs))
    _write_partitioned(cs, out_dir / "silver" / "complaints")
    step("complaints tag and metrics", rows=len(cs))
    ct = tag_universe(cs[COMPLAINT_METRIC_COLUMNS], univ, first_year, last_year)
    cm = complaint_metrics(ct)
    step("write complaints rejects")
    rows["complaints_rejects"] = _write_rejects(cs, ct, out_dir / "rejects" / "complaints.parquet")
    del cs, ct

    step("load violations")
    raw = bronze("violations", VIOLATION_COLUMNS)
    rows["violations_bronze"] = len(raw)
    step("violations silver", rows=len(raw))
    vs = violations_silver(raw, crosswalk, snapshot)
    del raw
    step("write violations silver", rows=len(vs))
    _write_partitioned(vs, out_dir / "silver" / "violations")
    step("violations tag and metrics", rows=len(vs))
    vt = tag_universe(vs[VIOLATION_METRIC_COLUMNS], univ, first_year, last_year)
    vm = violation_metrics(vt)
    rows["violations_rejects"] = _write_rejects(vs, vt, out_dir / "rejects" / "violations.parquet")
    del vt
    step("open at year end", rows=len(vs))
    stock = tag(open_at_year_end(vs, first_year, last_year), univ)
    dec31 = open_dec31_metrics(stock)
    del vs, stock

    step("building-year gold")
    gold = building_year(univ, cm, vm, dec31)
    (out_dir / "gold").mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(gold, preserve_index=False), out_dir / "gold" / "building_year.parquet")
    rows["gold_rows"] = len(gold)
    return rows
