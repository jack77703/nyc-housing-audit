"""Pure functions for the analysis report: bands, rates, peer percentiles, agreement, survey
variance and name matching.

Follows the pattern of rules.py: every classification has a Python reference and a SQL twin
(DuckDB dialect here, because the analysis runs on the small gold table), and the tests compare
the two. Nothing in this module reads files.
"""

from __future__ import annotations

import math
import re

import numpy as np

from . import rules

# --- Unit bands, peer groups ------------------------------------------------------------------

# (label, lowest unit count). Lots with fewer than 3 units get a band for reporting but no
# peer percentile.
UNIT_BANDS: list[tuple[str, int]] = [("1-2", 1), ("3-5", 3), ("6-19", 6), ("20-49", 20), ("50-99", 50), ("100+", 100)]
BAND_LABELS = [label for label, _ in UNIT_BANDS]
MIN_PEER_UNITS = 3
# Peer groups with fewer lots than this keep their percentiles but are flagged as too small.
MIN_PEER_GROUP = 30

PEER_RENTAL_RS = "RENTAL_RS_COUNT_REPORTED"
PEER_RENTAL_NO_RS = "RENTAL_NO_RS_RECORD_FOUND"
PEER_TENURES = ["CONDO", "COOP", "ONE_TWO_FAMILY", PEER_RENTAL_NO_RS, PEER_RENTAL_RS]

BOROUGHS = {"BX": "Bronx", "BK": "Brooklyn", "MN": "Manhattan", "QN": "Queens", "SI": "Staten Island"}


def unit_band(units: int | None) -> str | None:
    if units is None or units < 1:
        return None
    label = None
    for name, low in UNIT_BANDS:
        if units >= low:
            label = name
    return label


def unit_band_sql(col: str = "units_pluto") -> str:
    whens = " ".join(f"WHEN {col} >= {low} THEN '{name}'" for name, low in reversed(UNIT_BANDS))
    return f"CASE {whens} END"


def peer_tenure(tenure_group: str, units: int | None, rent_stabilized: bool) -> str | None:
    """Tenure part of the peer group, or None when the lot gets no percentile.

    No percentile for NYCHA lots (their tenants report to NYCHA, so the HPD record is
    structurally incomplete) and for lots with fewer than MIN_PEER_UNITS units. RENTAL_OTHER is
    split by the rent stabilization flag; the other tenure groups are used as they are.
    The flag means "a stabilized unit count was reported in at least one year", and its absence
    means "no registration record found", never "unregulated".
    """
    if tenure_group == "NYCHA" or units is None or units < MIN_PEER_UNITS:
        return None
    if tenure_group == "RENTAL_OTHER":
        return PEER_RENTAL_RS if rent_stabilized else PEER_RENTAL_NO_RS
    return tenure_group


def peer_tenure_sql(tenure_col: str = "tenure_group", units_col: str = "units_pluto", rs_col: str = "rent_stabilized") -> str:
    return (
        f"CASE WHEN {tenure_col} = 'NYCHA' OR {units_col} IS NULL OR {units_col} < {MIN_PEER_UNITS} THEN NULL "
        f"WHEN {tenure_col} = 'RENTAL_OTHER' THEN CASE WHEN {rs_col} THEN '{PEER_RENTAL_RS}' ELSE '{PEER_RENTAL_NO_RS}' END "
        f"ELSE {tenure_col} END"
    )


# --- Rates and percentiles --------------------------------------------------------------------

def rate_per_100(count: float | None, units: float | None) -> float | None:
    """Events per 100 residential units; None when there is no positive denominator."""
    if count is None or units is None or units <= 0:
        return None
    return 100.0 * count / units


def pct_change(base: float | None, variant: float | None) -> float | None:
    if base is None or variant is None or base == 0:
        return None
    return 100.0 * (variant - base) / base


def percentile_below(values: list[float]) -> list[float]:
    """Peer percentile: the percent of the group with a strictly lower value.

    100 * (number of peers strictly below) / (group size). Ties share one value. A zero rate
    always scores 0 however many peers are also at zero, the lowest positive rate scores the
    share of the group that is at zero, and the result is always in [0, 100). This is used
    because most building-years have zero complaints: a mid-rank percentile would place a
    building with a clean record at, say, the 45th percentile of a group where 90% are at zero.
    """
    ordered = sorted(values)
    n = len(values)
    below: dict[float, int] = {}
    for i, v in enumerate(ordered):
        below.setdefault(v, i)
    return [100.0 * below[v] / n for v in values]


def percentile_below_sql(rate_col: str, partition: str) -> str:
    """SQL twin of percentile_below as a window expression over `partition`."""
    return (
        f"100.0 * (rank() OVER (PARTITION BY {partition} ORDER BY {rate_col}) - 1) "
        f"/ count(*) OVER (PARTITION BY {partition})"
    )


# --- Agreement between complaints and violations ----------------------------------------------

QUADRANTS = ["BOTH_HIGH", "COMPLAINTS_ONLY", "VIOLATIONS_ONLY", "BOTH_LOW"]
QUADRANT_THRESHOLDS = [50, 75, 90]


def is_high(percentile: float, threshold: float) -> bool:
    """High means at least `threshold` percent of peers have a strictly lower rate."""
    return percentile >= threshold


def quadrant(complaint_pct: float, violation_pct: float, threshold: float = 50) -> str:
    c, v = is_high(complaint_pct, threshold), is_high(violation_pct, threshold)
    if c and v:
        return "BOTH_HIGH"
    if c:
        return "COMPLAINTS_ONLY"
    if v:
        return "VIOLATIONS_ONLY"
    return "BOTH_LOW"


def quadrant_sql(complaint_col: str, violation_col: str, threshold: float) -> str:
    return (
        f"CASE WHEN {complaint_col} >= {threshold} AND {violation_col} >= {threshold} THEN 'BOTH_HIGH' "
        f"WHEN {complaint_col} >= {threshold} THEN 'COMPLAINTS_ONLY' "
        f"WHEN {violation_col} >= {threshold} THEN 'VIOLATIONS_ONLY' ELSE 'BOTH_LOW' END"
    )


# --- Complaint outcome groups -----------------------------------------------------------------

# Report label -> outcome codes from rules.py. "Other" is everything not named, so the groups
# always cover every outcome column of gold.
_NAMED_OUTCOMES = {
    "Violation issued": ["VIOLATION_ISSUED"],
    "Prior violation": ["PRIOR_VIOLATION"],
    "No violation": ["NO_VIOLATION"],
    "No access": ["NO_ACCESS"],
    "Resolved per contact": ["RESOLVED_PER_CONTACT"],
}
_HEAT_NAMED = {**_NAMED_OUTCOMES, "Heat not required": ["HEAT_NOT_REQUIRED"]}


def outcome_groups(heat: bool = False) -> dict[str, list[str]]:
    """Ordered {label: [outcome codes]} ending with "Other"; heat adds "Heat not required"."""
    named = _HEAT_NAMED if heat else _NAMED_OUTCOMES
    used = {o for codes in named.values() for o in codes}
    other = [o for o in rules.OUTCOMES if o not in used and o != "UNCLASSIFIED"]
    return {**named, "Other": other}


def shares(counts: list[float]) -> list[float]:
    """Percent shares of a list of counts (all zero when the total is zero)."""
    total = sum(counts)
    return [100.0 * c / total if total else 0.0 for c in counts]


# --- Rank correlation and bootstrap -----------------------------------------------------------

def _tie_groups(v: np.ndarray) -> tuple[np.ndarray, int]:
    """Group id of each element (equal values share an id, ids ascend with the value)."""
    order = np.argsort(v, kind="stable")
    sv = v[order]
    gid_sorted = np.concatenate([[0], np.cumsum(sv[1:] != sv[:-1])])
    gid = np.empty(len(v), dtype=np.int64)
    gid[order] = gid_sorted
    return gid, int(gid_sorted[-1]) + 1


def _weighted_midranks(gid: np.ndarray, n_groups: int, w: np.ndarray) -> np.ndarray:
    gw = np.bincount(gid, weights=w, minlength=n_groups)
    mid = np.cumsum(gw) - gw + (gw + 1) / 2
    return mid[gid]


def _weighted_corr(a: np.ndarray, b: np.ndarray, w: np.ndarray) -> float:
    sw = w.sum()
    da, db = a - (w * a).sum() / sw, b - (w * b).sum() / sw
    denom = math.sqrt((w * da * da).sum() * (w * db * db).sum())
    return float((w * da * db).sum() / denom) if denom > 0 else float("nan")


def weighted_spearman(x, y, w=None) -> float:
    """Spearman rank correlation with average ranks for ties and integer frequency weights.

    With weights w the result equals the unweighted coefficient on the data where row i is
    repeated w[i] times, which is what a bootstrap resample is.
    """
    x, y = np.asarray(x, dtype=float), np.asarray(y, dtype=float)
    w = np.ones(len(x)) if w is None else np.asarray(w, dtype=float)
    if len(x) < 2:
        return float("nan")
    gx, nx = _tie_groups(x)
    gy, ny = _tie_groups(y)
    return _weighted_corr(_weighted_midranks(gx, nx, w), _weighted_midranks(gy, ny, w), w)


def spearman(x, y) -> float:
    return weighted_spearman(x, y)


def bootstrap_spearman(x, y, clusters=None, n_boot: int = 1000, seed: int = 0, level: float = 0.95) -> dict:
    """Spearman coefficient with a percentile bootstrap interval.

    When `clusters` is given (for example the BBL of each building-year), whole clusters are
    resampled with replacement so that repeated years of one building stay together. Without
    it rows are resampled independently. The seed makes the interval reproducible.
    """
    x, y = np.asarray(x, dtype=float), np.asarray(y, dtype=float)
    n = len(x)
    if n < 3:
        return {"rho": float("nan"), "lo": float("nan"), "hi": float("nan"), "n": n, "clusters": n, "n_boot": 0}
    codes = np.arange(n) if clusters is None else np.unique(np.asarray(clusters), return_inverse=True)[1]
    k = int(codes.max()) + 1
    gx, nx = _tie_groups(x)
    gy, ny = _tie_groups(y)
    rng = np.random.default_rng(seed)
    draws = np.empty(n_boot)
    for b in range(n_boot):
        w = np.bincount(rng.integers(0, k, k), minlength=k)[codes].astype(float)
        draws[b] = _weighted_corr(_weighted_midranks(gx, nx, w), _weighted_midranks(gy, ny, w), w)
    alpha = (1 - level) / 2
    lo, hi = np.nanquantile(draws, [alpha, 1 - alpha])
    ones = np.ones(n)
    rho = _weighted_corr(_weighted_midranks(gx, nx, ones), _weighted_midranks(gy, ny, ones), ones)
    return {"rho": rho, "lo": float(lo), "hi": float(hi), "n": n, "clusters": k, "n_boot": n_boot}


# --- Survey estimates with replicate weights --------------------------------------------------

REPLICATE_FACTOR = 4 / 80  # NYCHVS successive difference replication with 80 replicates


def replicate_se(estimate: float, replicate_estimates, factor: float = REPLICATE_FACTOR) -> float:
    """Standard error = sqrt(factor * sum over replicates of (replicate - full sample)^2)."""
    reps = np.asarray(replicate_estimates, dtype=float)
    return float(math.sqrt(factor * ((reps - estimate) ** 2).sum()))


def survey_share(universe, event, weights) -> dict:
    """Weighted percent of `universe` rows where `event` is true, with a replicate-weight SE.

    weights has one row per record and one column per weight: column 0 is the full-sample
    weight and the rest are the replicate weights. n and events are unweighted record counts.
    """
    universe, event = np.asarray(universe, dtype=bool), np.asarray(event, dtype=bool)
    w = np.asarray(weights, dtype=float)
    hit = universe & event
    n, k = int(universe.sum()), int(hit.sum())
    denom = w[universe].sum(axis=0)
    if n == 0 or denom[0] <= 0:
        return {"n": n, "events": k, "pct": None, "se": None}
    est = 100.0 * w[hit].sum(axis=0) / denom
    return {"n": n, "events": k, "pct": float(est[0]), "se": replicate_se(est[0], est[1:])}


def concordant_pairs(a: list[float], b: list[float], a_lo: list[float], a_hi: list[float]) -> dict:
    """Rank agreement between two measures over strata, counting only clearly ordered pairs.

    A pair of strata is used when the intervals of measure `a` (the survey) do not overlap, so
    its order is not within sampling noise. The pair is concordant when measure `b` orders the
    two strata the same way.
    """
    used = same = 0
    for i in range(len(a)):
        for j in range(i + 1, len(a)):
            if a_hi[i] < a_lo[j] or a_hi[j] < a_lo[i]:
                used += 1
                same += (a[i] - a[j]) * (b[i] - b[j]) > 0
    return {"pairs_clearly_ordered": used, "concordant": int(same)}


# --- Top group under two readings of the same record ------------------------------------------

def top_set(values, groups, share: float = 0.10) -> np.ndarray:
    """Mask of the top `share` of each group: values at or above the group's k-th largest value,
    where k = ceil(share * group size).

    Ties at the cutoff are all kept, so the set can be larger than the share. A value of zero is
    never in the top set, in line with the percentile rule that an empty record is never high.
    """
    v = np.asarray(values, dtype=float)
    g = np.asarray(groups)
    mask = np.zeros(len(v), dtype=bool)
    for key in np.unique(g):
        idx = np.flatnonzero(g == key)
        k = math.ceil(share * len(idx))
        cutoff = np.partition(v[idx], len(idx) - k)[len(idx) - k]
        mask[idx] = (v[idx] >= cutoff) & (v[idx] > 0)
    return mask


def top_set_change(obvious, corrected, groups, share: float = 0.10) -> dict:
    """How far the top group moves when one reading of the record replaces another.

    `obvious` and `corrected` are two measures of the same rows. `dropped` counts rows in the top
    set of the obvious reading that are not in the top set of the corrected one, `entered` the
    reverse.
    """
    a, b = top_set(obvious, groups, share), top_set(corrected, groups, share)
    n_a, n_b, both = int(a.sum()), int(b.sum()), int((a & b).sum())
    return {
        "rows": len(a), "top_obvious": n_a, "top_corrected": n_b, "in_both": both,
        "dropped": n_a - both, "entered": n_b - both,
        "dropped_pct": 100.0 * (n_a - both) / n_a if n_a else None,
        "entered_pct": 100.0 * (n_b - both) / n_b if n_b else None,
    }


# --- Registration contact names ---------------------------------------------------------------

_ENTITY_SUFFIXES = {"LLC", "INC", "INCORPORATED", "CORP", "CORPORATION", "CO", "COMPANY", "LP", "LLP", "LTD", "LIMITED"}
# A corporation name must contain one of these tokens to be listed in the report, which keeps
# names of individual people typed into the corporation field out of it.
ENTITY_TOKENS = _ENTITY_SUFFIXES | {
    "HDFC", "ASSOCIATES", "ASSOC", "REALTY", "PROPERTIES", "HOLDINGS", "MANAGEMENT", "MGMT", "PARTNERS",
    "HOUSING", "DEVELOPMENT", "FUND", "EQUITIES", "GROUP", "OWNERS", "APARTMENTS", "TRUST", "ESTATES",
}


def normalize_name(name: str | None) -> str:
    """Upper-case key with punctuation removed and spaces collapsed ("" for a missing name)."""
    text = re.sub(r"[^A-Z0-9 ]", "", (name or "").upper().replace("&", " AND "))
    return " ".join(text.split())


def normalize_corp_name(name: str | None) -> str:
    """normalize_name with dotted abbreviations joined and legal suffix tokens dropped.

    "123 Main St. L.L.C." and "123 MAIN ST LLC" share the key "123 MAIN ST". Used only to count
    near-duplicate spellings that an exact-match lookup does not merge.
    """
    text = re.sub(r"\b([A-Z])\.\s*(?=[A-Z]\b)", r"\1", (name or "").upper())
    tokens = normalize_name(text).split()
    while tokens and tokens[-1] in _ENTITY_SUFFIXES:
        tokens.pop()
    return " ".join(tokens)


def looks_like_entity(name: str | None) -> bool:
    return any(t in ENTITY_TOKENS for t in normalize_name(re.sub(r"\.", "", name or "")).split())


# --- Markdown formatting ----------------------------------------------------------------------

def fmt_int(v) -> str:
    return "n/a" if v is None else f"{int(round(v)):,}"


def fmt_num(v, digits: int = 1) -> str:
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "n/a"
    return f"{v:,.{digits}f}"


def fmt_pct(v, digits: int = 1) -> str:
    text = fmt_num(v, digits)
    return text if text == "n/a" else text + "%"


def fmt_signed(v, digits: int = 1) -> str:
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "n/a"
    return f"{v:+,.{digits}f}%"


def fmt_ci(lo, hi, digits: int = 2) -> str:
    return f"{fmt_num(lo, digits)} to {fmt_num(hi, digits)}"


def md_table(headers: list[str], rows: list[list], align: str | None = None) -> str:
    """GitHub markdown table. align has one of l, r per column (default: first left, rest right)."""
    align = align or "l" + "r" * (len(headers) - 1)
    rule = ["---" if a == "l" else "---:" for a in align]
    lines = ["| " + " | ".join(headers) + " |", "| " + " | ".join(rule) + " |"]
    lines += ["| " + " | ".join(str(c) for c in row) + " |" for row in rows]
    return "\n".join(lines)
