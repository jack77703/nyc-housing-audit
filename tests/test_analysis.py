"""Unit tests for the pure analysis functions and their DuckDB SQL twins."""

import math

import duckdb
import numpy as np
import pytest

from nyc_housing_audit import analysis as A
from nyc_housing_audit import rules


@pytest.fixture(scope="module")
def con():
    return duckdb.connect()


def test_unit_band_matches_sql(con):
    units = [None, 0, 1, 2, 3, 5, 6, 19, 20, 49, 50, 99, 100, 5000]
    expected = [None, None, "1-2", "1-2", "3-5", "3-5", "6-19", "6-19", "20-49", "20-49", "50-99", "50-99", "100+", "100+"]
    assert [A.unit_band(u) for u in units] == expected
    got = con.execute(
        f"SELECT {A.unit_band_sql('u')} FROM (SELECT unnest(?::INT[]) AS u, generate_subscripts(?::INT[], 1) AS i) ORDER BY i",
        [units, units],
    ).fetchall()
    # DuckDB has no band for a zero count either (no WHEN matches).
    assert [g[0] for g in got] == expected


def test_peer_tenure_matches_sql(con):
    cases = [
        ("NYCHA", 200, False), ("NYCHA", 200, True), ("RENTAL_OTHER", 2, True), ("RENTAL_OTHER", 3, True),
        ("RENTAL_OTHER", 3, False), ("COOP", 40, True), ("CONDO", 40, False), ("ONE_TWO_FAMILY", 2, False),
        ("ONE_TWO_FAMILY", 4, False), ("RENTAL_OTHER", None, False),
    ]
    expected = [None, None, None, A.PEER_RENTAL_RS, A.PEER_RENTAL_NO_RS, "COOP", "CONDO", None, "ONE_TWO_FAMILY", None]
    assert [A.peer_tenure(*c) for c in cases] == expected
    for case, want in zip(cases, expected):
        got = con.execute(
            f"SELECT {A.peer_tenure_sql('t', 'u', 'r')} FROM (SELECT ? AS t, ?::INT AS u, ? AS r)", list(case)
        ).fetchone()[0]
        assert got == want
    assert set(e for e in expected if e) <= set(A.PEER_TENURES)


def test_rate_arithmetic():
    assert A.rate_per_100(27, 100) == 27.0
    assert A.rate_per_100(1, 3) == pytest.approx(33.3333333)
    assert A.rate_per_100(0, 8) == 0.0
    assert A.rate_per_100(5, 0) is None
    assert A.rate_per_100(5, None) is None
    assert A.rate_per_100(None, 5) is None
    assert A.pct_change(20, 25) == 25.0
    assert A.pct_change(20, 15) == -25.0
    assert A.pct_change(0, 15) is None


def test_percentile_zeros_and_ties():
    # Eight of ten peers at zero: every zero scores 0, the first positive scores the zero share.
    values = [0, 0, 0, 0, 0, 0, 0, 0, 5.0, 9.0]
    assert A.percentile_below(values) == [0.0] * 8 + [80.0, 90.0]
    # Ties share one value and order of input does not matter.
    assert A.percentile_below([3, 1, 3, 2]) == [50.0, 0.0, 50.0, 25.0]
    assert A.percentile_below([7.5]) == [0.0]
    assert A.percentile_below([4, 4, 4]) == [0.0, 0.0, 0.0]
    out = A.percentile_below([0.1 * i for i in range(1000)])
    assert min(out) == 0.0 and max(out) < 100.0


def test_percentile_sql_matches_python(con):
    rows = [("a", 0.0), ("a", 0.0), ("a", 2.5), ("a", 2.5), ("a", 10.0), ("b", 1.0), ("b", 0.0), ("c", 4.0)]
    con.execute("CREATE OR REPLACE TEMP TABLE t (g VARCHAR, r DOUBLE)")
    con.executemany("INSERT INTO t VALUES (?, ?)", rows)
    got = con.execute(f"SELECT g, r, {A.percentile_below_sql('r', 'g')} FROM t").fetchall()
    for g in "abc":
        values = [r for gg, r in rows if gg == g]
        expected = dict(zip(values, A.percentile_below(values)))
        for gg, r, p in got:
            if gg == g:
                assert p == pytest.approx(expected[r])


def test_quadrant_assignment(con):
    assert A.quadrant(80, 60) == "BOTH_HIGH"
    assert A.quadrant(50, 50) == "BOTH_HIGH"  # the threshold itself counts as high
    assert A.quadrant(80, 49.9) == "COMPLAINTS_ONLY"
    assert A.quadrant(0, 75) == "VIOLATIONS_ONLY"
    assert A.quadrant(0, 0) == "BOTH_LOW"
    assert A.quadrant(80, 60, threshold=75) == "COMPLAINTS_ONLY"
    assert A.quadrant(80, 95, threshold=90) == "VIOLATIONS_ONLY"
    for c, v, t in [(80, 60, 50), (50, 50, 50), (80, 49.9, 50), (0, 75, 50), (0, 0, 50), (80, 95, 90)]:
        got = con.execute(f"SELECT {A.quadrant_sql('c', 'v', t)} FROM (SELECT ?::DOUBLE AS c, ?::DOUBLE AS v)", [c, v]).fetchone()[0]
        assert got == A.quadrant(c, v, t)
    assert set(A.QUADRANTS) == {A.quadrant(c, v) for c in (0, 99) for v in (0, 99)}


def test_outcome_groups_cover_every_outcome():
    for heat in (False, True):
        groups = A.outcome_groups(heat)
        codes = [o for g in groups.values() for o in g]
        assert sorted(codes) == sorted(o for o in rules.OUTCOMES if o != "UNCLASSIFIED")
        assert list(groups)[-1] == "Other"
    assert "HEAT_NOT_REQUIRED" in A.outcome_groups()["Other"]
    assert A.outcome_groups(heat=True)["Heat not required"] == ["HEAT_NOT_REQUIRED"]


def test_shares_sum_to_100():
    assert A.shares([1, 1, 2]) == [25.0, 25.0, 50.0]
    assert sum(A.shares([3, 7, 11, 13])) == pytest.approx(100.0)
    assert A.shares([0, 0]) == [0.0, 0.0]


def test_spearman_with_ties():
    assert A.spearman([1, 2, 3, 4], [10, 20, 30, 40]) == pytest.approx(1.0)
    assert A.spearman([1, 2, 3, 4], [4, 3, 2, 1]) == pytest.approx(-1.0)
    # Hand-checked with average ranks: x ranks 1.5, 1.5, 3, 4 and y ranks 1, 2.5, 2.5, 4.
    assert A.spearman([0, 0, 1, 2], [0, 1, 1, 5]) == pytest.approx(0.8333333333)
    assert math.isnan(A.spearman([1, 1, 1], [1, 2, 3]))


def test_weighted_spearman_equals_repeated_rows():
    rng = np.random.default_rng(1)
    x, y = rng.integers(0, 5, 40).astype(float), rng.integers(0, 5, 40).astype(float)
    w = rng.integers(0, 4, 40)
    expected = A.spearman(np.repeat(x, w), np.repeat(y, w))
    assert A.weighted_spearman(x, y, w) == pytest.approx(expected)


def test_bootstrap_is_reproducible_and_brackets_estimate():
    rng = np.random.default_rng(2)
    x = rng.normal(size=300)
    y = x + rng.normal(size=300)
    clusters = np.repeat(np.arange(100), 3)
    a = A.bootstrap_spearman(x, y, clusters, n_boot=200, seed=7)
    b = A.bootstrap_spearman(x, y, clusters, n_boot=200, seed=7)
    assert a == b
    assert a["clusters"] == 100 and a["n"] == 300
    assert a["lo"] < a["rho"] < a["hi"]
    assert a["rho"] == pytest.approx(A.spearman(x, y))
    assert A.bootstrap_spearman(x, y, n_boot=50, seed=7)["clusters"] == 300


def test_replicate_weight_variance():
    # Two replicates off by +1 and -2: variance = (4/80) * (1 + 4) = 0.25.
    assert A.replicate_se(10.0, [11.0, 8.0]) == pytest.approx(0.5)
    assert A.replicate_se(10.0, [10.0] * 80) == 0.0
    assert A.replicate_se(10.0, [11.0, 8.0], factor=1.0) == pytest.approx(math.sqrt(5))


def test_survey_share_uses_full_and_replicate_weights():
    universe = [True, True, True, False]
    event = [True, False, False, True]
    # Columns: full-sample weight, then two replicate weights.
    weights = [[10, 20, 10], [30, 20, 10], [0, 0, 20], [99, 99, 99]]
    out = A.survey_share(universe, event, weights)
    assert out["n"] == 3 and out["events"] == 1
    assert out["pct"] == pytest.approx(25.0)
    # Replicate estimates are 50% and 25%: se = sqrt(0.05 * (25^2 + 0)).
    assert out["se"] == pytest.approx(math.sqrt(0.05 * 625))
    assert A.survey_share([False], [True], [[1, 1]])["pct"] is None


def test_concordant_pairs_skips_overlapping_intervals():
    a, lo, hi = [10, 20, 21], [9, 18, 19], [11, 22, 23]
    # Strata 2 and 3 overlap on the survey side, so only two pairs count; b reverses one.
    assert A.concordant_pairs(a, [1, 2, 0], lo, hi) == {"pairs_clearly_ordered": 2, "concordant": 1}


def test_top_set_keeps_ties_and_never_zero():
    # Group of 10, top 20% means k = 2; the cutoff value 5 is tied three ways, all kept.
    values = [9, 5, 5, 5, 1, 0, 0, 0, 0, 0]
    assert A.top_set(values, [1] * 10, 0.20).tolist() == [True, True, True, True] + [False] * 6
    # A group where the cutoff falls on zero keeps only the positive values.
    assert A.top_set([3, 0, 0, 0], [1] * 4, 0.50).tolist() == [True, False, False, False]
    # Groups are cut separately: each year keeps its own top row.
    assert A.top_set([1, 2, 30, 40], [2020, 2020, 2021, 2021], 0.50).tolist() == [False, True, False, True]


def test_top_set_change_counts_dropped_and_entered():
    # Four buildings in one year; raw counts favor the big one, rates favor the small one.
    counts, rates = [50, 10, 4, 0], [5.0, 10.0, 40.0, 0.0]
    r = A.top_set_change(counts, rates, [2025] * 4, share=0.25)
    assert (r["top_obvious"], r["top_corrected"], r["in_both"], r["dropped"], r["entered"]) == (1, 1, 0, 1, 1)
    assert r["dropped_pct"] == 100.0 and r["entered_pct"] == 100.0
    same = A.top_set_change(rates, rates, [2025] * 4, share=0.25)
    assert same["dropped"] == 0 and same["dropped_pct"] == 0.0
    empty = A.top_set_change([0, 0], [0, 0], [1, 1])
    assert empty["top_obvious"] == 0 and empty["dropped_pct"] is None


def test_name_normalization():
    assert A.normalize_corp_name("123 Main St. L.L.C.") == "123 MAIN ST"
    assert A.normalize_corp_name("123 MAIN ST LLC") == "123 MAIN ST"
    assert A.normalize_corp_name("  A & B  Realty,  Corp. ") == "A AND B REALTY"
    assert A.normalize_corp_name(None) == ""
    assert A.normalize_name("O'Neil-Smith ") == "ONEILSMITH"
    assert A.looks_like_entity("456 OAK HDFC")
    assert A.looks_like_entity("Oak Street L.L.C.")
    assert not A.looks_like_entity("JANE DOE")


def test_formatting():
    assert A.fmt_int(1234567) == "1,234,567"
    assert A.fmt_num(1234.567) == "1,234.6"
    assert A.fmt_pct(None) == "n/a"
    assert A.fmt_signed(-3.21) == "-3.2%"
    assert A.md_table(["a", "b"], [["x", 1]]) == "| a | b |\n| --- | ---: |\n| x | 1 |"
