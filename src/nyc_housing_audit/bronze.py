"""Raw CSV -> typed bronze Parquet, with a no-silent-null invariant.

Every typed column is checked: rows where the raw text was non-empty but the typed value is
NULL are counted as cast failures. Conversion fails if any column exceeds its tolerance.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import duckdb

DATE_FORMATS = ["%m/%d/%Y", "%m/%d/%Y %H:%M:%S", "%m/%d/%Y %I:%M:%S %p", "%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%d"]


def snake(name: str) -> str:
    """'Received Date' -> 'received_date', 'BuildingID' -> 'buildingid'."""
    return re.sub(r"[^0-9a-z]+", "_", name.strip().lower()).strip("_")


@dataclass
class Spec:
    name: str
    types: dict[str, str]  # snake column -> int | bigint | double | date | bbl
    max_cast_fail: dict[str, float] = field(default_factory=dict)  # column -> allowed share


def typed_expr(col: str, typ: str) -> str:
    raw = f'"{col}"'
    clean = f"nullif(trim(replace({raw}, ',', '')), '')"
    if typ in ("int", "bigint"):
        sql_type = "INTEGER" if typ == "int" else "BIGINT"
        return f"TRY_CAST(TRY_CAST({clean} AS DOUBLE) AS {sql_type})"
    if typ == "double":
        return f"TRY_CAST({clean} AS DOUBLE)"
    if typ == "bbl":
        # Valid BBLs are 10 digits with borough 1-5; anything else becomes NULL and is counted.
        as_int = f"TRY_CAST(TRY_CAST({clean} AS DOUBLE) AS BIGINT)"
        return f"CASE WHEN {as_int} BETWEEN 1000000000 AND 5999999999 THEN {as_int} END"
    if typ == "date":
        fmts = ", ".join(f"'{f}'" for f in DATE_FORMATS)
        return f"CAST(try_strptime(nullif(trim({raw}), ''), [{fmts}]) AS DATE)"
    raise ValueError(f"unknown type {typ}")


def convert(spec: Spec, csv: Path | str, out: Path, con: duckdb.DuckDBPyConnection | None = None) -> dict:
    con = con or duckdb.connect()
    src = f"read_csv('{csv}', all_varchar=true, header=true, max_line_size=10000000)"
    header = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()]
    by_snake = {snake(h): h for h in header}
    missing = set(spec.types) - set(by_snake)
    if missing:
        raise KeyError(f"{spec.name}: columns not in CSV: {sorted(missing)}")

    selects = []
    for s, h in by_snake.items():
        typ = spec.types.get(s)
        selects.append(f"{typed_expr(h, typ) if typ else f'nullif(trim(\"{h}\"), \'\')'} AS {s}")
    out.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"COPY (SELECT {', '.join(selects)} FROM {src}) TO '{out}' (FORMAT parquet, COMPRESSION zstd)")

    # Invariant: compare raw non-empty counts with typed non-null counts.
    raw_counts = ", ".join(
        f"count(nullif(trim(\"{by_snake[s]}\"), '')) AS \"{s}\"" for s in spec.types
    )
    typed_counts = ", ".join(f"count(\"{s}\") AS \"{s}\"" for s in spec.types)
    rows_raw, *raw_nn = con.execute(f"SELECT count(*), {raw_counts} FROM {src}").fetchone()
    rows_out, *typed_nn = con.execute(f"SELECT count(*), {typed_counts} FROM '{out}'").fetchone()

    report = {"rows_raw": rows_raw, "rows_out": rows_out, "cast_fail": {}}
    if rows_raw != rows_out:
        raise AssertionError(f"{spec.name}: row count changed {rows_raw} -> {rows_out}")
    errors = []
    for s, r, t in zip(spec.types, raw_nn, typed_nn):
        fails = r - t
        share = fails / r if r else 0.0
        report["cast_fail"][s] = {"raw_non_empty": r, "failed": fails, "share": round(share, 6)}
        if share > spec.max_cast_fail.get(s, 0.0):
            errors.append(f"{s}: {fails:,} of {r:,} non-empty values failed to cast")
    if errors:
        report["errors"] = errors
        raise AssertionError(f"{spec.name}: " + "; ".join(errors))
    return report
