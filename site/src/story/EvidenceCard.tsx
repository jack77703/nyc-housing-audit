import { useEffect, useState } from "react";
import { query, YEAR } from "../db";
import { advice, EVIDENCE, EVIDENCE_ORDER, READINGS, verdictNote, type Evidence } from "../evidence";
import headlines from "../data/headlines.json";

const BOROUGHS: Record<string, string> = { BX: "Bronx", BK: "Brooklyn", MN: "Manhattan", QN: "Queens", SI: "Staten Island" };

interface Scores {
  evidence: Evidence;
  p_count: number; p_rate: number; p_confirmed: number; p_open: number;
  t_count: boolean; t_rate: boolean; t_confirmed: boolean; t_open: boolean;
}
interface Year {
  year: number; address: string | null; borough: string; ntaname: string | null;
  units_pluto: number; tenure_group: string; complaints: number;
}
interface Card { scores: Scores | null; years: Year[]; open: number }

const SCORES_SQL = `SELECT * EXCLUDE (bbl, lon, lat) FROM 'buildings.parquet' WHERE bbl = ?::BIGINT`;
const YEARS_SQL = `
  SELECT year, address, borough, ntaname, units_pluto, tenure_group, complaints::INTEGER AS complaints
  FROM 'building_year.parquet' WHERE bbl = ?::BIGINT ORDER BY year`;
const OPEN_SQL = `SELECT count(*)::INTEGER AS n FROM 'open_severe_violations.parquet' WHERE bbl = ?::BIGINT`;

export default function EvidenceCard({ bbl }: { bbl: string | null }) {
  const [card, setCard] = useState<Card | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!bbl) return;
    setError(null);
    Promise.all([query<Scores>(SCORES_SQL, [bbl]), query<Year>(YEARS_SQL, [bbl]), query<{ n: number }>(OPEN_SQL, [bbl])])
      .then(([scores, years, [open]]) => setCard({ scores: scores[0] ?? null, years, open: open.n }))
      .catch((err) => setError(String(err)));
  }, [bbl]);

  if (!bbl) return <EmptyCard />;
  if (error) return <div className="ecard"><p className="error">{error}</p></div>;
  if (!card || card.years.length === 0) return <div className="ecard"><p className="muted">Loading…</p></div>;

  const latest = card.years[card.years.length - 1];
  const s = card.scores;
  const nTop = s ? READINGS.filter((r) => s[`t_${r.key}`]).length : 0;
  const counts = card.years.map((y) => y.complaints);
  const thisYear = card.years.find((y) => y.year === YEAR)?.complaints ?? 0;

  return (
    <div className="ecard">
      <h3>{latest.address ?? `Lot ${bbl}`}</h3>
      <div className="meta">
        {BOROUGHS[latest.borough] ?? latest.borough}
        {latest.ntaname && ` · ${latest.ntaname}`} · {latest.units_pluto} units
      </div>

      {s ? (
        <>
          <div className={`verdict ${s.evidence}`}>{EVIDENCE[s.evidence].label}</div>
          <p className="verdict-note">{verdictNote(s.evidence, nTop, YEAR)}</p>
          <div className="strip">
            {READINGS.map((r) => (
              <div className="row" key={r.key}>
                <span>{r.label}</span>
                <div className="track">
                  <div className="top10" />
                  <div className={`dot${s[`t_${r.key}`] ? " hot" : ""}`} style={{ left: `${s[`p_${r.key}`]}%` }} />
                </div>
              </div>
            ))}
            <div className="axis"><div /><div><span>Lowest</span><span>vs all compared buildings, {YEAR}</span><span>Highest 10%</span></div></div>
          </div>
        </>
      ) : (
        <>
          <div className="verdict none">Not compared</div>
          <p className="verdict-note">
            {latest.tenure_group === "NYCHA"
              ? "NYCHA tenants report to NYCHA, not HPD, so this record is incomplete by design."
              : `Not among the lots compared in ${YEAR}.`}
          </p>
        </>
      )}

      <h4>Complaints per year · {card.years[0].year} to {latest.year}</h4>
      <div className="mini">
        <div className="kpi spark-box"><Spark values={counts} /></div>
        <div className="kpi"><b>{thisYear}</b><span>complaints in {YEAR}</span></div>
        <div className="kpi"><b>{card.open}</b><span>open severe violations now</span></div>
      </div>

      {s && (
        <>
          <h4>Check next</h4>
          <ul className="next">{advice(s.evidence).map((a) => <li key={a}>{a}</li>)}</ul>
        </>
      )}
      <a className="more" href={`#/building/${bbl}`}>Full record →</a>
    </div>
  );
}

function Spark({ values }: { values: number[] }) {
  const max = Math.max(...values, 4);
  const pts = values.map((v, i) => `${(i / Math.max(values.length - 1, 1)) * 112 + 4},${52 - (v / max) * 44}`).join(" ");
  return (
    <svg className="spark" viewBox="0 0 120 56" preserveAspectRatio="none" aria-label="Complaints per year">
      <polyline points={`4,52 ${pts} 116,52`} fill="#dfe5fb" stroke="none" />
      <polyline points={pts} fill="none" stroke="#2d4bd8" strokeWidth="2" vectorEffect="non-scaling-stroke" />
    </svg>
  );
}

function EmptyCard() {
  const counts = headlines.buildings.evidence_counts as Record<Evidence, number>;
  const total = headlines.buildings.ranked_lots;
  return (
    <div className="ecard empty">
      <h3>Pick a building</h3>
      <p className="verdict-note">
        Click a dot or search an address. Each of the {total.toLocaleString()} buildings with 3 or more units is read
        four ways, and sorted by how many readings put it in the city's highest 10%.
      </p>
      <div className="class-list">
        {EVIDENCE_ORDER.map((e) => (
          <div key={e} className="class-row">
            <span className="sw" style={{ background: EVIDENCE[e].color }} />
            <span>{EVIDENCE[e].label}</span>
            <b>{counts[e].toLocaleString()}</b>
          </div>
        ))}
      </div>
    </div>
  );
}
