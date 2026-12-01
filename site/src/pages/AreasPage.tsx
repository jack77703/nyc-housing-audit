import { useEffect, useState } from "react";
import { query } from "../db";
import { fmt } from "../format";

interface Area {
  area_name: string;
  units: number;
  complaint_rate: number;
  severe_violation_rate: number;
  open_severe_prevalence_in_period: number;
  share_violation_issued: number | null;
  share_no_access: number | null;
}

// Borough figures per year, sorted by name (not by rate). The map view comes later.
const SQL = `
  SELECT area_name, units::INTEGER AS units, complaint_rate, severe_violation_rate,
         open_severe_prevalence_in_period, share_violation_issued, share_no_access
  FROM 'areas.parquet' WHERE area_type = 'borough' AND year = ? ORDER BY area_name`;

const YEARS = [2020, 2021, 2022, 2023, 2024, 2025];

export default function AreasPage() {
  const [year, setYear] = useState(2025);
  const [rows, setRows] = useState<Area[] | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    setRows(null);
    query<Area>(SQL, [year]).then(setRows).catch((err) => setError(String(err)));
  }, [year]);

  return (
    <section>
      <h1>Areas</h1>
      <label>
        Year{" "}
        <select value={year} onChange={(e) => setYear(Number(e.target.value))}>
          {YEARS.map((y) => <option key={y}>{y}</option>)}
        </select>
      </label>
      {error && <p className="error">{error}</p>}
      {!rows ? <p>Loading...</p> : (
        <table>
          <thead>
            <tr>
              <th>Borough</th><th>Residential units</th><th>Complaints per 100 units</th>
              <th>Severe violations per 100 units</th><th>Open severe (since 2020) per 100 units</th>
              <th>Problems ending in a violation (%)</th><th>Problems with no access (%)</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.area_name}>
                <td>{r.area_name}</td><td>{r.units.toLocaleString()}</td><td>{fmt(r.complaint_rate)}</td>
                <td>{fmt(r.severe_violation_rate)}</td><td>{fmt(r.open_severe_prevalence_in_period)}</td>
                <td>{fmt(r.share_violation_issued)}</td><td>{fmt(r.share_no_access)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      <p className="note">A neighborhood map (NTA level) is planned here.</p>
    </section>
  );
}
