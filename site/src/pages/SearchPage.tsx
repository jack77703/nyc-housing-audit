import { useState } from "react";
import { query } from "../db";

interface Hit {
  bbl: string;
  address: string | null;
  borough: string;
  ntaname: string | null;
  units_pluto: number;
}

// Search the latest year's lots by address text or exact BBL. Results are sorted by address,
// never by a rate (the data dictionary forbids lists that show one lot as the worst).
const SEARCH_SQL = `
  SELECT bbl::VARCHAR AS bbl, address, borough, ntaname, units_pluto
  FROM 'building_year.parquet'
  WHERE year = (SELECT max(year) FROM 'building_year.parquet')
    AND (bbl::VARCHAR = ? OR address ILIKE '%' || ? || '%')
  ORDER BY address
  LIMIT 25`;

export default function SearchPage() {
  const [text, setText] = useState("");
  const [hits, setHits] = useState<Hit[] | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function onSubmit(e: React.FormEvent) {
    e.preventDefault();
    const term = text.trim().toUpperCase().replace(/\s+/g, " ");
    if (!term) return;
    setBusy(true);
    setError(null);
    try {
      setHits(await query<Hit>(SEARCH_SQL, [term, term]));
    } catch (err) {
      setError(String(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <section>
      <h1>Look up a building</h1>
      <p>Search by street address (for example <code>426 EAST 22 STREET</code>) or a 10-digit BBL.</p>
      <form onSubmit={onSubmit} className="search">
        <input value={text} onChange={(e) => setText(e.target.value)} placeholder="Address or BBL" autoFocus />
        <button disabled={busy}>{busy ? "Searching..." : "Search"}</button>
      </form>
      {error && <p className="error">{error}</p>}
      {hits && hits.length === 0 && (
        <p>No matching lot. The site covers lots with 3 or more residential units and NYCHA lots.</p>
      )}
      {hits && hits.length > 0 && (
        <table>
          <thead>
            <tr><th>Address</th><th>Borough</th><th>Neighborhood</th><th>Units</th><th>BBL</th></tr>
          </thead>
          <tbody>
            {hits.map((h) => (
              <tr key={h.bbl}>
                <td><a href={`#/building/${h.bbl}`}>{h.address ?? "(no address)"}</a></td>
                <td>{h.borough}</td>
                <td>{h.ntaname ?? ""}</td>
                <td>{h.units_pluto}</td>
                <td>{h.bbl}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  );
}
