import { useEffect, useState } from "react";
import { query } from "../db";
import { fmt } from "../format";
import Caveats from "../Caveats";

interface Year {
  year: number;
  address: string | null;
  borough: string;
  ntaname: string | null;
  units_pluto: number;
  tenure_group: string;
  rent_stabilized: boolean;
  subsidized_ll44: boolean;
  units_flag: string;
  multi_building: boolean;
  complaints: number;
  complaint_rate: number;
  viol_bc: number;
  severe_violation_rate: number;
  open_severe_prevalence_in_period: number;
  complaint_pct: number | null;
  severe_violation_pct: number | null;
  peer_group_small: boolean | null;
}

interface Violation {
  violationid: string;
  class: string;
  inspectiondate: string;
  novdescription: string;
  apartment: string | null;
}

interface Contact {
  corporation_name: string;
  contact_type: string;
}

interface Data {
  years: Year[];
  openCount: number;
  violations: Violation[];
  contacts: Contact[];
}

const YEARS_SQL = `
  SELECT year, address, borough, ntaname, units_pluto, tenure_group, rent_stabilized,
         subsidized_ll44, units_flag, multi_building,
         complaints::INTEGER AS complaints, complaint_rate,
         viol_bc::INTEGER AS viol_bc, severe_violation_rate, open_severe_prevalence_in_period,
         complaint_pct, severe_violation_pct, peer_group_small
  FROM 'building_year.parquet' WHERE bbl = ?::BIGINT ORDER BY year`;

const OPEN_COUNT_SQL = `SELECT count(*)::INTEGER AS n FROM 'open_severe_violations.parquet' WHERE bbl = ?::BIGINT`;

const OPEN_LIST_SQL = `
  SELECT violationid::VARCHAR AS violationid, class, inspectiondate::VARCHAR AS inspectiondate,
         novdescription, apartment
  FROM 'open_severe_violations.parquet' WHERE bbl = ?::BIGINT
  ORDER BY inspectiondate DESC LIMIT 20`;

const CONTACTS_SQL = `
  SELECT DISTINCT corporation_name, contact_type
  FROM 'registration_contacts.parquet' WHERE bbl = ?::BIGINT ORDER BY contact_type, corporation_name`;

export default function BuildingPage({ bbl }: { bbl: string }) {
  const [data, setData] = useState<Data | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    setData(null);
    setError(null);
    Promise.all([
      query<Year>(YEARS_SQL, [bbl]),
      query<{ n: number }>(OPEN_COUNT_SQL, [bbl]),
      query<Violation>(OPEN_LIST_SQL, [bbl]),
      query<Contact>(CONTACTS_SQL, [bbl]),
    ])
      .then(([years, [open], violations, contacts]) =>
        setData({ years, openCount: open.n, violations, contacts }),
      )
      .catch((err) => setError(String(err)));
  }, [bbl]);

  if (error) return <p className="error">{error}</p>;
  if (!data) return <p>Loading...</p>;
  if (data.years.length === 0) return <p>No record for BBL {bbl} in the export.</p>;

  const latest = data.years[data.years.length - 1];
  const isNycha = latest.tenure_group === "NYCHA";

  return (
    <section>
      <h1>{latest.address ?? `BBL ${bbl}`}</h1>
      <p className="meta">
        BBL {bbl} · {latest.borough} · {latest.ntaname ?? "no neighborhood"} · {latest.units_pluto} residential
        units · {latest.tenure_group}
        {latest.rent_stabilized && " · stabilized units reported"}
        {latest.subsidized_ll44 && " · HPD-assisted (Local Law 44)"}
      </p>

      <Caveats />

      {isNycha && (
        <p className="warn">NYCHA tenants report to NYCHA, not HPD, so this record is incomplete by design and has no percentile.</p>
      )}
      {latest.units_flag === "DISAGREE_GT10PCT" && (
        <p className="warn">PLUTO and HPD unit counts differ by more than 10%, so the rates depend on which count is right.</p>
      )}
      {latest.multi_building && (
        <p className="warn">This tax lot has more than one building; rates describe the whole lot.</p>
      )}

      <h2>By year</h2>
      <table>
        <thead>
          <tr>
            <th>Year</th><th>Complaints</th><th>per 100 units</th><th>Peer pct.</th>
            <th>Severe violations</th><th>per 100 units</th><th>Peer pct.</th>
            <th>Open severe at Dec 31 (since 2020), per 100 units</th>
          </tr>
        </thead>
        <tbody>
          {data.years.map((y) => (
            <tr key={y.year}>
              <td>{y.year}</td>
              <td>{y.complaints}</td>
              <td>{fmt(y.complaint_rate)}</td>
              <td>{fmt(y.complaint_pct, 0)}</td>
              <td>{y.viol_bc}</td>
              <td>{fmt(y.severe_violation_rate)}</td>
              <td>{fmt(y.severe_violation_pct, 0)}</td>
              <td>{fmt(y.open_severe_prevalence_in_period)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="note">
        Peer pct. is the percent of similar buildings (same year, borough, size band and tenure) with a strictly
        lower rate. It is a position in HPD's record, not a grade. A rate of zero always scores 0.
      </p>

      <h2>Open class B and C violations ({data.openCount})</h2>
      {data.openCount === 0 ? (
        <p>None open in HPD's records at the snapshot date.</p>
      ) : (
        <>
          <p className="note">Most recent 20 shown. Old records may never have been closed in the database.</p>
          <table>
            <thead><tr><th>Inspected</th><th>Class</th><th>Apt</th><th>Description</th></tr></thead>
            <tbody>
              {data.violations.map((v) => (
                <tr key={v.violationid}>
                  <td>{v.inspectiondate}</td><td>{v.class}</td><td>{v.apartment ?? ""}</td><td>{v.novdescription}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}

      <h2>Registered corporation names</h2>
      {data.contacts.length === 0 ? (
        <p>No corporation name in HPD's registration contacts for this lot.</p>
      ) : (
        <ul>
          {data.contacts.map((c) => (
            <li key={c.contact_type + c.corporation_name}>{c.corporation_name} <span className="note">({c.contact_type})</span></li>
          ))}
        </ul>
      )}
    </section>
  );
}
