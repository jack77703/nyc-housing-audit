// Evidence classes and readings. Definitions live in site/scripts/build_site_data.py.
// A class says whether four readings of the record agree, never whether a building is good or bad.

export type Evidence = "agree" | "disagree" | "none";
export type Reading = "count" | "rate" | "confirmed" | "open";

export const EVIDENCE_ORDER: Evidence[] = ["agree", "disagree", "none"];

export const EVIDENCE: Record<Evidence, { label: string; color: string }> = {
  agree: { label: "Consistent", color: "#16181d" },
  disagree: { label: "Mixed signals", color: "#2d4bd8" },
  none: { label: "No record", color: "#d9d4c9" },
};

export const READINGS: { key: Reading; label: string }[] = [
  { key: "count", label: "Number of complaints" },
  { key: "rate", label: "Per 100 units" },
  { key: "confirmed", label: "Inspector-confirmed" },
  { key: "open", label: "Open violations, recent" },
];

export function verdictNote(evidence: Evidence, nTop: number, year: number): string {
  switch (evidence) {
    case "agree":
      return nTop > 0
        ? "All four readings give the same answer: each puts it in the city's highest 10%."
        : "All four readings give the same answer: none puts it in the city's highest 10%.";
    case "disagree":
      return `${nTop} of 4 readings put it in the city's highest 10%, the others do not. One number alone would mislead.`;
    case "none":
      return `Nothing on file in ${year}. Most problems are never reported, so silence is not proof of good conditions.`;
  }
}

const ADVICE: Record<Evidence, string[]> = {
  agree: ["Read the records behind the numbers: what, where, and how old", "Ask current tenants how problems get fixed"],
  disagree: ["See which readings put it high, and read those records", "Don't judge it on a single number"],
  none: ["Check heat, hot water and leaks yourself", "Ask neighbors whether problems get reported"],
};

export const advice = (evidence: Evidence) => ADVICE[evidence];
