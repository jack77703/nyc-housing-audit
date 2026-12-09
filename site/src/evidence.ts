// Evidence classes and readings. Definitions live in site/scripts/build_site_data.py.
// A class says how many of four readings put a lot in the city's highest 10%, never whether a building
// is good or bad. "high" and "low" both mean the readings agree; they are separate classes so that the
// top and the bottom of the city never share a color.

export type Evidence = "high" | "mixed" | "low" | "none";
export type Reading = "count" | "rate" | "confirmed" | "open";

export const EVIDENCE_ORDER: Evidence[] = ["high", "mixed", "low", "none"];

export const EVIDENCE: Record<Evidence, { label: string; color: string }> = {
  high: { label: "High on every reading", color: "#16181d" },
  mixed: { label: "Mixed signals", color: "#2d4bd8" },
  low: { label: "High on no reading", color: "#9b968b" },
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
    case "high":
      return "All four readings put it in the city's highest 10%. The readings overlap (three count the same complaints), so this agreement is partly built in.";
    case "low":
      return "There are records on file, but none of the four readings puts it in the city's highest 10%.";
    case "mixed":
      return `${nTop} of 4 readings put it in the city's highest 10%, the others do not. One number alone would mislead.`;
    case "none":
      return `Nothing on file in ${year}. Most problems are never reported, so silence is not proof of good conditions.`;
  }
}

const ADVICE: Record<Evidence, string[]> = {
  high: ["Read the records behind the numbers: what, where, and how old", "Ask current tenants how problems get fixed"],
  low: ["Read the records on file: a few serious ones can matter more than a rank", "Ask neighbors whether problems get reported"],
  mixed: ["See which readings put it high, and read those records", "Don't judge it on a single number"],
  none: ["Check heat, hot water and leaks yourself", "Ask neighbors whether problems get reported"],
};

export const advice = (evidence: Evidence) => ADVICE[evidence];
