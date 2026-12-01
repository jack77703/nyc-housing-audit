// Turn a typed address into PLUTO's spelling, e.g. "426 e 22nd st" -> "426 EAST 22 STREET".
// PLUTO writes street types and directions in full and drops ordinal suffixes.

const STREET_TYPES: Record<string, string> = {
  AVE: "AVENUE", AV: "AVENUE", BLVD: "BOULEVARD", CT: "COURT", DR: "DRIVE", HWY: "HIGHWAY",
  LN: "LANE", PKWY: "PARKWAY", PL: "PLACE", RD: "ROAD", SQ: "SQUARE", TER: "TERRACE", TPKE: "TURNPIKE",
};
const DIRECTIONS: Record<string, string> = { N: "NORTH", S: "SOUTH", E: "EAST", W: "WEST" };

export function normalizeAddress(text: string): string {
  const tokens = text.toUpperCase().replace(/[.,#]/g, " ").split(/\s+/).filter(Boolean);
  return tokens
    .map((t, i) => {
      if (t === "ST") return i === tokens.length - 1 ? "STREET" : "ST"; // "W 22 ST", but PLUTO keeps "ST MARKS PLACE"
      if (STREET_TYPES[t]) return STREET_TYPES[t];
      if (DIRECTIONS[t]) return DIRECTIONS[t];
      return t.replace(/^(\d+)(ST|ND|RD|TH)$/, "$1"); // 22ND -> 22
    })
    .join(" ");
}
