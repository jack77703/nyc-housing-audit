export const fmt = (v: number | null | undefined, digits = 1) =>
  v === null || v === undefined ? "n/a" : v.toFixed(digits);
