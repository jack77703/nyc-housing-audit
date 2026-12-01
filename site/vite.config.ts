import { createLogger, defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// DuckDB-WASM's worker sourcemaps point outside the package, so Vite warns once per source file.
// The warnings are harmless; drop them so real messages stay readable.
const logger = createLogger();
const isDuckdbSourcemapWarning = (msg: string) => msg.includes("Sourcemap for") && msg.includes("@duckdb/duckdb-wasm");
const { warn, warnOnce } = logger;
logger.warn = (msg, options) => { if (!isDuckdbSourcemapWarning(msg)) warn(msg, options); };
logger.warnOnce = (msg, options) => { if (!isDuckdbSourcemapWarning(msg)) warnOnce(msg, options); };

// The site reads the committed export files as-is: ../export is served as the public folder,
// so export/<snapshot>/<file>.parquet is available at /<snapshot>/<file>.parquet.
export default defineConfig({
  customLogger: logger,
  plugins: [react()],
  base: "./",
  publicDir: "../export",
  optimizeDeps: { exclude: ["@duckdb/duckdb-wasm"] },
});
