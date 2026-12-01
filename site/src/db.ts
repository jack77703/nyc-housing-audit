import * as duckdb from "@duckdb/duckdb-wasm";
import duckdb_wasm from "@duckdb/duckdb-wasm/dist/duckdb-mvp.wasm?url";
import mvp_worker from "@duckdb/duckdb-wasm/dist/duckdb-browser-mvp.worker.js?url";
import duckdb_wasm_eh from "@duckdb/duckdb-wasm/dist/duckdb-eh.wasm?url";
import eh_worker from "@duckdb/duckdb-wasm/dist/duckdb-browser-eh.worker.js?url";
import buildingsUrl from "./data/buildings.parquet?url";
import headlines from "./data/headlines.json";

export const SNAPSHOT = headlines.snapshot;
export const YEAR = headlines.last_year;
const EXPORT_FILES = ["building_year", "open_severe_violations", "registration_contacts"];

const BUNDLES: duckdb.DuckDBBundles = {
  mvp: { mainModule: duckdb_wasm, mainWorker: mvp_worker },
  eh: { mainModule: duckdb_wasm_eh, mainWorker: eh_worker },
};

let connection: Promise<duckdb.AsyncDuckDBConnection> | null = null;

// The Arrow table type of the Arrow copy bundled inside duckdb-wasm.
export type Table = Awaited<ReturnType<duckdb.AsyncPreparedStatement["query"]>>;

async function connect(): Promise<duckdb.AsyncDuckDBConnection> {
  const bundle = await duckdb.selectBundle(BUNDLES);
  const db = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), new Worker(bundle.mainWorker!));
  await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
  const files: [string, string][] = [
    ...EXPORT_FILES.map((name): [string, string] => [name, `${SNAPSHOT}/${name}.parquet`]),
    ["buildings", buildingsUrl],
  ];
  for (const [name, path] of files) {
    const url = new URL(path, document.baseURI).href;
    await db.registerFileURL(`${name}.parquet`, url, duckdb.DuckDBDataProtocol.HTTP, false);
  }
  return db.connect();
}

/** Run a query and return the Arrow table (for large column reads). */
export async function queryTable(sql: string, params: unknown[] = []): Promise<Table> {
  connection ??= connect();
  const conn = await connection;
  const stmt = await conn.prepare(sql);
  try {
    return await stmt.query(...params);
  } finally {
    await stmt.close();
  }
}

/** Run a query and return plain objects. Cast BIGINT columns in SQL to avoid JS bigint values. */
export async function query<T>(sql: string, params: unknown[] = []): Promise<T[]> {
  const table = await queryTable(sql, params);
  return table.toArray().map((row) => row.toJSON() as T);
}
