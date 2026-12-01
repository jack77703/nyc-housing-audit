import * as duckdb from "@duckdb/duckdb-wasm";
import duckdb_wasm from "@duckdb/duckdb-wasm/dist/duckdb-mvp.wasm?url";
import mvp_worker from "@duckdb/duckdb-wasm/dist/duckdb-browser-mvp.worker.js?url";
import duckdb_wasm_eh from "@duckdb/duckdb-wasm/dist/duckdb-eh.wasm?url";
import eh_worker from "@duckdb/duckdb-wasm/dist/duckdb-browser-eh.worker.js?url";

export const SNAPSHOT = "2026-11-09";
const FILES = ["building_year", "open_severe_violations", "registration_contacts", "areas"];

const BUNDLES: duckdb.DuckDBBundles = {
  mvp: { mainModule: duckdb_wasm, mainWorker: mvp_worker },
  eh: { mainModule: duckdb_wasm_eh, mainWorker: eh_worker },
};

let connection: Promise<duckdb.AsyncDuckDBConnection> | null = null;

async function connect(): Promise<duckdb.AsyncDuckDBConnection> {
  const bundle = await duckdb.selectBundle(BUNDLES);
  const db = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), new Worker(bundle.mainWorker!));
  await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
  for (const name of FILES) {
    const url = new URL(`${SNAPSHOT}/${name}.parquet`, document.baseURI).href;
    await db.registerFileURL(`${name}.parquet`, url, duckdb.DuckDBDataProtocol.HTTP, false);
  }
  return db.connect();
}

/** Run a query and return plain objects. Cast BIGINT columns in SQL to avoid JS bigint values. */
export async function query<T>(sql: string, params: unknown[] = []): Promise<T[]> {
  connection ??= connect();
  const conn = await connection;
  const stmt = await conn.prepare(sql);
  try {
    const table = await stmt.query(...params);
    return table.toArray().map((row) => row.toJSON() as T);
  } finally {
    await stmt.close();
  }
}
