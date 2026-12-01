# Site: NYC Rental Evidence Card

Static site (Vite, React, TypeScript). It queries the committed export files in the browser with DuckDB-WASM, so it needs no server and no Spark. `../export` is served as the public folder, so `export/<snapshot>/*.parquet` is read unchanged.

```bash
cd site
npm install
npm run dev      # http://localhost:5173
npm run build    # static output in site/dist/
```

Pages (hash routes): `#/` address or BBL search, `#/building/<bbl>` building card, `#/areas` borough figures by year, `#/about` data notes. Lists are sorted by address or name, never by a rate, and the caveats from `docs/data_dictionary.md` stay visible.
