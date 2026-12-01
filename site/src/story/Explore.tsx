import { useEffect, useRef, useState } from "react";
import { Map as MapLibreMap, NavigationControl, setWorkerUrl } from "maplibre-gl";
import maplibreWorkerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url";
import type { Feature, FeatureCollection } from "geojson";
import "maplibre-gl/dist/maplibre-gl.css";
import { query, queryTable, YEAR } from "../db";
import { EVIDENCE, EVIDENCE_ORDER, type Evidence } from "../evidence";
import EvidenceCard from "./EvidenceCard";
import { normalizeAddress } from "../address";

// MapLibre 6 ships its worker as a separate module; Vite bundles it and gives its URL.
setWorkerUrl(maplibreWorkerUrl);

const STYLE = "https://tiles.openfreemap.org/styles/positron";
const HIT_PX = 6; // click tolerance around a dot, in pixels

interface Hit { bbl: string; address: string | null; borough: string; lon: number | null; lat: number | null }

// Address or BBL search over the last year's lots, sorted by address (never by a rate).
const SEARCH_SQL = `
  SELECT y.bbl::VARCHAR AS bbl, y.address, y.borough, b.lon, b.lat
  FROM 'building_year.parquet' y LEFT JOIN 'buildings.parquet' b USING (bbl)
  WHERE y.year = ${YEAR} AND (y.bbl::VARCHAR = ? OR y.address ILIKE '%' || ? || '%')
  ORDER BY y.address LIMIT 6`;

async function loadPoints(): Promise<FeatureCollection> {
  const t = await queryTable(`
    SELECT bbl::VARCHAR AS bbl, lon, lat, evidence FROM 'buildings.parquet' WHERE lat IS NOT NULL`);
  const bbl = t.getChild("bbl")!, lon = t.getChild("lon")!, lat = t.getChild("lat")!, ev = t.getChild("evidence")!;
  const features: Feature[] = [];
  for (let i = 0; i < t.numRows; i++) {
    features.push({
      type: "Feature",
      geometry: { type: "Point", coordinates: [lon.get(i), lat.get(i)] },
      properties: { b: bbl.get(i), r: EVIDENCE_ORDER.indexOf(ev.get(i) as Evidence) },
    });
  }
  return { type: "FeatureCollection", features };
}

export default function Explore() {
  const box = useRef<HTMLDivElement>(null);
  const map = useRef<MapLibreMap | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const [hidden, setHidden] = useState<Set<Evidence>>(new Set());
  const [loading, setLoading] = useState(true);
  const [text, setText] = useState("");
  const [hits, setHits] = useState<Hit[]>([]);
  const [noMatch, setNoMatch] = useState(false);

  useEffect(() => {
    const m = new MapLibreMap({
      container: box.current!, style: STYLE, center: [-73.9, 40.74], zoom: 10.4, minZoom: 9.5,
      attributionControl: { compact: true }, scrollZoom: false,
    });
    m.addControl(new NavigationControl({ showCompass: false }), "top-right");
    map.current = m;
    Promise.all([loadPoints(), m.once("load")]).then(([points]) => {
      m.addSource("b", { type: "geojson", data: points });
      // r indexes EVIDENCE_ORDER: 0 agree, 1 disagree, 2 no record. Disagree draws on top, no record below.
      m.addLayer({
        id: "b", type: "circle", source: "b",
        layout: { "circle-sort-key": ["match", ["get", "r"], 1, 2, 0, 1, 0] },
        paint: {
          "circle-radius": ["interpolate", ["linear"], ["zoom"],
            10, ["match", ["get", "r"], 2, 0.8, 1.4],
            15, ["match", ["get", "r"], 2, 4.5, 7]],
          "circle-color": ["match", ["get", "r"], 0, EVIDENCE.agree.color, 1, EVIDENCE.disagree.color, EVIDENCE.none.color],
          "circle-stroke-color": "#fff",
          "circle-stroke-width": ["interpolate", ["linear"], ["zoom"], 11, 0, 14, 1.2],
        },
      });
      m.addLayer({
        id: "sel", type: "circle", source: "b", filter: ["==", ["get", "b"], ""],
        paint: { "circle-radius": 12, "circle-color": "rgba(0,0,0,0)", "circle-stroke-color": "#2d4bd8", "circle-stroke-width": 3 },
      });
      m.on("click", (e) => {
        const { x, y } = e.point;
        const found = m.queryRenderedFeatures([[x - HIT_PX, y - HIT_PX], [x + HIT_PX, y + HIT_PX]], { layers: ["b"] });
        if (!found.length) return;
        const priority = [1, 2, 0]; // same order as the drawing: disagree, agree, no record
        found.sort((a, b) => priority[b.properties.r] - priority[a.properties.r]);
        setSelected(found[0].properties.b);
      });
      m.on("mousemove", (e) => {
        const { x, y } = e.point;
        const n = m.queryRenderedFeatures([[x - HIT_PX, y - HIT_PX], [x + HIT_PX, y + HIT_PX]], { layers: ["b"] }).length;
        m.getCanvas().style.cursor = n ? "pointer" : "";
      });
      setLoading(false);
    });
    return () => m.remove();
  }, []);

  useEffect(() => {
    const m = map.current;
    if (!m || loading) return;
    m.setFilter("sel", ["==", ["get", "b"], selected ?? ""]);
  }, [selected, loading]);

  useEffect(() => {
    const m = map.current;
    if (!m || loading) return;
    const shown = EVIDENCE_ORDER.map((e, i) => (hidden.has(e) ? -1 : i)).filter((i) => i >= 0);
    m.setFilter("b", ["in", ["get", "r"], ["literal", shown]]);
  }, [hidden, loading]);

  const chosen = useRef<string | null>(null);

  useEffect(() => {
    const term = normalizeAddress(text);
    setNoMatch(false);
    if (term.length < 3 || text === chosen.current) return setHits([]);
    const timer = setTimeout(() => query<Hit>(SEARCH_SQL, [term, term]).then((found) => {
      setHits(found);
      setNoMatch(found.length === 0);
    }), 200);
    return () => clearTimeout(timer);
  }, [text]);

  function choose(hit: Hit) {
    setSelected(hit.bbl);
    setHits([]);
    chosen.current = hit.address ?? hit.bbl;
    setText(chosen.current);
    if (hit.lon !== null && hit.lat !== null) map.current?.flyTo({ center: [hit.lon, hit.lat], zoom: 15.5, speed: 1.4 });
  }

  const toggle = (e: Evidence) =>
    setHidden((h) => { const n = new Set(h); if (n.has(e)) n.delete(e); else n.add(e); return n; });

  return (
    <div className="explore">
      <div className="mapwrap">
        <div ref={box} className="mapgl" />
        {loading && <div className="map-loading">Loading {YEAR} buildings…</div>}
        <div className="map-search">
          <input value={text} onChange={(e) => setText(e.target.value)} placeholder="Search an address or BBL" />
          {noMatch && (
            <div className="hits no-match">
              No match. Try a street address such as <b>28-30 Jackson Ave</b>, or a 10-digit BBL.
              Building names are not in the data.
            </div>
          )}
          {hits.length > 0 && (
            <ul className="hits">
              {hits.map((h) => (
                <li key={h.bbl}><button onClick={() => choose(h)}>{h.address ?? h.bbl}<span>{h.borough}</span></button></li>
              ))}
            </ul>
          )}
        </div>
        <div className="map-legend">
          <div className="t">Evidence, {YEAR}</div>
          {EVIDENCE_ORDER.map((e) => (
            <button key={e} className={hidden.has(e) ? "off" : ""} onClick={() => toggle(e)}>
              <span className="sw" style={{ background: EVIDENCE[e].color }} />{EVIDENCE[e].label}
            </button>
          ))}
        </div>
      </div>
      <EvidenceCard bbl={selected} />
    </div>
  );
}
