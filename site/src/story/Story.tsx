import { useEffect } from "react";
import headlines from "../data/headlines.json";
import Explore from "./Explore";

const pct = (v: number) => Math.round(v);
const millions = (v: number) => `${(v / 1e6).toFixed(1)}M`;

const TRAPS = [
  { key: "size", title: "Building size", text: "Big buildings get more complaints. Per unit, the list reshuffles." },
  { key: "confirmed", title: "Unconfirmed", text: "Keep only complaints an inspector confirmed." },
  { key: "stale", title: "Old records", text: "Many \"open\" violations are years-old records never closed." },
  { key: "names", title: "Name spellings", text: "Of lots under a company name, a name lookup misses some of its other lots." },
] as const;

/** Fade sections in as they scroll into view; bars grow to their data-w width. */
function useReveal() {
  useEffect(() => {
    const io = new IntersectionObserver((entries) => entries.forEach((e) => {
      if (!e.isIntersecting) return;
      e.target.classList.add("in");
      e.target.querySelectorAll<HTMLElement>(".fill").forEach((f) => (f.style.width = f.dataset.w ?? "0"));
      io.unobserve(e.target);
    }), { threshold: 0.15 });
    document.querySelectorAll(".reveal").forEach((el) => io.observe(el));
    return () => io.disconnect();
  }, []);
}

export default function Story() {
  useReveal();
  const { traps, reporting, records, proof, buildings } = headlines;
  const called = pct(reporting.all);
  const range = `${headlines.first_year} to ${headlines.last_year}`;

  return (
    <>
      <section className="hero" id="top">
        <div className="wrap reveal">
          <div className="eyebrow">NYC housing records · {range}</div>
          <h1>Counting complaints gets buildings wrong.</h1>
          <div className="hero-stat">
            <div className="big">{pct(traps.stale)}%</div>
            <p>of the buildings that look worst stop looking worst once the record is read with care.</p>
          </div>
          <div className="cta">
            <a className="btn primary" href="#explore">Explore the map</a>
            <a className="btn ghost" href="#traps">See why ↓</a>
          </div>
        </div>
      </section>

      <section id="traps">
        <div className="wrap">
          <div className="reveal">
            <div className="eyebrow">Four traps</div>
            <h2>The "worst 10%" list changes with every reading.</h2>
          </div>
          <div className="traps">
            {TRAPS.map((t) => {
              const v = traps[t.key];
              const out = Math.round(v / 10);
              return (
                <div className="trap reveal" key={t.key}>
                  <div className="n">{pct(v)}%</div>
                  <h3>{t.title}</h3>
                  <div className="list10">{Array.from({ length: 10 }, (_, i) => <i key={i} className={i >= 10 - out ? "out" : ""} />)}</div>
                  <p>{t.text}</p>
                </div>
              );
            })}
          </div>
          <div className="legend10 reveal">
            <span>Stays in the worst 10%</span><span className="out">Drops out under the corrected reading</span>
            <span className="src">{headlines.ranked_building_years.toLocaleString()} building-years, {range}</span>
          </div>
        </div>
      </section>

      <section id="unreported" className="tint">
        <div className="wrap split">
          <div className="reveal">
            <div className="eyebrow">The silent majority</div>
            <h2>Most problems are never reported.</h2>
            <p className="lede">Of renters whose heat broke down, how many called 311?</p>
            <div className="bars">
              {reporting.boroughs.map((b) => (
                <div className="row" key={b.name}>
                  <span>{b.name}</span>
                  <div className="track"><div className="fill" data-w={`${b.pct * 2}%`} /></div>
                  <span className="val">{pct(b.pct)}%</span>
                </div>
              ))}
            </div>
            <p className="src">NYC Housing and Vacancy Survey 2023. Staten Island has too few interviews to show.</p>
          </div>
          <div className="reveal">
            <div className="waffle">{Array.from({ length: 100 }, (_, i) => <i key={i} className={i < called ? "on" : ""} />)}</div>
            <div className="waffle-cap"><b>{called}</b> of every 100 households called</div>
          </div>
        </div>
      </section>

      <section id="explore">
        <div className="wrap">
          <div className="explore-head reveal">
            <div className="eyebrow">Explore</div>
            <h2>Every dot is a building. Its color says whether four readings of its record agree.</h2>
          </div>
          <Explore />
          <p className="caveat">
            Complaints measure reporting, not conditions. Open violations stay open until certified or reinspected.
            Registered names are not owners. {headlines.last_year} records are still settling.
          </p>
        </div>
      </section>

      <section className="behind" id="behind">
        <div className="wrap">
          <div className="reveal">
            <div className="eyebrow">How it's built</div>
            <h2>{Math.round((records.complaint_problems + records.violations) / 1e6)} million records, one building at a time.</h2>
          </div>
          <div className="flow reveal">
            <div className="step"><b>{millions(records.complaint_problems + records.violations)}</b><span>HPD complaint problems &amp; violations</span></div>
            <div className="step"><b>13</b><span>public sources joined by tax lot</span></div>
            <div className="step"><b>Spark</b><span>classify, reconcile, aggregate</span></div>
            <div className="step"><b>{millions(records.gold_rows)}</b><span>building-years analyzed</span></div>
          </div>
          <div className="proof reveal">
            <div><b>{proof.spot_matches} / {proof.spot_checks}</b>spot checks match the live HPD portal</div>
            <div><b>{proof.invariant_errors}</b>failed consistency checks</div>
            <div><b>{buildings.ranked_lots.toLocaleString()}</b>buildings compared in {buildings.year}</div>
          </div>
        </div>
      </section>
      <section id="methods">
        <div className="wrap">
          <div className="reveal">
            <div className="eyebrow">Methods &amp; limitations</div>
            <h2>What a dot can and cannot tell you.</h2>
          </div>
          <div className="methods reveal">
            <div>
              <h3>Method</h3>
              <dl>
                <dt>Unit</dt>
                <dd>One tax lot (BBL) per year, with 3 or more residential units. NYCHA is not compared.</dd>
                <dt>Four readings</dt>
                <dd>Complaints; complaints per 100 units; inspector-confirmed problems per 100 units;
                  open severe violations inspected since {headlines.first_year} per 100 units.</dd>
                <dt>Highest 10%</dt>
                <dd>For each reading, the top 10% of the {buildings.ranked_lots.toLocaleString()} lots compared
                  in {buildings.year}, ties at the cutoff included. A zero never counts.</dd>
                <dt>Color</dt>
                <dd>Consistent: all four readings or none put the lot in the highest 10%. Mixed signals: some do.
                  No record: nothing on file that year.</dd>
              </dl>
            </div>
            <div>
              <h3>Limitations</h3>
              <ul>
                <li><b>A lot is not a building.</b> {pct(buildings.multi_building_pct)}% of lots hold more than one building,
                  and one complex can span several lots.</li>
                <li><b>One address per lot.</b> Another entrance's address may not be found.</li>
                <li><b>{buildings.lots_without_coordinates} lots</b> have no coordinates and are not on the map.</li>
                <li><b>Reporting, not conditions.</b> Most problems are never reported.</li>
                <li><b>{buildings.year} is still settling.</b> Records for the latest year are still being added and closed.</li>
                <li><b>No landlord ranking.</b> Registered names are not owners, and {pct(traps.names)}% of lots
                  miss other lots under the same company because names are spelled differently.</li>
              </ul>
            </div>
          </div>
        </div>
      </section>
      <footer>
        Data: NYC Open Data (HPD complaints, violations and registrations; PLUTO) and the NYC Housing and Vacancy Survey.
        Snapshot {headlines.snapshot}. Map © OpenStreetMap contributors, OpenFreeMap.
      </footer>
    </>
  );
}
