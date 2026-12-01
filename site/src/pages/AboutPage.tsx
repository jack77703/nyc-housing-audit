import Caveats from "../Caveats";
import { SNAPSHOT } from "../db";

export default function AboutPage() {
  return (
    <section>
      <h1>About the data</h1>
      <p>
        Figures come from NYC HPD housing maintenance complaints and violations, 2020 to 2025, per tax lot (BBL)
        and year, divided by the lot's residential units in that year's PLUTO release. Data snapshot: {SNAPSHOT}.
      </p>
      <p>
        Definitions, sources and limitations are in the project's <code>docs/data_dictionary.md</code> and{" "}
        <code>reports/analysis_{SNAPSHOT}.md</code>.
      </p>
      <Caveats />
    </section>
  );
}
