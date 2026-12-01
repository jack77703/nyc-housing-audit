// Caveats required by docs/data_dictionary.md and the README "Known limitations".
export default function Caveats() {
  return (
    <aside className="caveats">
      <strong>Read these numbers with care</strong>
      <ul>
        <li>Complaints measure reporting, not conditions. A low count does not mean there are no problems.</li>
        <li>Most inspections follow a complaint, so violations are not an independent check.</li>
        <li>Open violations stay open until certified or reinspected; they do not prove a condition exists today.</li>
        <li>Registered contacts are not owners. Buildings under the same name are not proven to share an owner.</li>
        <li>The latest year is still settling and can change after the data snapshot.</li>
      </ul>
    </aside>
  );
}
