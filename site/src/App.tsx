import { useEffect, useState } from "react";
import Story from "./story/Story";
import BuildingPage from "./pages/BuildingPage";

// Hash routes: the story at #/ (and its #section anchors), the full record at #/building/<bbl>.
function useHash(): string {
  const [hash, setHash] = useState(window.location.hash);
  useEffect(() => {
    const onChange = () => setHash(window.location.hash);
    window.addEventListener("hashchange", onChange);
    return () => window.removeEventListener("hashchange", onChange);
  }, []);
  return hash.replace(/^#/, "");
}

export default function App() {
  const building = useHash().match(/^\/building\/(\d{10})$/);

  return (
    <>
      <header className="bar">
        <a className="logo" href="#/">Evidence Card <span>NYC</span></a>
        <nav>
          <a href="#traps">The traps</a>
          <a href="#unreported">Unreported</a>
          <a href="#explore">Explore</a>
          <a href="#behind">How it's built</a>
          <a href="#methods">Methods</a>
        </nav>
      </header>
      {building ? <main className="record"><BuildingPage bbl={building[1]} /></main> : <Story />}
    </>
  );
}
