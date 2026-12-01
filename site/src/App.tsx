import { useEffect, useState } from "react";
import SearchPage from "./pages/SearchPage";
import BuildingPage from "./pages/BuildingPage";
import AreasPage from "./pages/AreasPage";
import AboutPage from "./pages/AboutPage";

// Hash routes: #/ search, #/building/<bbl>, #/areas, #/about. Works on static hosting.
function useHash(): string {
  const [hash, setHash] = useState(window.location.hash);
  useEffect(() => {
    const onChange = () => setHash(window.location.hash);
    window.addEventListener("hashchange", onChange);
    return () => window.removeEventListener("hashchange", onChange);
  }, []);
  return hash.replace(/^#/, "") || "/";
}

export default function App() {
  const path = useHash();
  const building = path.match(/^\/building\/(\d{10})$/);

  let page;
  if (building) page = <BuildingPage bbl={building[1]} />;
  else if (path === "/areas") page = <AreasPage />;
  else if (path === "/about") page = <AboutPage />;
  else page = <SearchPage />;

  return (
    <>
      <header>
        <a className="brand" href="#/">NYC Rental Evidence Card</a>
        <nav>
          <a href="#/">Search</a>
          <a href="#/areas">Areas</a>
          <a href="#/about">About the data</a>
        </nav>
      </header>
      <main>{page}</main>
    </>
  );
}
