"""South Sudan county (Admin 2) population from WorldPop R2025A constrained 100m rasters, 2025-2026.

Run from anywhere:  python data/download/download_worldpop_population.py [--overwrite]
"""
import json
import sys
import urllib.request
from pathlib import Path

try:
    import geopandas as gpd
    import pandas as pd
    import rasterio
    from exactextract import exact_extract
except ImportError as e:
    sys.exit(f"Missing dependency '{e.name}'. Install with: pip install geopandas rasterio pandas exactextract")

ROOT = Path(__file__).resolve().parents[1] / "i_p_f_w"

ROOT_1 = Path(__file__).resolve().parents[1]
RASTER_DIR = ROOT_1 / "downloads" / "worldpop_rasters"
GEOJSON = ROOT / "data" / "achieved" / "adminstrative boundaries" / "ssd_admin2" / "ssd_admin2.geojson"
OUT_DIR = ROOT / "data" / "landing" / "population" / "world_pop_data"
CSV = OUT_DIR / "south_sudan_county_population_2025_2026.csv"
YML = CSV.with_suffix(".yml")
ALIAS = "G2_CN_POP_R25A_100m"  # R2025A constrained 100m total population (not age/sex)
API = f"https://hub.worldpop.org/rest/data/pop/{ALIAS}?iso3=SSD"
DATASETS = {
    2025: "https://data.worldpop.org/GIS/Population/Global_2015_2030/R2025A/2025/SSD/v1/100m/constrained/ssd_pop_2025_CN_100m_R2025A_v1.tif",
    2026: "https://data.worldpop.org/GIS/Population/Global_2015_2030/R2025A/2026/SSD/v1/100m/constrained/ssd_pop_2026_CN_100m_R2025A_v1.tif",
}
YEARS = list(DATASETS)

if (CSV.exists() or YML.exists()) and "--overwrite" not in sys.argv:
    sys.exit(f"Output already exists in {OUT_DIR}. Re-run with --overwrite to replace it.")

results = []  # (check, status, detail)


def check(name, ok, detail="", warn_only=False):
    results.append((name, "PASS" if ok else ("WARN" if warn_only else "FAIL"), detail))


# 1. Catalogue lookup and download
try:
    with urllib.request.urlopen(API, timeout=60) as r:
        catalogue = json.load(r)["data"]
except Exception as e:
    sys.exit(f"Could not query WorldPop catalogue {API}: {e}")

records, paths = {}, {}
RASTER_DIR.mkdir(parents=True, exist_ok=True)
for y in YEARS:
    rec = next((d for d in catalogue if str(d.get("popyear")) == str(y)), None)
    if rec is None:
        sys.exit(f"No {y} record in catalogue alias {ALIAS} for SSD.")
    missing = [k for k in ("id", "organisation", "files") if not rec.get(k)]
    if missing:
        sys.exit(f"Catalogue record for {y} lacks {missing}. Keys present: {sorted(rec)}")
    url = DATASETS[y]
    if url.rsplit("/", 1)[1] not in [f.rsplit("/", 1)[1] for f in rec["files"]]:
        sys.exit(f"{url} is not listed in catalogue record {rec['id']}: {rec['files']}")
    records[y], paths[y] = rec, RASTER_DIR / url.rsplit("/", 1)[1]
    if paths[y].exists():
        status = "already present"
    else:
        tmp = paths[y].with_suffix(".part")
        try:
            urllib.request.urlretrieve(url, tmp)
            tmp.rename(paths[y])
            status = "downloaded"
        except Exception as e:
            tmp.unlink(missing_ok=True)
            sys.exit(f"Download failed for {url}: {e}")
    print(f"[download] {y}: {status} -> {paths[y].relative_to(ROOT_1)}")

# 2. Admin 2 boundaries
try:
    gdf = gpd.read_file(GEOJSON)
except Exception as e:
    sys.exit(f"Cannot read {GEOJSON}: {e}")
if gdf.crs is None:
    sys.exit("Admin 2 GeoJSON has no CRS.")
norm = {c: c.lower().replace("_", "") for c in gdf.columns}
pcode = next((c for c, n in norm.items() if n in ("adm2pcode", "admin2pcode")), None)
name = next((c for c, n in norm.items() if n in ("adm2en", "adm2name", "admin2name", "admin2nameen")), None)
if not pcode or not name:
    sys.exit(f"Could not find Admin 2 P-code / name columns. Columns: {list(gdf.columns)}")
gdf = gdf[[pcode, name, "geometry"]].rename(columns={pcode: "admin2_pcode", name: "admin2_name"})
n_bad = int((gdf.geometry.isna() | gdf.geometry.is_empty | ~gdf.geometry.is_valid).sum())
if n_bad:
    gdf["geometry"] = gdf.geometry.make_valid()  # in memory only; source file untouched
check("Admin 2 geometries valid", n_bad == 0, f"{n_bad} repaired in memory" if n_bad else f"{len(gdf)} counties", warn_only=True)
check("Admin 2 P-codes unique", gdf.admin2_pcode.is_unique and gdf.admin2_pcode.notna().all())

# 3. Raster checks and aggregation
frames, raster_totals = [], {}
for y in YEARS:
    with rasterio.open(paths[y]) as src:
        check(f"{y} raster: single population band", src.count == 1 and "float" in src.dtypes[0], f"count={src.count}, dtype={src.dtypes[0]}")
        check(f"{y} raster: NoData defined", src.nodata is not None, f"nodata={src.nodata}")
        print(f"[raster] {y}: CRS={src.crs}, res={src.res}, bounds={tuple(round(b, 4) for b in src.bounds)}, nodata={src.nodata}")
        g = gdf.to_crs(src.crs)
        raster_totals[y] = sum(
            float(src.read(1, window=w, masked=True).filled(0).sum(dtype="float64"))
            for _, w in src.block_windows(1)
        )
    # exactextract weights each cell by its covered fraction and skips NoData cells
    res = exact_extract(str(paths[y]), g, "sum", include_cols=["admin2_pcode", "admin2_name"], output="pandas")
    res = res.rename(columns={"sum": "population"})
    res.insert(2, "year", y)
    frames.append(res)

out = pd.concat(frames, ignore_index=True)
out["population"] = out["population"].round(2)

# 4. Output validation
n_exp = len(gdf)
check("All counties present each year", all(set(f.admin2_pcode) == set(gdf.admin2_pcode) for f in frames), f"{n_exp} expected")
check("No duplicate county-year records", not out.duplicated(["admin2_pcode", "year"]).any())
check("No missing/negative population", out.population.notna().all() and (out.population >= 0).all())
for y in YEARS:
    s, t = out.loc[out.year == y, "population"].sum(), raster_totals[y]
    check(f"{y} county sum vs raster total", 0.98 <= s / t <= 1.001,
          f"{s:,.0f} vs {t:,.0f} ({s / t:.2%}; shortfall = population outside polygons)", warn_only=s / t <= 1.001)

# 5. Report
print("\n=== Execution report ===")
print(f"Counties processed: {n_exp} per year")
for y in YEARS:
    print(f"Population {y}: {out.loc[out.year == y, 'population'].sum():,.0f}  (raster total {raster_totals[y]:,.0f})")
for n, s, d in results:
    print(f"[{s}] {n}" + (f": {d}" if d else ""))
if any(s == "FAIL" for _, s, _ in results):
    sys.exit("Validation failed - outputs not written.")

OUT_DIR.mkdir(parents=True, exist_ok=True)
out.sort_values(["year", "admin2_pcode"]).to_csv(CSV, index=False)
ids = ", ".join(f"{y}={records[y]['id']}" for y in YEARS)
contributor = "; ".join(sorted({records[y]["organisation"] for y in YEARS}))
q = json.dumps
YML.write_text(
    "source:\n"
    f"  resource_id: {q(f'{ALIAS} (SSD; catalogue ids {ids})')}\n"
    f"  contributor: {q(contributor)}\n"
    f"  time_period_begin: {q(f'{YEARS[0]}-01-01')}\n"
    f"  time_period_end: {q(f'{YEARS[-1]}-12-31')}\n",
    encoding="utf-8",
)
print(f"\nSaved {CSV.relative_to(ROOT)}\nSaved {YML.relative_to(ROOT)}")