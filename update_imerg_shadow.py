"""Manual shadow run; never updates the Wix-facing production JSON or Git."""
from datetime import datetime, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urljoin, urlsplit

from imerg_interval_core import (
    PATTERN, require, slot, select_window, digest, reuse_window, snapshot, atomic_json
)

CACHE = Path("IMERG_Interval_Cache_Shadow.json")
OUTPUT = Path("IMERG_District_Rainfall_Shadow.json")


def discover(legacy, now):
    urls = {}
    for offset in range(2):
        index = now.year * 12 + now.month - 1 - offset
        month = f"{index // 12:04d}{index % 12 + 1:02d}"
        archive = urljoin(legacy.ARCHIVE_BASE, month + "/")
        response = legacy.session.get(archive, timeout=120)
        if response.status_code == 404:
            continue
        response.raise_for_status()
        parser = legacy.ArchiveParser()
        parser.feed(response.text)
        base = urlsplit(archive)
        for link in parser.links:
            url = urlsplit(urljoin(archive, link))
            name = url.path.rsplit("/", 1)[-1]
            if not PATTERN.fullmatch(name):
                continue
            require(url.scheme == "https" and url.netloc == base.netloc and url.path == base.path + name and not url.query and not url.fragment, "Unexpected archive link")
            require(slot(name).strftime("%Y%m") == month, "Archive month mismatch")
            urls[name] = url.geturl()
    names = select_window(urls, now)
    return names, urls


def compute_provider(legacy, districts, urls):
    """Reuse legacy geometry; validate each new HDF5 grid and rainfall units."""
    np, pd, h5py = legacy.np, legacy.pd, legacy.h5py
    weights = None

    def compute(name):
        nonlocal weights
        with TemporaryDirectory(prefix="imerg-shadow-") as tmp:
            filepath = Path(tmp) / name
            print("Retrieving missing interval:", name, flush=True)
            with legacy.session.get(urls[name], stream=True, timeout=300) as response:
                response.raise_for_status()
                with filepath.open("wb") as f:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            f.write(chunk)
            with filepath.open("rb") as f:
                require(f.read(8) == b"\x89HDF\r\n\x1a\n", "Invalid HDF5 signature")
            with h5py.File(filepath, "r") as f:
                lon, lat = [np.asarray(f["Grid/" + x][:], dtype="<f8") for x in ("lon_bnds", "lat_bnds")]
                require(all(a.ndim == 2 and a.shape[1] == 2 and np.isfinite(a).all() and np.all(a[:,1] > a[:,0]) for a in (lon, lat)), "Invalid grid bounds")
                grid = digest({"lon": lon.tolist(), "lat": lat.tolist()})
                ds = f["Grid/precipitation"]
                require(ds.shape == (1, len(lon), len(lat)), "Unexpected rainfall grid shape")
                units = ds.attrs.get("units", "")
                if isinstance(units, np.ndarray) and units.size == 1:
                    units = units.item()
                if isinstance(units, bytes):
                    units = units.decode("ascii")
                require(isinstance(units, str) and units.strip().lower() in {"mm/hr", "mm/hour", "mm h-1", "mm h^-1", "mm h**-1", "mm/hr."}, "Unrecognized precipitation units")
                raw = ds[0, :, :]
                if weights is None:
                    intersections, total_area, _ = legacy.build_intersections(filepath, districts)
                    weights = (grid, intersections, total_area)
                expected_grid, intersections, total_area = weights
                require(expected_grid == grid, "Changed grid bounds")
                ix, iy = intersections["ix"].to_numpy(), intersections["iy"].to_numpy()
                areas = intersections["overlap_area_m2"].to_numpy()
                rates = raw[ix, iy]
                valid = np.isfinite(rates) & (rates >= 0)
                for key in ("_FillValue", "missing_value"):
                    if key in ds.attrs:
                        for fill in np.asarray(ds.attrs[key]).reshape(-1):
                            valid &= rates != fill
                table = pd.DataFrame({"id": intersections["district_id"].to_numpy()[valid],
                                      "weighted_mm": rates[valid] * 0.5 * areas[valid],
                                      "area": areas[valid]})
                grouped = table.groupby("id").sum()
                values = {}
                for i, area in total_area.items():
                    require(i in grouped.index and float(area) > 0, "Missing district rainfall")
                    row = grouped.loc[i]
                    require(float(row["area"]) > 0, "Missing covered area")
                    values[i] = [float(row["weighted_mm"] / row["area"]), float(row["area"] / area)]
                return {"filename": name, "start": slot(name).isoformat(), "grid": grid, "districts": values}
    return compute


def main():
    # Import the user's existing script without calling its main().
    import update_imerg as legacy
    now = datetime.now(timezone.utc)
    names, urls = discover(legacy, now)
    districts = legacy.load_districts()
    ids = sorted(districts["district_id"].tolist())
    # Geometry fingerprint includes exact repaired boundaries and IDs.
    boundary = digest(sorted((row.district_id, row.geometry.normalize().wkb_hex) for row in districts.itertuples()))
    previous = json.loads(CACHE.read_text(encoding="utf-8")) if CACHE.exists() else None
    state, reused = reuse_window(names, ids, boundary, previous, compute_provider(legacy, districts, urls))
    result = snapshot(state, datetime.now(timezone.utc))
    # No output is written until all 48 intervals and all 160 districts pass.
    atomic_json(CACHE, state)
    atomic_json(OUTPUT, result)
    print(json.dumps({"status": "NASA_SHADOW_VALIDATED", "districts": len(result["districts"]),
                      "measurementEndUTC": result["timestamp_end_utc"], "ageHours": result["measurement_age_hours"],
                      "newIntervals": 48 - reused, "reusedIntervals": reused,
                      "shadowOnly": True, "productionJSONModified": False, "publicationAllowed": False}))


if __name__ == "__main__":
    main()
