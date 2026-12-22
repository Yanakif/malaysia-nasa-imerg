"""Exact reviewed district provider method with optional grid observer."""
from pathlib import Path
from tempfile import TemporaryDirectory
from imerg_interval_core import require, slot, digest

def compute_provider(legacy, districts, urls, grid_observer=None):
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
                record = {"filename": name, "start": slot(name).isoformat(), "grid": grid, "districts": values}
                if grid_observer is not None:
                    grid_observer(filepath, f, lon, lat, raw, units, record)
                return record
    return compute

