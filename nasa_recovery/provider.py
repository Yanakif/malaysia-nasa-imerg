"""Bounded NASA-only retrieval. District arithmetic copied from reviewed provider."""
from pathlib import Path
from tempfile import TemporaryDirectory
from contextlib import contextmanager, ExitStack
import time
from imerg_interval_core import require, slot, digest

MAX_ATTEMPTS = 3
MAX_REQUESTS = 18
MAX_BYTES = 256 * 1024 * 1024
MAX_REQUEST_PHASE_SECONDS = 40 * 60
DELAYS = (10, 30)

class RecoveryStop(RuntimeError):
    """Provider or retry budget stopped; no fabricated interval."""

class RetryableIntegrity(Exception):
    pass

class RequestBudget:
    def __init__(self,clock=time.monotonic):
        self.used = 0
        self.clock = clock
        self.deadline = clock()+MAX_REQUEST_PHASE_SECONDS
    def charge(self):
        if self.clock()>=self.deadline:
            raise RecoveryStop("REQUEST_PHASE_TIME_BUDGET_EXHAUSTED")
        if self.used >= MAX_REQUESTS:
            raise RecoveryStop("REQUEST_BUDGET_EXHAUSTED")
        self.used += 1

def download(legacy, url, path, monotonic):
    try:
        import requests
        transport = (OSError, requests.exceptions.ConnectionError,
                     requests.exceptions.Timeout, requests.exceptions.ChunkedEncodingError)
    except ImportError:
        transport = (OSError,)
    try:
        with legacy.session.get(url, stream=True, timeout=(15,45),
                                allow_redirects=False, headers={"Accept-Encoding":"identity"}) as response:
            status = response.status_code
            if status != 200:
                if status in (500,502,503,504) and not response.headers.get("Retry-After"):
                    raise RetryableIntegrity("TRANSIENT_HTTP")
                raise RecoveryStop("NASA_HTTP_" + str(status))
            declared = response.headers.get("Content-Length")
            encoding = response.headers.get("Content-Encoding","identity").lower()
            if encoding not in ("identity",""):
                raise RecoveryStop("UNEXPECTED_HTTP_ENCODING")
            if declared is not None:
                if not declared.isdigit() or not (8 <= int(declared) <= MAX_BYTES):
                    raise RecoveryStop("INVALID_CONTENT_LENGTH")
                declared = int(declared)
            count = 0
            deadline = monotonic() + 300
            with path.open("wb") as out:
                for chunk in response.iter_content(chunk_size=1024*1024):
                    if monotonic() > deadline:
                        raise RetryableIntegrity("DOWNLOAD_TIME_LIMIT")
                    if chunk:
                        count += len(chunk)
                        if count > MAX_BYTES:
                            raise RecoveryStop("DOWNLOAD_SIZE_LIMIT")
                        out.write(chunk)
            if declared is not None and count != declared:
                raise RetryableIntegrity("INCOMPLETE_DOWNLOAD")
    except transport as exc:
        raise RetryableIntegrity("DOWNLOAD_IO") from exc
    with path.open("rb") as f:
        if f.read(8) != b"\x89HDF\r\n\x1a\n":
            raise RetryableIntegrity("INVALID_HDF5_SIGNATURE")

@contextmanager
def opened_interval(legacy, urls, name, budget, sleep, monotonic):
    np, h5py = legacy.np, legacy.h5py
    for attempt in range(MAX_ATTEMPTS):
        budget.charge()
        print(f"NASA recovery interval {name}: attempt {attempt+1}/{MAX_ATTEMPTS}", flush=True)
        stack = ExitStack()
        try:
            path = Path(stack.enter_context(TemporaryDirectory(prefix="imerg-recovery-"))) / name
            download(legacy, urls[name], path, monotonic)
            try:
                f = stack.enter_context(h5py.File(path, "r"))
                lon, lat = [np.asarray(f["Grid/" + x][:], dtype="<f8") for x in ("lon_bnds","lat_bnds")]
                require(all(a.ndim == 2 and a.shape[1] == 2 and np.isfinite(a).all() and np.all(a[:,1] > a[:,0]) for a in (lon,lat)), "Invalid grid bounds")
                ds = f["Grid/precipitation"]
                require(ds.shape == (1,len(lon),len(lat)), "Unexpected rainfall grid shape")
                units = ds.attrs.get("units","")
                if isinstance(units,np.ndarray) and units.size == 1:
                    units = units.item()
                if isinstance(units,bytes):
                    units = units.decode("ascii")
                require(isinstance(units,str) and units.strip().lower() in {"mm/hr","mm/hour","mm h-1","mm h^-1","mm h**-1","mm/hr."}, "Unrecognized precipitation units")
                raw = ds[0,:,:]
                fills = {k:ds.attrs[k] for k in ("_FillValue","missing_value") if k in ds.attrs}
            except KeyError as exc:
                # Missing dataset is a schema failure, not an integrity retry.
                if "bad object header" not in str(exc).lower():
                    raise
                raise RetryableIntegrity("HDF5_OBJECT_HEADER") from exc
            except (OSError, RuntimeError) as exc:
                raise RetryableIntegrity("HDF5_READ_IO") from exc
        except RetryableIntegrity as exc:
            stack.close()
            print("NASA recovery retry reason:", str(exc), flush=True)
            if attempt+1 == MAX_ATTEMPTS:
                raise RecoveryStop("INTERVAL_RETRY_EXHAUSTED") from None
            sleep(DELAYS[attempt])
            continue
        except BaseException:
            stack.close()
            raise
        # No retry after yielding: geometry, semantic validation and observer run once.
        with stack:
            yield path, f, lon, lat, raw, units, fills
        return

def compute_provider(legacy,districts,urls,grid_observer=None,*,budget=None,sleep=time.sleep,monotonic=time.monotonic):
    np,pd = legacy.np,legacy.pd
    weights = None
    budget = budget if budget is not None else RequestBudget()
    def compute(name):
        nonlocal weights
        with opened_interval(legacy,urls,name,budget,sleep,monotonic) as (filepath,f,lon,lat,raw,units,fills):
            grid = digest({"lon":lon.tolist(),"lat":lat.tolist()})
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
                if key in fills:
                    for fill in np.asarray(fills[key]).reshape(-1):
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

