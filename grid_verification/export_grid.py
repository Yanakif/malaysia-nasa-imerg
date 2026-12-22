"""Offline candidate exporter. No network, deployment, provider or production writes."""
import argparse
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import sys

import numpy as np

UTC = timezone.utc
STEP = timedelta(minutes=30)
PATTERN = re.compile(r"3B-HHR-E\.MS\.MRG\.3IMERG\.(\d{8})-S(\d{6})-E(\d{6})\.(\d{4})\.V07C\.RT-H5")
GRID = {"westTenths": 992, "southTenths": 3, "eastTenths": 1208, "northTenths": 77,
        "columns": 216, "rows": 74, "orientation": "south-to-north,west-to-east"}
SCHEMA = "METWARNFLOW_IMERG_GRID_LOCAL_1"
LIMIT = 32 * 1024 * 1024
UNITS = {"mm/hr", "mm/hour", "mm h-1", "mm h^-1", "mm h**-1", "mm/hr."}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def stamp(t):
    return t.isoformat(timespec="seconds").replace("+00:00", "Z")


def slot(name):
    m = PATTERN.fullmatch(name)
    require(m is not None, "Wrong IMERG Early Run filename")
    day, start, end, minute = m.groups()
    t = datetime.strptime(day + start, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
    require(t.minute in (0, 30) and t.second == 0 and
            (t + STEP - timedelta(seconds=1)).strftime("%H%M%S") == end and
            int(minute) == t.hour * 60 + t.minute, "Wrong half-hour filename")
    return t


def text_scalar(x):
    if isinstance(x, np.ndarray):
        require(x.size == 1, "Expected scalar metadata")
        x = x.item()
    if isinstance(x, bytes):
        x = x.decode("ascii")
    require(isinstance(x, str), "Missing text metadata")
    return x.strip()


def header_info(raw, filename):
    header = {}
    for line in text_scalar(raw).split(";"):
        if "=" not in line:
            continue
        k, v = line.strip().split("=", 1)
        require(k not in header, "Duplicate FileHeader field")
        header[k] = v.strip()
    t = slot(filename)
    expected = {"FileName": filename, "AlgorithmID": "3IMERGHH",
                "DOIshortName": "3IMERGHHE_07", "TimeInterval": "HALF_HOUR",
                "ProcessingSystem": "PPS-NRT", "EmptyGranule": "NOT_EMPTY"}
    require(all(header.get(k) == v for k, v in expected.items()), "FileHeader identity mismatch")
    def dt(k):
        return datetime.fromisoformat(header[k].replace("Z", "+00:00"))
    require(dt("StartGranuleDateTime") == t and
            dt("StopGranuleDateTime") == t + STEP - timedelta(milliseconds=1) and
            dt("GenerationDateTime") >= t + STEP, "FileHeader time mismatch")
    require(header.get("ProductVersion") in {"07B", "07C"}, "Unexpected header product version")
    return header["ProductVersion"]


def bounds_check(a, start, count):
    a = np.asarray(a, dtype=np.float64)
    expected = start + np.arange(count + 1, dtype=np.float64) / 10
    require(a.shape == (count, 2) and np.isfinite(a).all() and
            np.allclose(a, np.column_stack((expected[:-1], expected[1:])), rtol=0, atol=0.00005),
            "Not the expected native ascending 0.1-degree grid")
    return a


def extract_array(lon, lat, data, units, fills):
    bounds_check(lon, -180, 3600)
    bounds_check(lat, -90, 1800)
    require(text_scalar(units).lower() in UNITS, "Unexpected precipitation rate units")
    data = np.asarray(data)
    require(data.shape == (1, 3600, 1800) and data.dtype.kind == "f", "Unexpected precipitation shape/type")
    # Input is time, longitude, latitude. Output is latitude, longitude (south first).
    x = GRID["westTenths"] + 1800
    y = GRID["southTenths"] + 900
    raw = np.asarray(data[0, x:x+GRID["columns"], y:y+GRID["rows"]].T, dtype=np.float64)
    valid = np.isfinite(raw) & (raw >= 0)
    for fill in fills:
        if fill is not None:
            for n in np.asarray(fill).reshape(-1):
                valid &= raw != float(n)
    result = np.where(valid, raw * 0.5, -1.0).astype("<f8")
    return result, int(valid.sum())


class H5Reader:
    def __init__(self, path):
        import h5py
        self.file = h5py.File(path, "r")
    def __enter__(self):
        return self
    def __exit__(self, *args):
        self.file.close()
    def array(self, name):
        return self.file[name][:]
    def attr(self, name, key):
        return (self.file[name] if name else self.file).attrs.get(key)


def extract(path, reader=H5Reader):
    t = slot(path.name)
    require(path.is_file() and 8 <= path.stat().st_size <= 256 * 1024 * 1024, "Bad source file size")
    with path.open("rb") as f:
        require(f.read(8) == b"\x89HDF\r\n\x1a\n", "Wrong HDF5 signature")
    with reader(path) as r:
        version = header_info(r.attr(None, "FileHeader"), path.name)
        a, count = extract_array(r.array("Grid/lon_bnds"), r.array("Grid/lat_bnds"),
                                 r.array("Grid/precipitation"), r.attr("Grid/precipitation", "units"),
                                 [r.attr("Grid/precipitation", key) for key in ("_FillValue", "missing_value")])
    raw = a.tobytes()
    with path.open("rb") as f:
        source_hash = hashlib.file_digest(f, "sha256").hexdigest()
    return {"filename": path.name, "startUTC": stamp(t), "endUTC": stamp(t+STEP),
            "headerProductVersion": version, "sourceSHA256": source_hash,
            "gridSHA256": hashlib.sha256(raw).hexdigest(),
            "validCellCount": count, "missingCellCount": a.size-count,
            "rainfallF64LE": base64.b64encode(raw).decode("ascii")}


def build(paths, reader=H5Reader):
    paths = sorted(map(Path, paths), key=lambda p: slot(p.name))
    require(2 <= len(paths) <= 48, "Supply 2 to 48 consecutive original HDF5 files")
    times = [slot(p.name) for p in paths]
    require(all(b-a == STEP for a,b in zip(times,times[1:])), "Duplicate or missing half-hour interval")
    frames = [extract(p, reader) for p in paths]
    return {"schema": SCHEMA, "localOnly": True, "publicationAllowed": False,
            "product": "NASA IMERG Early Run", "versionVerification": "PENDING_NASA_PPS_CONFIRMATION",
            "unit": "mm per 30 minutes", "encoding": "float64-le-base64; missing=-1",
            "grid": GRID, "frameCount": len(frames), "windowStartUTC": frames[0]["startUTC"],
            "windowEndUTC": frames[-1]["endUTC"], "frames": frames}


