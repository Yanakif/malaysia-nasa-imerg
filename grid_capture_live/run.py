"""Explicitly gated collection sidecar. Existing district preparation remains authoritative.
This module never pushes Git, issues warnings, or initiates a second provider download.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta,timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile

from imerg_incremental_live import (
    validate_previous, prepare, MAX_AGE, MODE, read_json,
)
from imerg_interval_core import N, STEP, atomic_json, digest, require, slot, utc
from imerg_persistent_shadow import advance_budget
from update_imerg_shadow import discover, compute_provider as original_provider
from .provider import compute_provider as observed_provider
from .grid_capture import CaptureSession
from .retained_grid import validate_cache, prepare_optional_grid

PRODUCTION_NAME="IMERG_Latest_District_Warnings (1).json"
CACHE_NAME="IMERG_Interval_Cache_Live.json"
GRID_NAME="IMERG_Native_Grid_Capture_Live.json"
MAX_GRID_BYTES=10*1024*1024
ENABLE_VALUE="LIVE_CAPTURE"
SOURCE_NAMES={"update_imerg.py","update_imerg_shadow.py","imerg_interval_core.py",
              "imerg_incremental_live.py","imerg_persistent_shadow.py"}

@dataclass(frozen=True)
class Inputs:
    production: dict
    district: dict
    production_token: str
    district_token: str
    grid_token: str | None
    previous_grid: dict | None
    grid_available: bool

def file_token(p):
    if not p.exists():
        return None
    require(p.is_file() and not p.is_symlink(),"Unexpected protected path")
    with p.open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()

def source_guard(root):
    expected=read_json(Path(__file__).with_name("expected_sources.json"))
    require(set(expected)==SOURCE_NAMES,"Unexpected reviewed source set")
    for name,sha in expected.items():
        require(file_token(root/name)==sha,"Reviewed source changed: "+name)

def read_bounded(path,cap):
    require(path.is_file() and not path.is_symlink() and path.stat().st_size<=cap,"Missing or oversized protected JSON")
    with path.open("rb") as f:
        data=f.read(cap+1)
    require(len(data)<=cap,"Protected JSON exceeds size cap")
    return json.loads(data.decode("utf-8-sig")),hashlib.sha256(data).hexdigest()

def load_inputs(root,now):
    p,pt=read_bounded(root/PRODUCTION_NAME,4*1024*1024)
    d,dt=read_bounded(root/CACHE_NAME,4*1024*1024)
    # The verified live pair is mandatory; never reconstruct a lost live cache.
    validate_previous(p,d,True,now)
    path=root/GRID_NAME
    gt=file_token(path)
    old=None;available=True
    if gt is not None:
        try:
            old,read_token=read_bounded(path,MAX_GRID_BYTES)
            require(read_token==gt,"Grid sidecar changed while reading")
            validate_cache(old,d)
        except Exception:
            # A missing, corrupt, unpaired or oversized prior grid never blocks district computation.
            old=None;available=False
    return Inputs(p,d,pt,dt,gt,old,available)

def prepare_cycle(inp,names,ids,boundary,compute_factory,now,finished_at):
    capture=CaptureSession()
    # Exactly one existing prepare() call; the same bounded new-interval computation.
    compute=compute_factory(capture.observe if inp.grid_available else None)
    result,district,report=prepare(inp.production,inp.district,True,names,ids,boundary,compute,now,finished_at)
    # Use the validated district generation timestamp to anchor the grid.
    finished=utc(result["generated_at_utc"])
    if not inp.grid_available:
        grid=None
        grid_report={"status":"GRID_PRIOR_CACHE_REVIEW_REQUIRED","publicationAllowed":False}
    else:
        grid,grid_report=prepare_optional_grid(inp.previous_grid,inp.district,district,capture,finished)
    return result,district,report,grid,grid_report

def protected_unchanged(root,inp):
    require(file_token(root/PRODUCTION_NAME)==inp.production_token and
            file_token(root/CACHE_NAME)==inp.district_token and
            file_token(root/GRID_NAME)==inp.grid_token,"Protected input changed during computation")

def write_grid(path,grid,district):
    # Write and read back the temporary file before atomic replacement.
    # Failure before replace preserves the old grid byte-for-byte.
    validate_cache(grid,district)
    encoded=json.dumps(grid,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode()
    require(len(encoded)<=MAX_GRID_BYTES,"Grid candidate too large")
    tmp=None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:
            tmp=Path(f.name);f.write(encoded);f.flush();os.fsync(f.fileno())
        saved,_=read_bounded(tmp,MAX_GRID_BYTES)
        require(saved==grid,"Grid temporary readback differs")
        validate_cache(saved,district)
        os.replace(tmp,path)
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)

def apply_prepared(root,inp,result,district,report,grid,grid_report,now):
    protected_unchanged(root,inp)
    validate_previous(result,district,True,now)
    require(timedelta(0)<=now-utc(result["timestamp_end_utc"])<=MAX_AGE,"Prepared measurement no longer eligible")
    # An unchanged measurement must never create a Git commit or replace a sidecar.
    if not report["newSnapshotRequired"]:
        require(district==inp.district,"Unchanged cycle differs")
        return {"productionFilesPrepared":False,"gridFilePrepared":False,**grid_report}
    wrote_grid=False
    if grid is not None:
        try:
            write_grid(root/GRID_NAME,grid,district)
            wrote_grid=True
        except Exception:
            # Only downgrade to district-only if the previous sidecar remains exactly intact.
            require(file_token(root/GRID_NAME)==inp.grid_token,"Uncertain grid write; do not push")
            grid_report={"status":"GRID_WRITE_REVIEW_REQUIRED","publicationAllowed":False}
    # Original paired output preparation; any failure propagates and the job cannot push.
    atomic_json(root/CACHE_NAME,district)
    atomic_json(root/PRODUCTION_NAME,result)
    verified_p,_=read_bounded(root/PRODUCTION_NAME,4*1024*1024)
    verified_d,_=read_bounded(root/CACHE_NAME,4*1024*1024)
    require(verified_p==result and verified_d==district,"District file readback differs")
    validate_previous(verified_p,verified_d,True,now)
    if wrote_grid:
        g,_=read_bounded(root/GRID_NAME,MAX_GRID_BYTES)
        require(g==grid,"Grid final readback differs")
        validate_cache(g,verified_d)
    else:
        require(file_token(root/GRID_NAME)==inp.grid_token,"Grid changed without validation")
    return {"productionFilesPrepared":True,"gridFilePrepared":wrote_grid,**grid_report}

def main():
    # Missing / unknown mode never enters the collector. The workflow invokes the
    # existing district-only script when mode is not explicitly live.
    require(sys.argv[1:]==["apply"] and os.environ.get("NASA_GRID_CAPTURE_MODE")==ENABLE_VALUE,
            "Grid collection not authorized")
    root=Path.cwd()
    source_guard(root)
    now=datetime.now(timezone.utc)
    inp=load_inputs(root,now)
    # Original NASA discovery, retrieval budget, and input freshness guards.
    import update_imerg as legacy
    names,urls=discover(legacy,now)
    missing=advance_budget(names,inp.district)
    end=slot(names[-1])+STEP
    require(end>=utc(inp.production["timestamp_end_utc"]) and timedelta(0)<=now-end<=MAX_AGE,
            "No eligible non-regressing measurement")
    print(json.dumps({"plannedNewIntervals":missing,"plannedReusedIntervals":N-missing,
                      "gridPriorEligible":inp.grid_available}),flush=True)
    districts=legacy.load_districts()
    ids=sorted(districts["district_id"].tolist())
    boundary=digest(sorted((row.district_id,row.geometry.normalize().wkb_hex) for row in districts.itertuples()))
    def factory(observer):
        if observer is None:
            return original_provider(legacy,districts,urls)
        return observed_provider(legacy,districts,urls,observer)
    result,district,report,grid,grid_report=prepare_cycle(inp,names,ids,boundary,factory,now,
                                                        lambda:datetime.now(timezone.utc))
    output=apply_prepared(root,inp,result,district,report,grid,grid_report,datetime.now(timezone.utc))
    print(json.dumps({"service":"NASA_GRID_CAPTURE_LIVE","version":"1.0.0","districtCycleValidated":True,
                      "newIntervals":report["newIntervals"],"reusedIntervals":report["reusedIntervals"],
                      "measurementEndUTC":report["measurementEndUTC"],"extraGridProviderRequests":0,
                      "gitPushPerformed":False,"officialWarningPublicationAllowed":False,**output},indent=2),flush=True)

if __name__=="__main__":
    main()
