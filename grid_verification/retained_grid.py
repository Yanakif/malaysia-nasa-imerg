"""Stage 6B local-only paired grid retention. No provider or file write functions."""
import base64
import binascii
import copy
import hashlib
import math
import re
import struct
from datetime import timedelta

from imerg_interval_core import N, STEP, digest, make_state, require, slot, utc
from imerg_persistent_shadow import advance_budget

GRID = {"westTenths": 992, "southTenths": 3, "eastTenths": 1208, "northTenths": 77,
        "columns": 216, "rows": 74, "orientation": "south-to-north,west-to-east"}
CELLS=GRID["columns"]*GRID["rows"]
BYTES=CELLS*8
MAX_NEW=12
MAX_AGE=timedelta(hours=6)
SCHEMA="METWARNFLOW_IMERG_RETAINED_GRID_LOCAL_1"
HEX=re.compile(r"[a-f0-9]{64}")
FRAME_KEYS={"filename","startUTC","endUTC","headerProductVersion","sourceSHA256","gridSHA256",
            "validCellCount","missingCellCount","rainfallF64LE","nativeGridFingerprint","districtRecordSHA256"}

def stamp(t):
    return t.isoformat(timespec="seconds").replace("+00:00","Z")

def sha(x):
    return type(x) is str and HEX.fullmatch(x) is not None

def validated_district(state):
    require(type(state) is dict and set(state)=={"body","sha256"}, "Bad district cache")
    b=state["body"]
    require(sha(state["sha256"]) and state["sha256"]==digest(b), "District cache checksum mismatch")
    require(state==make_state(b["intervals"],b["ids"],b["boundary"]), "District cache identity failed")
    return b

def validate_frame(f,record):
    require(type(f) is dict and set(f)==FRAME_KEYS,"Unexpected frame fields")
    t=slot(record["filename"])
    require(f["filename"]==record["filename"] and f["startUTC"]==stamp(t) and
            f["endUTC"]==stamp(t+STEP),"Frame interval mismatch")
    require(f["headerProductVersion"] in {"07B","07C"} and
            sha(f["sourceSHA256"]) and sha(f["gridSHA256"]),"Bad frame metadata")
    require(f["nativeGridFingerprint"]==record["grid"] and
            f["districtRecordSHA256"]==digest(record),"Grid/district provenance changed")
    raw64=f["rainfallF64LE"]
    require(type(raw64) is str and len(raw64)==4*((BYTES+2)//3), "Unexpected frame size")
    try:
        raw=base64.b64decode(raw64,validate=True)
    except (ValueError,binascii.Error) as e:
        raise ValueError("Malformed frame encoding") from e
    require(len(raw)==BYTES and base64.b64encode(raw).decode("ascii")==raw64 and
            hashlib.sha256(raw).hexdigest()==f["gridSHA256"],"Frame checksum mismatch")
    valid=0
    for (n,) in struct.iter_unpack("<d",raw):
        require(n==-1 or math.isfinite(n) and n>=0,"Bad rainfall cell")
        valid+=n>=0
    require(type(f["validCellCount"]) is int and type(f["missingCellCount"]) is int and
            valid>0 and f["validCellCount"]==valid and f["missingCellCount"]==CELLS-valid,
            "Invalid frame coverage")
    return f

def cache_body(district,frames):
    rows=district["body"]["intervals"]
    return {"schema":SCHEMA,"localOnly":True,"publicationAllowed":False,
            "product":"NASA IMERG Early Run","versionVerification":"PENDING_NASA_PPS_CONFIRMATION",
            "unit":"mm per 30 minutes","encoding":"float64-le-base64; missing=-1",
            "grid":copy.deepcopy(GRID),"districtCacheSHA256":district["sha256"],
            "measurementEndUTC":stamp(slot(rows[-1]["filename"])+STEP),
            "frameCount":len(frames),"requiredFrameCount":48,
            "status":"GRID_HISTORY_COMPLETE_LOCAL" if len(frames)==N else "GRID_HISTORY_WARMING_UP_LOCAL",
            "windowStartUTC":frames[0]["startUTC"] if frames else None,
            "frames":frames}

def make_cache(district,frames):
    b=cache_body(district,frames)
    return {"body":b,"sha256":digest(b)}

def validate_cache(cache,district):
    rows=validated_district(district)["intervals"]
    require(type(cache) is dict and set(cache)=={"body","sha256"} and
            type(cache["body"]) is dict,"Bad grid cache wrapper")
    b=cache["body"]
    require(sha(cache["sha256"]) and cache["sha256"]==digest(b),"Grid cache checksum mismatch")
    frames=b["frames"]
    require(type(frames) is list and len(frames)<=N,"Invalid retained frame count")
    require(cache==make_cache(district,frames),"Grid cache checksum, schema or anchor mismatch")
    for frame,record in zip(frames,rows[N-len(frames):]):
        validate_frame(frame,record)
    return cache

def advance(previous_grid,previous_district,next_district,captured,now):
    before=validated_district(previous_district)
    after=validated_district(next_district)
    require(before["boundary"]==after["boundary"] and before["ids"]==after["ids"] and
            before["algorithm"]==after["algorithm"],"District geometry/algorithm changed")
    old={r["filename"]:r for r in before["intervals"]}
    new={r["filename"]:r for r in after["intervals"]}
    names=list(new)
    missing=advance_budget(names,previous_district)
    end=slot(names[-1])+STEP
    require(now.tzinfo is not None and timedelta(0)<=now-end<=MAX_AGE,"Grid end not eligible")
    require(all(old[n]==new[n] for n in set(old)&set(new)),"Reused district evidence changed")
    require(type(captured) is dict and set(captured)==set(new)-set(old) and
            len(captured)==missing<=MAX_NEW,"Capture set differs from already-required downloads")
    frames={}
    if previous_grid is not None:
        prev=validate_cache(previous_grid,previous_district)
        frames={f["filename"]:f for f in prev["body"]["frames"] if f["filename"] in new}
    for name,frame in captured.items():
        validate_frame(frame,new[name])
        frames[name]=frame
    # Retain only a contiguous suffix ending at the current district window end.
    ordered=[]
    for name in reversed(names):
        if name not in frames:
            break
        ordered.append(frames[name])
    result=make_cache(next_district,list(reversed(ordered)))
    validate_cache(result,next_district)
    return copy.deepcopy(result)

def prepare_optional_grid(previous_grid,previous_district,next_district,capture,now):
    """A grid problem blocks ONLY the grid update; never returns a replacement district cache."""
    if capture.failed:
        return None,{"status":"GRID_CAPTURE_REVIEW_REQUIRED","publicationAllowed":False}
    try:
        result=advance(previous_grid,previous_district,next_district,capture.captured,now)
        return result,{"status":result["body"]["status"],"frameCount":result["body"]["frameCount"],
                       "requiredFrames":N,"publicationAllowed":False}
    except Exception:
        return None,{"status":"GRID_RETENTION_REVIEW_REQUIRED","publicationAllowed":False}
