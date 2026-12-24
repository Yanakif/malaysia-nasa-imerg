"""Manual, bounded, persistent catch-up. Never publishes partial/stale rainfall."""
import hashlib
import json
import os
import sys
from datetime import datetime,timedelta,timezone
from pathlib import Path

from imerg_interval_core import (N,STEP,atomic_json,digest,make_state,require,slot,utc,
                                 validate_interval,validate_window,reuse_window)
from imerg_incremental_live import (MAX_AGE,live_snapshot,validate_previous)
from imerg_persistent_shadow import (advance_budget,compare_production,refuse_compute,
                                      MAX_ADVANCE_INTERVALS)
from grid_capture_live.run import (PRODUCTION_NAME,CACHE_NAME,GRID_NAME,MAX_GRID_BYTES,
    load_inputs,protected_unchanged,file_token,source_guard,read_bounded,apply_prepared)
from grid_capture_live.grid_capture import CaptureSession
from grid_capture_live.retained_grid import make_cache,validate_cache,validate_frame
from update_imerg_shadow import discover
from .provider import compute_provider,RequestBudget,RecoveryStop

UTC=timezone.utc
MODE="RECOVERY_V1"
CHECKPOINT="IMERG_Recovery_Checkpoint_V1.json"
MAX_CHECKPOINT_BYTES=16*1024*1024
MAX_HISTORY=144  # same 72h prior-input horizon; no reseeding
SCHEMA="METWARNFLOW_NASA_RECOVERY_V1"

def guard(root):
    source_guard(root)
    expected=json.loads(Path(__file__).with_name("expected_sources.json").read_text())
    require(set(expected)=={"update_imerg.py","update_imerg_shadow.py","imerg_interval_core.py",
        "imerg_incremental_live.py","imerg_persistent_shadow.py","grid_capture_live/__init__.py",
        "grid_capture_live/expected_sources.json","grid_capture_live/export_grid.py",
        "grid_capture_live/grid_capture.py","grid_capture_live/provider.py",
        "grid_capture_live/retained_grid.py","grid_capture_live/run.py",
        "grid_capture_live/verify_commit.py"},"Unexpected recovery source set")
    for name,sha in expected.items():
        require(file_token(root/name)==sha,"Reviewed recovery source changed: "+name)

def authorized():
    require(os.environ.get("NASA_IMERG_RECOVERY_MODE")==MODE and
            os.environ.get("NASA_IMERG_RECOVERY_AUTHORIZATION")=="RECOVER_NASA_IMERG_V1" and
            os.environ.get("GITHUB_EVENT_NAME")=="workflow_dispatch" and
            os.environ.get("GITHUB_REF")=="refs/heads/main","Manual main recovery not authorized")
    capture=os.environ.get("NASA_GRID_CAPTURE_MODE","")
    require(capture in ("","LIVE_CAPTURE"),"Unknown grid capture mode")
    return capture=="LIVE_CAPTURE"

def anchor(inp,enabled):
    return {"productionSHA256":inp.production_token,"districtSHA256":inp.district_token,
            "gridSHA256":inp.grid_token,"gridEnabled":enabled}

def wrap(body):
    return {"body":body,"sha256":digest(body)}

def seed(inp,enabled):
    return wrap({"schema":SCHEMA,"anchor":anchor(inp,enabled),
        "records":[],"grid":inp.previous_grid if enabled and inp.grid_available else None,
        "gridEligible":bool(enabled and inp.grid_available)})

def validate_checkpoint(cp,inp,enabled,now,allow_empty=False):
    require(type(cp) is dict and set(cp)=={"body","sha256"} and
            cp["sha256"]==digest(cp["body"]),"Checkpoint checksum mismatch")
    b=cp["body"]
    require(type(b) is dict and set(b)=={"schema","anchor","records","grid","gridEligible"} and
            b["schema"]==SCHEMA and b["anchor"]==anchor(inp,enabled),"Checkpoint anchor/schema mismatch")
    require(type(b["gridEligible"]) is bool and
            (not b["gridEligible"] or enabled and inp.grid_available),"Invalid checkpoint grid eligibility")
    validate_previous(inp.production,inp.district,True,now)
    base=inp.district["body"]
    old=base["intervals"]
    records=b["records"]
    require(type(records) is list and (0 if allow_empty else 1)<=len(records)<=MAX_HISTORY,
            "Checkpoint interval count outside bounds")
    last=slot(old[-1]["filename"])
    for row in records:
        last+=STEP
        validate_interval(row,base["ids"])
        require(slot(row["filename"])==last and row["grid"]==old[0]["grid"],
                "Checkpoint gap, rollback or grid fingerprint changed")
    require(last+STEP<=now,"Future checkpoint measurement")
    state=make_state((old+records)[-N:],base["ids"],base["boundary"])
    if b["grid"] is not None:
        require(b["gridEligible"],"Unexpected checkpoint grid")
        validate_cache(b["grid"],state)
        if inp.previous_grid is not None:
            originals={f["filename"]:f for f in inp.previous_grid["body"]["frames"]}
            require(all(f==originals[f["filename"]] for f in b["grid"]["body"]["frames"]
                        if f["filename"] in originals),"Original grid evidence changed")
    elif records:
        require(not b["gridEligible"],"Eligible grid checkpoint missing")
    return state

def read_checkpoint(root,inp,enabled,now):
    path=root/CHECKPOINT
    if not path.exists():
        return seed(inp,enabled),None
    cp,token=read_bounded(path,MAX_CHECKPOINT_BYTES)
    validate_checkpoint(cp,inp,enabled,now)
    return cp,token

def require_extension(before,after,inp,enabled,now):
    validate_checkpoint(before,inp,enabled,now,allow_empty=True)
    validate_checkpoint(after,inp,enabled,now)
    a,b=before["body"],after["body"]
    n=len(a["records"])
    require(1<=len(b["records"])-n<=MAX_ADVANCE_INTERVALS and b["records"][:n]==a["records"],
            "Checkpoint is not a bounded append")
    require(a["gridEligible"] or not b["gridEligible"],"Grid capture eligibility was restored")
    if a["grid"] is not None and b["grid"] is not None:
        originals={f["filename"]:f for f in a["grid"]["body"]["frames"]}
        require(all(f==originals[f["filename"]] for f in b["grid"]["body"]["frames"]
                    if f["filename"] in originals),"Retained grid frame changed")

def next_names(state,latest,urls,now):
    validate_window(latest)
    old=state["body"]["intervals"]
    end=slot(latest[-1])+STEP
    start=slot(old[-1]["filename"])+STEP
    require(timedelta(0)<=now-end<=MAX_AGE,"No fresh complete archive window")
    require(end>=start,"Archive measurement rollback")
    # All appended intervals must exist, even those before the newest 48-window.
    by_time={}
    for name in urls:
        t=slot(name)
        require(t not in by_time,"Conflicting archive interval")
        by_time[t]=name
    count=min(MAX_ADVANCE_INTERVALS,int((end-start)/STEP))
    times=[start+STEP*i for i in range(count)]
    require(all(t in by_time for t in times),"Missing contiguous catch-up interval; manual review")
    return [by_time[t] for t in times]

def append_one(cp,inp,name,row,capture,enabled,now):
    before=validate_checkpoint(cp,inp,enabled,now,allow_empty=True)
    b=cp["body"]
    base=before["body"]
    validate_interval(row,base["ids"])
    require(row["filename"]==name and slot(name)==slot(base["intervals"][-1]["filename"])+STEP and
            row["grid"]==base["intervals"][0]["grid"],"New interval evidence mismatch")
    names=[r["filename"] for r in base["intervals"][1:]]+[name]
    require(advance_budget(names,before)==1,"Nonconsecutive append")
    state,reused=reuse_window(names,base["ids"],base["boundary"],before,
                             lambda requested:row if requested==name else refuse_compute(requested))
    require(reused==N-1,"Interval reuse mismatch")
    grid=None
    eligible=b["gridEligible"] and not capture.failed and name in capture.captured
    if eligible:
        try:
            frame=validate_frame(capture.captured[name],row)
            frames=[] if b["grid"] is None else b["grid"]["body"]["frames"]
            frames=(frames+[frame])[-N:]
            # A stale intermediate grid is checkpoint-only, never treated as fresh.
            grid=make_cache(state,frames)
            validate_cache(grid,state)
        except Exception:
            eligible=False
            grid=None
    result=wrap({**b,"records":b["records"]+[row],"grid":grid,"gridEligible":eligible})
    require(validate_checkpoint(result,inp,enabled,now)==state,"Checkpoint state mismatch")
    return result

def advance_checkpoint(cp,inp,names,compute,capture,enabled,clock):
    before=cp
    reason="BATCH_COMPLETE"
    require(len(names)<=MAX_ADVANCE_INTERVALS,"Distinct interval budget exceeded")
    require(len(cp["body"]["records"])+len(names)<=MAX_HISTORY,"Recovery history budget exceeded")
    for name in names:
        try:
            row=compute(name)
        except RecoveryStop as e:
            reason=str(e)
            break
        cp=append_one(cp,inp,name,row,capture,enabled,clock())
    if cp!=before:
        require_extension(before,cp,inp,enabled,clock())
    return cp,reason

def candidate(cp,inp,enabled,now):
    state=validate_checkpoint(cp,inp,enabled,now)
    end=slot(state["body"]["intervals"][-1]["filename"])+STEP
    require(timedelta(0)<=now-end<=MAX_AGE and end>utc(inp.production["timestamp_end_utc"]),
            "Recovered candidate not fresh or not newer")
    result=live_snapshot(state,now)
    compare_production(result,inp.production,False)
    b=state["body"]
    replay,reused=reuse_window([r["filename"] for r in b["intervals"]],b["ids"],b["boundary"],state,refuse_compute)
    require(reused==N and replay==state and live_snapshot(replay,now)==result,"Recovered offline replay mismatch")
    validate_previous(result,state,True,now)
    grid=cp["body"]["grid"]
    if grid is not None:
        validate_cache(grid,state)
        require(grid["body"]["frameCount"]>0,"Empty recovered grid")
    return result,state,grid

def save_checkpoint(root,cp,inp,enabled,oldtoken,now):
    protected_unchanged(root,inp)
    require(file_token(root/CHECKPOINT)==oldtoken,"Checkpoint changed during processing")
    validate_checkpoint(cp,inp,enabled,now)
    # Check exact serialization size before writing.
    size=len((json.dumps(cp,ensure_ascii=False,indent=2,allow_nan=False)+"\n").encode("utf-8"))
    require(size<=MAX_CHECKPOINT_BYTES,"Checkpoint too large")
    atomic_json(root/CHECKPOINT,cp)
    saved,_=read_bounded(root/CHECKPOINT,MAX_CHECKPOINT_BYTES)
    require(saved==cp,"Checkpoint readback mismatch")
    validate_checkpoint(saved,inp,enabled,now)

def main():
    require(sys.argv[1:]==["apply"],"Use apply only")
    enabled=authorized()
    root=Path.cwd()
    guard(root)
    now=datetime.now(UTC)
    inp=load_inputs(root,now)
    cp,token=read_checkpoint(root,inp,enabled,now)
    state=validate_checkpoint(cp,inp,enabled,now,allow_empty=True)
    # Separate invocation: only a previously committed, reverified checkpoint can publish.
    if token is not None and now-(slot(state["body"]["intervals"][-1]["filename"])+STEP)<=MAX_AGE:
        result,state,grid=candidate(cp,inp,enabled,now)
        require(file_token(root/CHECKPOINT)==token,"Checkpoint changed")
        report={"newSnapshotRequired":True}
        grid_report={"status":"GRID_RECOVERY_VERIFIED" if grid is not None else "GRID_REVIEW_OR_DISABLED",
                     "publicationAllowed":False}
        output=apply_prepared(root,inp,result,state,report,grid,grid_report,now)
        require(output["productionFilesPrepared"] and (grid is None or output["gridFilePrepared"]),
                "Recovered pair/grid was not prepared as verified")
        require(file_token(root/CHECKPOINT)==token,"Checkpoint changed before removal")
        (root/CHECKPOINT).unlink()
        print(json.dumps({"status":"RECOVERY_FRESH_PAIR_PREPARED","measurementEndUTC":result["timestamp_end_utc"],
                          "officialWarningPublicationAllowed":False,"gitPushPerformed":False,**output}),flush=True)
        return
    import update_imerg as legacy
    latest,urls=discover(legacy,now)
    names=next_names(state,latest,urls,now)
    require(names,"No new recovery interval available")
    districts=legacy.load_districts()
    ids=sorted(districts["district_id"].tolist())
    boundary=digest(sorted((row.district_id,row.geometry.normalize().wkb_hex) for row in districts.itertuples()))
    require(ids==state["body"]["ids"] and boundary==state["body"]["boundary"],"District provenance changed")
    capture=CaptureSession()
    budget=RequestBudget()
    compute=compute_provider(legacy,districts,urls,capture.observe if cp["body"]["gridEligible"] else None,budget=budget)
    updated,reason=advance_checkpoint(cp,inp,names,compute,capture,enabled,lambda:datetime.now(UTC))
    if updated==cp:
        raise RecoveryStop(reason)
    save_checkpoint(root,updated,inp,enabled,token,datetime.now(UTC))
    print(json.dumps({"status":"RECOVERY_CHECKPOINT_PREPARED","reason":reason,
        "newIntervals":len(updated["body"]["records"])-len(cp["body"]["records"]),
        "retainedRecoveryIntervals":len(updated["body"]["records"]),"hdfRequests":budget.used,
        "productionFilesPrepared":False,"gridFilePrepared":False,
        "officialWarningPublicationAllowed":False,"gitPushPerformed":False}),flush=True)

if __name__=="__main__":
    main()
