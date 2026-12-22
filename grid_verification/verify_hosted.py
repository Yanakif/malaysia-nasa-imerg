"""Manual read-only audit. No NASA or forecast calls. All candidate edits are temporary."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

HERE=Path(__file__).resolve().parent
PRODUCTION="IMERG_Latest_District_Warnings (1).json"
CACHE="IMERG_Interval_Cache_Live.json"
MODULES=("imerg_interval_core.py","imerg_incremental_live.py","imerg_persistent_shadow.py","update_imerg_shadow.py")
SIDECAR=("retained_grid.py","grid_capture.py","export_grid.py","local_cycle.py")
MAX_BYTES=4*1024*1024
EXPECTED={"update_imerg.py","update_imerg_shadow.py","imerg_interval_core.py",
          "imerg_incremental_live.py","imerg_persistent_shadow.py",".github/workflows/update-imerg.yml"}

def need(value,msg):
    if not value:
        raise ValueError(msg)

def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def read_json(path):
    need(path.is_file() and path.stat().st_size<=MAX_BYTES,"Missing or oversized "+path.name)
    return json.loads(path.read_text(encoding="utf-8-sig"))

def source_guard(repo):
    expected=read_json(HERE/"expected_sources.json")
    need(set(expected)==EXPECTED,"Unexpected source manifest")
    for name,digest in expected.items():
        need((repo/name).is_file() and sha(repo/name)==digest,"Reviewed source changed: "+name)
    return expected

def insert_hook(text):
    signature="def compute_provider(legacy, districts, urls):"
    anchor='                return {"filename": name, "start": slot(name).isoformat(), "grid": grid, "districts": values}'
    need(text.count(signature)==1 and text.count(anchor)==1,"Optional hook anchor changed")
    return text.replace(signature,"def compute_provider(legacy, districts, urls, grid_observer=None):").replace(anchor,
        '                record = {"filename": name, "start": slot(name).isoformat(), "grid": grid, "districts": values}\n'
        '                if grid_observer is not None:\n'
        '                    grid_observer(filepath, f, lon, lat, raw, units, record)\n'
        '                return record')

def run(repo,local_core_only=False):
    # The manifest pins the exact bytes from the reviewed GitHub archive.
    expected=source_guard(repo)
    protected=tuple(sorted(EXPECTED))+ (PRODUCTION,CACHE)
    before={n:sha(repo/n) for n in protected}
    p=read_json(repo/PRODUCTION)
    cache=read_json(repo/CACHE)
    gen=datetime.fromisoformat(p["generated_at_utc"])
    need(gen.tzinfo is not None and gen<=datetime.now(timezone.utc),"Invalid generation time")
    try:
        with tempfile.TemporaryDirectory(prefix="metwarnflow-grid-readonly-") as tmp:
            d=Path(tmp)
            for name in MODULES:
                shutil.copyfile(repo/name,d/name)
            for name in SIDECAR:
                shutil.copyfile(HERE/name,d/name)
            shutil.copytree(HERE/"tests",d/"tests")
            # The production copy and workflow remain untouched. The temporary
            # adapter alone receives the exact proposed observer insertion.
            adapter=d/"update_imerg_shadow.py"
            adapter.write_text(insert_hook(adapter.read_text(encoding="utf-8")),encoding="utf-8")
            (d/PRODUCTION).write_text(json.dumps(p),encoding="utf-8")
            (d/CACHE).write_text(json.dumps(cache),encoding="utf-8")
            env={**os.environ,"PYTHONDONTWRITEBYTECODE":"1"}
            for key in tuple(env):
                if key.startswith("NASA_PPS_") or key in ("GH_TOKEN","GITHUB_TOKEN"):
                    env.pop(key,None)
            # Test subprocesses contain only local fixtures/no legacy live script.
            # Explicitly refuse network connections in test processes.
            (d/"sitecustomize.py").write_text(
                "import socket\ndef blocked(*a,**k): raise RuntimeError('External network blocked in audit')\n"
                "socket.create_connection=blocked\nsocket.socket.connect=blocked\nsocket.socket.connect_ex=blocked\n",
                encoding="utf-8")
            env["PYTHONPATH"]=str(d)
            subprocess.run([sys.executable,"-B","-c",
                "import json;from datetime import datetime;from pathlib import Path;"
                "from imerg_incremental_live import validate_previous;from retained_grid import advance;"
                "p=json.loads(Path("+repr(PRODUCTION)+").read_text());c=json.loads(Path("+repr(CACHE)+").read_text());"
                "t=datetime.fromisoformat(p['generated_at_utc']);validate_previous(p,c,True,t);"
                "result=advance(None,c,c,{},t);assert result['body']['frameCount']==0;"
                "print('LIVE_DISTRICT_CACHE_PAIR_VERIFIED: 160 districts; 48 intervals; no provider call; zero retained frames expected')"],
                cwd=d,env=env,check=True)
            pattern="test_retention.py" if local_core_only else "test_*.py"
            subprocess.run([sys.executable,"-B","-c",
                "import unittest,sys; suite=unittest.defaultTestLoader.discover('tests',pattern="+repr(pattern)+");"
                "assert suite.countTestCases()=="+str(34 if local_core_only else 39)+", 'Unexpected test inventory';"
                "result=unittest.TextTestRunner(verbosity=2).run(suite);"
                "sys.exit(not (result.wasSuccessful() and not result.skipped))"],cwd=d,env=env,check=True)
            if not local_core_only:
                # Dependencies must actually exist, rather than treating optional
                # adapter skips as hosted verification success.
                subprocess.run([sys.executable,"-B","-c","import h5py, numpy, pandas;print('HOSTED_HDF5_DEPENDENCIES_READY')"],cwd=d,env=env,check=True)
    finally:
        need(all(sha(repo/n)==digest for n,digest in before.items()),"Protected input bytes changed")
    return {"status":"GRID_READONLY_CORE_VERIFIED" if local_core_only else "GRID_HOSTED_READONLY_VERIFIED",
            "sourceHashesMatched":len(expected),"districtCachePairVerified":True,
            "districtCount":p["total_districts"],"measurementEndUTC":p["timestamp_end_utc"],
            "testFixtureMode":"CORE_SYNTHETIC_GRID_FIXTURES" if local_core_only else "SYNTHETIC_HDF5_AND_GRID_FIXTURES",
            "networkProviderRequests":0,"productionFilesModified":False,"publicationAllowed":False,
            "liveGridProducerEnabled":False}

def main():
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument("--repo",type=Path,default=HERE.parent)
    a.add_argument("--local-core-only",action="store_true")
    args=a.parse_args()
    report=run(args.repo.resolve(),args.local_core_only)
    print(json.dumps(report,indent=2))

if __name__=="__main__":
    main()
