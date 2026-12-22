"""Read-only check of the exact staged three-file candidate (or unchanged/district-only pair)."""
import json
from datetime import datetime,timezone,timedelta
from pathlib import Path
import subprocess
import sys
from imerg_incremental_live import validate_previous
from imerg_interval_core import require,utc
from .run import PRODUCTION_NAME,CACHE_NAME,GRID_NAME,MAX_GRID_BYTES,source_guard,MAX_AGE
from .retained_grid import validate_cache

def git(repo,*args):
    return subprocess.check_output(["git",*args],cwd=repo)
def staged_json(repo,name,limit):
    raw=git(repo,"show",":"+name)
    require(0<len(raw)<=limit,"Staged data exceeds bounded size")
    return json.loads(raw.decode("utf-8-sig"))
def check(repo,enabled):
    source_guard(repo)
    names=git(repo,"diff","--cached","--name-only","-z").decode().split("\0")
    changed=set(filter(None,names))
    allowed={PRODUCTION_NAME,CACHE_NAME}
    if not changed:
        return "NO_CHANGES"
    require(changed==allowed or (enabled and changed==allowed|{GRID_NAME}),"Unexpected staged paths")
    p=staged_json(repo,PRODUCTION_NAME,4*1024*1024)
    d=staged_json(repo,CACHE_NAME,4*1024*1024)
    now=datetime.now(timezone.utc)
    validate_previous(p,d,True,now)
    require(timedelta(0)<=now-utc(p["timestamp_end_utc"])<=MAX_AGE,"Staged snapshot no longer eligible")
    if GRID_NAME in changed:
        g=staged_json(repo,GRID_NAME,MAX_GRID_BYTES)
        validate_cache(g,d)
        require(g["body"]["frameCount"]>0,"Cannot stage empty grid")
    return "PAIRED_GRID_STAGING_VERIFIED" if GRID_NAME in changed else "DISTRICT_ONLY_STAGING_VERIFIED"
if __name__=="__main__":
    require(sys.argv[1:] in (["enabled"],["disabled"]),"Invalid staging guard mode")
    print(check(Path.cwd(),sys.argv[1]=="enabled"))
