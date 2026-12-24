"""Verify the exact staged checkpoint-only or final paired candidate from Git HEAD.
No mutation, provider, or Git push. Use only in explicitly authorized recovery.
"""
import json
from datetime import datetime,timezone,timedelta
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from imerg_interval_core import require,utc
from imerg_incremental_live import validate_previous,MAX_AGE
from grid_capture_live.run import (PRODUCTION_NAME,CACHE_NAME,GRID_NAME,MAX_GRID_BYTES,
                                   load_inputs)
from grid_capture_live.retained_grid import validate_cache
from .run import (CHECKPOINT,MAX_CHECKPOINT_BYTES,guard,authorized,read_checkpoint,
                  validate_checkpoint,require_extension,candidate)

def git(repo,*args):
    return subprocess.check_output(["git",*args],cwd=repo)

def head_bytes(repo,name,limit,optional=False):
    r=subprocess.run(["git","cat-file","-e","HEAD:"+name],cwd=repo,
                     stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    if r.returncode!=0:
        require(optional,"Missing protected HEAD file: "+name)
        return None
    raw=git(repo,"show","HEAD:"+name)
    require(0<len(raw)<=limit,"Protected HEAD file exceeds size cap")
    return raw

def staged(repo,name,limit):
    raw=git(repo,"show",":"+name)
    require(0<len(raw)<=limit,"Staged file exceeds size cap")
    return json.loads(raw.decode("utf-8-sig"))

def check(repo,enabled,now):
    guard(repo)
    changed=set(filter(None,git(repo,"diff","--cached","--no-renames","--name-only","-z").decode().split("\0")))
    require(bool(changed),"No recovery change staged")
    with TemporaryDirectory(prefix="imerg-head-") as temp:
        root=Path(temp)
        for name,cap,optional in ((PRODUCTION_NAME,4*1024*1024,False),
                (CACHE_NAME,4*1024*1024,False),(GRID_NAME,MAX_GRID_BYTES,True),
                (CHECKPOINT,MAX_CHECKPOINT_BYTES,True)):
            raw=head_bytes(repo,name,cap,optional)
            if raw is not None:
                (root/name).write_bytes(raw)
        inp=load_inputs(root,now)
        cp,token=read_checkpoint(root,inp,enabled,now)
        if changed=={CHECKPOINT}:
            updated=staged(repo,CHECKPOINT,MAX_CHECKPOINT_BYTES)
            require_extension(cp,updated,inp,enabled,now)
            return "RECOVERY_CHECKPOINT_ONLY_STAGING_VERIFIED"
        require(token is not None,"Final publication requires committed checkpoint")
        expected={PRODUCTION_NAME,CACHE_NAME,CHECKPOINT}
        if cp["body"]["grid"] is not None:
            expected.add(GRID_NAME)
        require(changed==expected,"Unexpected recovery staged paths")
        require(git(repo,"diff","--cached","--no-renames","--diff-filter=D","--name-only","-z").decode()==CHECKPOINT+"\0",
                "Only the consumed checkpoint may be deleted")
        p=staged(repo,PRODUCTION_NAME,4*1024*1024)
        d=staged(repo,CACHE_NAME,4*1024*1024)
        generated=utc(p["generated_at_utc"])
        require(generated<=now,"Future staged generation")
        expected_p,expected_d,expected_g=candidate(cp,inp,enabled,generated)
        require(p==expected_p and d==expected_d,"Staged pair differs from recovered candidate")
        validate_previous(p,d,True,now)
        require(timedelta(0)<=now-utc(p["timestamp_end_utc"])<=MAX_AGE,"Staged rainfall stale")
        if expected_g is not None:
            g=staged(repo,GRID_NAME,MAX_GRID_BYTES)
            require(g==expected_g,"Staged grid differs from checkpoint")
            validate_cache(g,d)
            require(g["body"]["frameCount"]>0,"Cannot stage empty grid")
        return "RECOVERY_FRESH_PAIR_STAGING_VERIFIED"

if __name__=="__main__":
    print(check(Path.cwd(),authorized(),datetime.now(timezone.utc)))
