import base64
import copy
import hashlib
import json
from pathlib import Path
import struct
import unittest
from datetime import datetime,timedelta,timezone

from imerg_interval_core import STEP, digest,make_state,slot
from imerg_incremental_live import live_snapshot
from grid_capture import CaptureSession
from local_cycle import verify_local_cycle
from retained_grid import CELLS,advance,make_cache,validate_cache,stamp,prepare_optional_grid

# All district and advanced-window data below are synthetic test-only fixtures.
# The two encoded grid frames are synthetic test fixtures, not observations.
FIXTURES=json.loads((Path(__file__).parent/"synthetic_frames.json").read_text())["frames"]
START=datetime(2026,11,30,0,tzinfo=timezone.utc)
IDS=[f"s{i//10}|d{i}" for i in range(160)]
ZERO=bytes(CELLS*8)
def name(t):
    e=t+STEP-timedelta(seconds=1)
    return f"3B-HHR-E.MS.MRG.3IMERG.{t:%Y%m%d}-S{t:%H%M%S}-E{e:%H%M%S}.{t.hour*60+t.minute:04d}.V07C.RT-H5"
def names(offset):
    return [name(START+i*STEP) for i in range(offset,offset+48)]
def record(n):
    return {"filename":n,"start":slot(n).isoformat(),"grid":"a"*64,"districts":{i:[1.0,1] for i in IDS}}
def state(offset):
    return make_state([record(n) for n in names(offset)],IDS,"TEST_ONLY_BOUNDARY")
def sim_frame(r):
    n=r["filename"]; t=slot(n)
    return {"filename":n,"startUTC":stamp(t),"endUTC":stamp(t+STEP),"headerProductVersion":"07B",
            "sourceSHA256":"b"*64,"gridSHA256":hashlib.sha256(ZERO).hexdigest(),
            "validCellCount":CELLS,"missingCellCount":0,"rainfallF64LE":base64.b64encode(ZERO).decode(),
            "nativeGridFingerprint":r["grid"],"districtRecordSHA256":digest(r)}
def fixture_frame(r):
    f=copy.deepcopy(next(f for f in FIXTURES if f["filename"]==r["filename"]))
    return {**f,"nativeGridFingerprint":r["grid"],"districtRecordSHA256":digest(r)}
def captures(before,after,builder=sim_frame):
    return {n:builder(record(n)) for n in names(after) if n not in names(before)}
def now(offset):
    return START+(offset+48)*STEP+timedelta(hours=5)
def advance_sim(old,before,after,builder=sim_frame):
    return advance(old,state(before),state(after),captures(before,after,builder),now(after))

class Retention(unittest.TestCase):
    def test_seed_waits_without_download(self):
        c=advance_sim(None,0,0)
        self.assertEqual(c["body"]["frameCount"],0)
        self.assertIsNone(c["body"]["windowStartUTC"])
    def test_two_synthetic_fixture_frames_retained_exactly(self):
        c=advance_sim(None,0,2,fixture_frame)
        self.assertEqual(c["body"]["frameCount"],2)
        self.assertEqual(c["body"]["status"],"GRID_HISTORY_WARMING_UP_LOCAL")
        for f,orig in zip(c["body"]["frames"],FIXTURES):
            self.assertTrue(all(f[k]==v for k,v in orig.items()))
    def test_unchanged_uses_no_new_capture(self):
        c=advance_sim(None,0,2,fixture_frame)
        self.assertEqual(c,advance_sim(c,2,2))
    def test_1_frame_warming(self):
        c=advance_sim(None,0,1,fixture_frame)
        self.assertEqual(c["body"]["frameCount"],1)
    def test_full_warmup_and_eviction(self):
        c=None
        for a in (0,12,24,36):
            c=advance_sim(c,a,a+12)
            self.assertEqual(c["body"]["frameCount"],a+12)
        self.assertEqual(c["body"]["status"],"GRID_HISTORY_COMPLETE_LOCAL")
        self.assertTrue(c["body"]["localOnly"])
        self.assertFalse(c["body"]["publicationAllowed"])
        c2=advance_sim(c,48,50)
        self.assertEqual(c2["body"]["frameCount"],48)
        self.assertEqual(c2["body"]["frames"][:-2],c["body"]["frames"][2:])
    def test_disallow_gap(self):
        d=captures(0,2); del d[names(2)[-1]]
        with self.assertRaises(ValueError): advance(None,state(0),state(2),d,now(2))
    def test_disallow_unnecessary_retrieval(self):
        d=captures(0,2);d[names(0)[0]]=sim_frame(record(names(0)[0]))
        with self.assertRaises(ValueError): advance(None,state(0),state(2),d,now(2))
    def test_missing_capture_not_zero(self):
        with self.assertRaises(ValueError): advance(None,state(0),state(2),{},now(2))
    def test_stale(self):
        with self.assertRaises(ValueError): advance(None,state(0),state(2),captures(0,2),now(2)+timedelta(hours=2))
    def test_future(self):
        with self.assertRaises(ValueError): advance(None,state(0),state(2),captures(0,2),now(2)-timedelta(hours=6))
    def test_rollback(self):
        with self.assertRaises(ValueError): advance(None,state(2),state(1),captures(2,1),now(1))
    def test_budget_13(self):
        with self.assertRaises(ValueError): advance_sim(None,0,13)
    def test_overlap_changed(self):
        b=state(0);a=state(2);a["body"]["intervals"][0]["districts"][IDS[0]][0]=2
        a["sha256"]=digest(a["body"])
        with self.assertRaises(ValueError): advance(None,b,a,captures(0,2),now(2))
    def test_corrupt_district(self):
        a=state(2);a["sha256"]="a"*64
        with self.assertRaises(ValueError): advance(None,state(0),a,captures(0,2),now(2))
    def test_stale_grid_anchor_needs_review(self):
        c=advance_sim(None,0,2)
        with self.assertRaises(ValueError): advance_sim(c,3,4)
    def test_geometry_changed(self):
        a=state(2);a["body"]["boundary"]="CHANGED";a["sha256"]=digest(a["body"])
        with self.assertRaises(ValueError): advance(None,state(0),a,captures(0,2),now(2))
    def test_old_grid_corruption(self):
        c=advance_sim(None,0,2);c["body"]["frames"][0]["gridSHA256"]="0"*64
        with self.assertRaises(ValueError): advance_sim(c,2,3)
    def test_grid_not_public_even_if_redigested(self):
        c=advance_sim(None,0,2);c["body"]["publicationAllowed"]=True;c["sha256"]=digest(c["body"])
        with self.assertRaises(ValueError):validate_cache(c,state(2))
    def test_boolean_coercion_does_not_pass_checksum(self):
        c=advance_sim(None,0,2);c["body"]["localOnly"]=1
        with self.assertRaises(ValueError):validate_cache(c,state(2))
    def test_wrong_district_anchor(self):
        d=captures(0,2);d[names(2)[-1]]["districtRecordSHA256"]="0"*64
        with self.assertRaises(ValueError):advance(None,state(0),state(2),d,now(2))
    def test_wrong_native_fingerprint(self):
        d=captures(0,2);d[names(2)[-1]]["nativeGridFingerprint"]="0"*64
        with self.assertRaises(ValueError):advance(None,state(0),state(2),d,now(2))
    def test_wrong_time(self):
        d=captures(0,2);d[names(2)[-1]]["startUTC"]="2026-12-01T00:00:00Z"
        with self.assertRaises(ValueError):advance(None,state(0),state(2),d,now(2))
    def test_wrong_data_size(self):
        d=captures(0,2);d[names(2)[-1]]["rainfallF64LE"]="YQ=="
        with self.assertRaises(ValueError):advance(None,state(0),state(2),d,now(2))
    def test_bad_digest(self):
        d=captures(0,2);d[names(2)[-1]]["gridSHA256"]="0"*64
        with self.assertRaises(ValueError):advance(None,state(0),state(2),d,now(2))
    def test_wrong_count(self):
        d=captures(0,2);d[names(2)[-1]]["validCellCount"]-=1
        with self.assertRaises(ValueError):advance(None,state(0),state(2),d,now(2))
    def test_digest_correct_invalid_cell(self):
        d=captures(0,2);f=d[names(2)[-1]];x=struct.pack("<d",-2)+ZERO[8:]
        f["gridSHA256"]=hashlib.sha256(x).hexdigest();f["rainfallF64LE"]=base64.b64encode(x).decode()
        with self.assertRaises(ValueError):advance(None,state(0),state(2),d,now(2))
    def test_missing_vs_zero(self):
        d=captures(0,2);f=d[names(2)[-1]];x=struct.pack("<d",-1)+ZERO[8:]
        f.update(gridSHA256=hashlib.sha256(x).hexdigest(),rainfallF64LE=base64.b64encode(x).decode(),validCellCount=CELLS-1,missingCellCount=1)
        c=advance(None,state(0),state(2),d,now(2))
        self.assertEqual(c["body"]["frames"][-1]["missingCellCount"],1)
    def test_does_not_mutate_input(self):
        b=state(0);a=state(2);d=captures(0,2);original=copy.deepcopy((b,a,d))
        advance(None,b,a,d,now(2));self.assertEqual((b,a,d),original)

class Cycle(unittest.TestCase):
    def run_cycle(self,extractor,previous_grid=None):
        s=state(0);p=live_snapshot(s,now(0));c=CaptureSession(extractor);calls=[]
        def compute(n):
            r=record(n);calls.append(n);c.observe(None,None,None,None,None,None,r);return r
        result,next_district,report,grid,gr=verify_local_cycle(p,s,names(2),IDS,"TEST_ONLY_BOUNDARY",compute,c,previous_grid,now(2))
        self.assertEqual(calls,names(2)[-2:]);self.assertEqual(report["newIntervals"],2)
        self.assertEqual(report["reusedIntervals"],46)
        self.assertEqual(result,live_snapshot(state(2),now(2)))
        self.assertEqual(next_district,state(2))
        return grid,gr
    def test_existing_cycle_two_downloads_46_reuses(self):
        g,r=self.run_cycle(lambda *a:fixture_frame(a[-1]))
        self.assertEqual(g["body"]["frameCount"],2)
        self.assertFalse(r["publicationAllowed"])
    def test_optional_failure_leaves_district_unchanged(self):
        def fail(*args):raise ValueError("cannot capture")
        g,r=self.run_cycle(fail);self.assertIsNone(g);self.assertEqual(r["status"],"GRID_CAPTURE_REVIEW_REQUIRED")
    def test_corrupt_old_grid_does_not_block_district(self):
        g,r=self.run_cycle(lambda *a:fixture_frame(a[-1]),{"bad":True})
        self.assertIsNone(g);self.assertEqual(r["status"],"GRID_RETENTION_REVIEW_REQUIRED")
    def test_duplicate_observer_blocks_all_grid_updates(self):
        c=CaptureSession(lambda *a:fixture_frame(a[-1]));r=record(names(2)[-2])
        c.observe(None,None,None,None,None,None,r);c.observe(None,None,None,None,None,None,r)
        self.assertTrue(c.failed);self.assertEqual(c.captured,{})
    def test_failed_district_preparation_never_produces_grid(self):
        s=state(0);p=live_snapshot(s,now(0));c=CaptureSession()
        def fail(n):raise ValueError("district failed")
        with self.assertRaises(ValueError):verify_local_cycle(p,s,names(2),IDS,"TEST_ONLY_BOUNDARY",fail,c,None,now(2))
    def test_scratch_tests_have_no_workflow(self):
        root=Path(__file__).resolve().parents[1]
        self.assertFalse((root/".github").exists())
        for filename in ("retained_grid.py","grid_capture.py","local_cycle.py"):
            self.assertNotIn('if __name__ == "__main__":',(root/filename).read_text())
