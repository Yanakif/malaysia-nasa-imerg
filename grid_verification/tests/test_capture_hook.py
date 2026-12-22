"""Optional numpy/pandas adapter tests (in-memory simulated provider; no real network)."""
import json
from pathlib import Path
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from grid_capture import CaptureSession
from imerg_interval_core import slot
from update_imerg_shadow import compute_provider
from retained_grid import CELLS
try:
    import numpy as np
    import pandas as pd
except ImportError:
    np=pd=None

NAME="3B-HHR-E.MS.MRG.3IMERG.20261201-S000000-E002959.0000.V07C.RT-H5"
HEADER=f"FileName={NAME};AlgorithmID=3IMERGHH;DOIshortName=3IMERGHHE_07;TimeInterval=HALF_HOUR;ProcessingSystem=PPS-NRT;EmptyGranule=NOT_EMPTY;StartGranuleDateTime=2026-12-01T00:00:00.000Z;StopGranuleDateTime=2026-12-01T00:29:59.999Z;GenerationDateTime=2026-12-01T05:04:43.000Z;ProductVersion=07B;"

@unittest.skipIf(np is None,"Optional hook adapter tests need numpy + pandas")
class Hook(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        def axis(start,n):
            x=start+np.arange(n+1)/10
            return np.column_stack((x[:-1],x[1:])).astype(np.float32)
        cls.lon=axis(-180,3600)
        cls.lat=axis(-90,1800)
        cls.raw=np.broadcast_to(np.float32(4),(1,3600,1800))
    def setup_legacy(self,header=HEADER):
        class Response:
            def __enter__(self):return self
            def __exit__(self,*a):pass
            def raise_for_status(self):pass
            def iter_content(self,chunk_size):yield b"\x89HDF\r\n\x1a\nSYNTHETIC_TEST_ONLY"
        class Dataset:
            def __init__(self,raw,attrs=None):self.raw=raw;self.attrs=attrs or {};self.shape=raw.shape
            def __getitem__(self,i):return self.raw[i]
        class Handle:
            def __enter__(self):return self
            def __exit__(self,*a):pass
            def __getitem__(self,k):
                return data[k]
            attrs={"FileHeader":header}
        data={"Grid/lon_bnds":Dataset(self.lon),"Grid/lat_bnds":Dataset(self.lat),
              "Grid/precipitation":Dataset(self.raw,{"units":b"mm/hr","_FillValue":-9999.9})}
        requests=[]
        def get(url,**kw):
            requests.append(url)
            return Response()
        ids=[f"s{i//10}|d{i}" for i in range(160)]
        intersections=pd.DataFrame({"district_id":ids,"ix":[2792]*160,"iy":[903]*160,"overlap_area_m2":[1.]*160})
        areas=pd.Series({i:1. for i in ids})
        legacy=SimpleNamespace(np=np,pd=pd,h5py=SimpleNamespace(File=lambda *a:Handle()),
                               session=SimpleNamespace(get=get),
                               build_intersections=lambda *a:(intersections,areas,None))
        return legacy,requests
    def test_actual_hook_single_simulated_download_and_same_district_record(self):
        legacy,calls=self.setup_legacy()
        c=CaptureSession()
        base=compute_provider(legacy,None,{NAME:"SIMULATED_ONLY"})(NAME)
        calls.clear()
        actual=compute_provider(legacy,None,{NAME:"SIMULATED_ONLY"},c.observe)(NAME)
        self.assertEqual(calls,["SIMULATED_ONLY"])
        self.assertEqual(actual,base)
        self.assertFalse(c.failed);self.assertEqual(c.captured[NAME]["validCellCount"],CELLS)
        self.assertEqual(len(c.captured),1)
        import struct,base64
        self.assertEqual(struct.unpack_from("<d",base64.b64decode(c.captured[NAME]["rainfallF64LE"]))[0],2)
    def test_bad_header_only_blocks_grid_not_district(self):
        legacy,calls=self.setup_legacy(HEADER.replace("07B","BAD"))
        c=CaptureSession()
        r=compute_provider(legacy,None,{NAME:"SIMULATED_ONLY"},c.observe)(NAME)
        self.assertTrue(c.failed);self.assertEqual(c.captured,{})
        self.assertEqual(len(calls),1);self.assertEqual(len(r["districts"]),160)
    def test_original_district_error_still_propagates(self):
        legacy,calls=self.setup_legacy()
        def fail(*a):raise ValueError("district geometry failure")
        legacy.build_intersections=fail
        c=CaptureSession()
        with self.assertRaises(ValueError):compute_provider(legacy,None,{NAME:"SIMULATED_ONLY"},c.observe)(NAME)
        self.assertEqual(c.captured,{})
