"""Exact h5py I/O using generated synthetic HDF5; never claims observed weather."""
import hashlib
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
import base64
import struct

import numpy as np
import pandas as pd
import h5py

from update_imerg_shadow import compute_provider
from grid_capture import CaptureSession
from retained_grid import CELLS
from test_capture_hook import NAME, HEADER

class HostedHDF5(unittest.TestCase):
    def run_case(self,bad_header=False):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/NAME
            def axis(start,n):
                x=start+np.arange(n+1)/10
                return np.column_stack((x[:-1],x[1:])).astype(np.float32)
            with h5py.File(path,"w") as f:
                f.attrs["FileHeader"]=np.bytes_(HEADER.replace("07B","BAD") if bad_header else HEADER)
                grid=f.create_group("Grid")
                grid.create_dataset("lon_bnds",data=axis(-180,3600))
                grid.create_dataset("lat_bnds",data=axis(-90,1800))
                d=grid.create_dataset("precipitation",shape=(1,3600,1800),dtype="f4",
                                       chunks=(1,128,128),compression="gzip",fillvalue=0)
                d.attrs["units"]=np.bytes_("mm/hr")
                d.attrs["_FillValue"]=np.float32(-9999.9)
                d[0,2792,903]=4
                d[0,2793,903]=6
                d[0,2792,904]=8
                d[0,2793,904]=-9999.9
            data=path.read_bytes()
            calls=[]
            class Response:
                def __enter__(self):return self
                def __exit__(self,*a):pass
                def raise_for_status(self):pass
                def iter_content(self,chunk_size):
                    for i in range(0,len(data),chunk_size):
                        yield data[i:i+chunk_size]
            def get(url,**kw):
                calls.append(url);return Response()
            ids=[f"s{i//10}|d{i}" for i in range(160)]
            intersections=pd.DataFrame({"district_id":ids,"ix":[2792]*160,"iy":[903]*160,"overlap_area_m2":[1.]*160})
            areas=pd.Series({i:1. for i in ids})
            legacy=SimpleNamespace(np=np,pd=pd,h5py=h5py,session=SimpleNamespace(get=get),
                     build_intersections=lambda *a:(intersections,areas,None))
            c=CaptureSession()
            result=compute_provider(legacy,None,{NAME:"LOCAL_SYNTHETIC_ONLY"},c.observe)(NAME)
            self.assertEqual(calls,["LOCAL_SYNTHETIC_ONLY"])
            self.assertEqual(len(result["districts"]),160)
            self.assertTrue(all(v==[2.0,1.0] for v in result["districts"].values()))
            if bad_header:
                self.assertTrue(c.failed);self.assertEqual(c.captured,{})
            else:
                self.assertFalse(c.failed)
                f=c.captured[NAME];self.assertEqual(f["sourceSHA256"],hashlib.sha256(data).hexdigest())
                self.assertEqual(f["validCellCount"],CELLS-1);self.assertEqual(f["missingCellCount"],1)
                b=base64.b64decode(f["rainfallF64LE"])
                self.assertEqual(struct.unpack_from("<dd",b,0),(2.,3.))
                self.assertEqual(struct.unpack_from("<dd",b,216*8),(4.,-1.))
    def test_h5py_native_file_and_capture_once(self):
        self.run_case()
    def test_h5py_bad_header_does_not_block_district(self):
        self.run_case(True)
