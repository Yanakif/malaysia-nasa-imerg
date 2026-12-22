"""Read capture from the already-open HDF5 handle; no API call, no file write."""
import base64
import hashlib
from pathlib import Path
from imerg_interval_core import digest, slot, STEP, require
from .retained_grid import MAX_NEW, stamp, validate_frame

def capture_frame(filepath,opened,lon,lat,raw,units,record):
    from .export_grid import header_info, extract_array
    name=Path(filepath).name
    require(name==record["filename"],"Unexpected source filename")
    fingerprint=digest({"lon":lon.tolist(),"lat":lat.tolist()})
    require(fingerprint==record["grid"],"Different native grid from district computation")
    version=header_info(opened.attrs.get("FileHeader"),name)
    ds=opened["Grid/precipitation"]
    values,valid=extract_array(lon,lat,raw[None,:,:],units,
            [ds.attrs.get(k) for k in ("_FillValue","missing_value")])
    with Path(filepath).open("rb") as f:
        source_sha=hashlib.file_digest(f,"sha256").hexdigest()
    data=values.tobytes()
    time=slot(name)
    frame={"filename":name,"startUTC":stamp(time),"endUTC":stamp(time+STEP),
            "headerProductVersion":version,"sourceSHA256":source_sha,
            "gridSHA256":hashlib.sha256(data).hexdigest(),"validCellCount":valid,
            "missingCellCount":values.size-valid,"rainfallF64LE":base64.b64encode(data).decode("ascii"),
            "nativeGridFingerprint":fingerprint,"districtRecordSHA256":digest(record)}
    return validate_frame(frame,record)

class CaptureSession:
    """Observer failure never changes the district record returned by the existing loader."""
    def __init__(self,extractor=capture_frame):
        self.extractor=extractor
        self.failed=False
        self.captured={}
    def observe(self,filepath,opened,lon,lat,raw,units,record):
        if self.failed:
            return
        try:
            name=record["filename"]
            require(name not in self.captured and len(self.captured)<MAX_NEW,"Capture duplicate or exceeds budget")
            frame=self.extractor(filepath,opened,lon,lat,raw,units,record)
            validate_frame(frame,record)
            self.captured[name]=frame
        except Exception:
            # Deliberately suppress only sidecar failures; any error in district computation still propagates.
            self.failed=True
            self.captured.clear()
