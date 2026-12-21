"""Shadow-only IMERG half-hour arithmetic and bounded cache; standard library."""
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import tempfile

UTC = timezone.utc
STEP = timedelta(minutes=30)
N = 48
DISTRICTS = 160
WINDOWS = {"30m": 1, "1h": 2, "3h": 6, "6h": 12, "12h": 24, "24h": 48}
ALGORITHM = "metwarnflow-area-weighted-half-hour-shadow-1.0"
PATTERN = re.compile(r"3B-HHR-E\.MS\.MRG\.3IMERG\.(\d{8})-S(\d{6})-E(\d{6})\.(\d{4})\.V07C\.RT-H5")
MIN_COVERAGE = 0.999
MAX_COVERAGE = 1.001


def require(condition, message):
    if not condition:
        raise ValueError(message)


def utc(value):
    t = datetime.fromisoformat(value)
    require(t.tzinfo is not None and t.utcoffset() == timedelta(0), "Expected UTC timestamp")
    return t.astimezone(UTC)


def slot(filename):
    match = PATTERN.fullmatch(filename)
    require(match is not None, "Unexpected product filename")
    date, start, end, minute = match.groups()
    t = datetime.strptime(date + start, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
    require(t.minute in (0, 30) and t.second == 0, "Unaligned interval")
    require((t + STEP - timedelta(seconds=1)).strftime("%H%M%S") == end, "Wrong interval duration")
    require(int(minute) == t.hour * 60 + t.minute, "Wrong filename minute index")
    return t


def select_window(filenames, now):
    require(now.tzinfo is not None, "Timezone required")
    now = now.astimezone(UTC)
    slots = {}
    for name in filenames:
        if not PATTERN.fullmatch(name):
            continue
        t = slot(name)
        if t + STEP > now:
            continue
        require(t not in slots or slots[t] == name, "Conflicting archive interval")
        slots[t] = name
    for t in sorted(slots, reverse=True):
        starts = [t - STEP * i for i in range(N - 1, -1, -1)]
        if all(x in slots for x in starts):
            require(now - (t + STEP) <= timedelta(hours=72), "Newest complete window is older than shadow 72h search limit")
            return [slots[x] for x in starts]
    raise ValueError("No complete consecutive 24-hour interval sequence")


def digest(value):
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def validate_ids(ids):
    require(len(ids) == DISTRICTS and len(set(ids)) == DISTRICTS, "District identity mismatch")
    require(all(isinstance(i, str) and i.count("|") == 1 and all(x and x.strip().lower() == x for x in i.split("|")) for i in ids), "Invalid district IDs")


def finite_number(x):
    return type(x) in (int, float) and math.isfinite(x)


def validate_interval(record, ids):
    require(isinstance(record, dict) and set(record) == {"filename", "start", "grid", "districts"}, "Invalid interval")
    require(utc(record["start"]) == slot(record["filename"]), "Interval time mismatch")
    require(isinstance(record["grid"], str) and re.fullmatch("[a-f0-9]{64}", record["grid"]) is not None, "Invalid grid fingerprint")
    require(isinstance(record["districts"], dict) and set(record["districts"]) == set(ids), "Incomplete district interval")
    for r in record["districts"].values():
        require(isinstance(r, list) and len(r) == 2, "Malformed district rainfall")
        mm, coverage = r
        require(finite_number(mm) and mm >= 0, "Invalid rainfall")
        require(finite_number(coverage) and MIN_COVERAGE <= coverage <= MAX_COVERAGE, "Incomplete or invalid district coverage")
    return record


def validate_window(names):
    times = [slot(n) for n in names]
    require(len(times) == N and all(b - a == STEP for a, b in zip(times, times[1:])), "Expected 48 consecutive intervals")
    return times


def make_state(records, ids, boundary):
    validate_ids(ids)
    validate_window([r["filename"] for r in records])
    for r in records:
        validate_interval(r, ids)
    require(len({r["grid"] for r in records}) == 1, "Grid changed")
    body = {"schema": 1, "algorithm": ALGORITHM, "boundary": boundary, "ids": sorted(ids), "intervals": records}
    return {"body": body, "sha256": digest(body)}


def reuse_window(names, ids, boundary, previous, compute):
    """compute(filename) returns validated district list + grid; no provider retry."""
    times = validate_window(names)
    validate_ids(ids)
    old = {}
    grid = None
    if previous is not None:
        body = previous["body"]
        require(previous["sha256"] == digest(body), "Cache checksum mismatch")
        require(body["schema"] == 1 and body["algorithm"] == ALGORITHM and body["boundary"] == boundary and body["ids"] == sorted(ids), "Cache provenance changed; review before rebuilding")
        checked = make_state(body["intervals"], ids, boundary)
        require(checked == previous, "Cache shape mismatch")
        require(times[-1] >= utc(body["intervals"][-1]["start"]), "Measurement rollback blocked")
        old = {r["filename"]: r for r in body["intervals"]}
        grid = body["intervals"][0]["grid"]
    results = []
    reused = 0
    for name in names:
        if name in old:
            row = old[name]
            reused += 1
        else:
            row = validate_interval(compute(name), ids)
            require(row["filename"] == name, "Wrong downloaded interval")
        require(grid is None or row["grid"] == grid, "Grid fingerprint changed; review required")
        grid = row["grid"]
        results.append(row)
    return make_state(results, ids, boundary), reused


def category(mm):
    # Preserve legacy rounded 24h categories; not warning criteria for short windows.
    return "WHITE" if mm < 20 else "BLUE" if mm < 60 else "YELLOW" if mm < 151 else "ORANGE" if mm < 251 else "RED"


def snapshot(state, now):
    body = state["body"]
    require(state == make_state(body["intervals"], body["ids"], body["boundary"]), "Invalid snapshot input")
    rows = body["intervals"]
    end = utc(rows[-1]["start"]) + STEP
    require(now >= end, "Future measurement")
    districts = []
    for i in body["ids"]:
        rainfall = {label: round(math.fsum(r["districts"][i][0] for r in rows[-n:]), 3) for label, n in WINDOWS.items()}
        state_name, name = i.split("|")
        total = rainfall["24h"]
        districts.append({
            "state": state_name, "district": name, "rainfall_24h_mm": total,
            **{"rainfall_" + label + "_mm": amount for label, amount in rainfall.items() if label != "24h"},
            "warning_level": category(total), "warning_active": total >= 60,
            "data_source": "NASA_IMERG", "coverage": min(1.0, min(r["districts"][i][1] for r in rows)),
        })
    return {
        "shadow_only": True, "publication_allowed": False, "source": "NASA IMERG Early Run",
        "product": "3IMERG V07C RT", "archive_filename_version": "V07C",
        "version_verification": "PENDING_NASA_PPS_CONFIRMATION",
        "measurement": "Satellite-estimated rainfall", "unit": "mm", "period_hours": 24,
        "interval_minutes": 30, "algorithm_version": ALGORITHM,
        "timestamp_start_utc": utc(rows[0]["start"]).isoformat(), "timestamp_end_utc": end.isoformat(),
        "generated_at_utc": now.astimezone(UTC).isoformat(),
        "measurement_age_hours": round((now-end).total_seconds()/3600, 3),
        "window_start_utc": {label: (end - STEP * n).isoformat() for label, n in WINDOWS.items()},
        "total_districts": len(districts), "complete_districts": len(districts),
        "districts": districts,
    }


def atomic_json(path, value):
    path = Path(path)
    temp = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as f:
            temp = Path(f.name)
            json.dump(value, f, ensure_ascii=False, indent=2, allow_nan=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp, path)
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)
