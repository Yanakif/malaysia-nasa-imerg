"""Manual persistent-cache trial. Uses read-only source adapter; production never written."""
import hashlib
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from imerg_interval_core import STEP, N, WINDOWS, require, utc, slot, validate_window, reuse_window, snapshot, digest, atomic_json
from update_imerg_shadow import discover, compute_provider

PRODUCTION = Path("IMERG_Latest_District_Warnings (1).json")
CACHE = Path("IMERG_Interval_Cache_Shadow.json")
OUTPUT = Path("IMERG_District_Rainfall_Shadow.json")
MAX_ADVANCE_INTERVALS = 12
UTC = timezone.utc


def production_window(data, now):
    start, end = [utc(data[k]) for k in ("timestamp_start_utc", "timestamp_end_utc")]
    require(end - start == STEP * N and end <= now and now-end <= timedelta(hours=72), "Production window is not eligible for shadow seed")
    require(start.minute in (0,30) and start.second == 0 and start.microsecond == 0, "Production window is not half-hour aligned")
    return start, end


def select_seed_window(urls, production, now):
    start, _ = production_window(production, now)
    by_time = {}
    for name in urls:
        time = slot(name)
        require(time not in by_time, "Duplicate archive slot")
        by_time[time] = name
    times = [start + i*STEP for i in range(N)]
    require(all(t in by_time for t in times), "Exact production window not available in archive")
    names = [by_time[t] for t in times]
    validate_window(names)
    return names


def refuse_compute(_):
    raise RuntimeError("Unexpected computation in read-only replay")


def check_mode(mode, previous):
    require(mode in ("seed", "advance"), "Unknown manual test mode")
    if mode == "seed":
        require(previous is None, "Seed cache already exists; use advance")
    else:
        require(previous is not None, "Persistent seed cache unavailable; stop for review")
        body = previous["body"]
        replay, count = reuse_window([r["filename"] for r in body["intervals"]], body["ids"], body["boundary"], previous, refuse_compute)
        require(replay == previous and count == N, "Invalid persistent cache")


def advance_budget(names, previous):
    times = validate_window(names)
    past = previous["body"]["intervals"]
    advance = (times[-1] - slot(past[-1]["filename"])) / STEP
    missing = len(set(names) - {r["filename"] for r in past})
    require(0 <= advance <= MAX_ADVANCE_INTERVALS and advance == missing, "Advance is regressed, inconsistent or exceeds 6h test budget")
    return missing


def identity(row):
    return row["state"].strip().lower()+"|"+row["district"].strip().lower()


def compare_production(result, production, require_match):
    from math import isfinite
    old, new = production["districts"], result["districts"]
    old_rows = {identity(d): d for d in old}
    new_rows = {identity(d): d for d in new}
    require(len(old) == len(old_rows) == len(new) == len(new_rows) == 160 and set(old_rows)==set(new_rows), "Production district identity mismatch")
    same = all(utc(production[k]) == utc(result[k]) for k in ("timestamp_start_utc", "timestamp_end_utc"))
    require(same or not require_match, "Seed must match the exact production window")
    if not same:
        return {"productionComparison":"DIFFERENT_WINDOW_NOT_COMPARED", "maximum24hDifferenceMM":None,"categoryMismatches":None}
    require(all(type(d["rainfall_24h_mm"]) in (int,float) and isfinite(d["rainfall_24h_mm"]) and d["rainfall_24h_mm"] >= 0 for d in old), "Invalid production rainfall")
    difference = round(max(abs(new_rows[k]["rainfall_24h_mm"]-old_rows[k]["rainfall_24h_mm"]) for k in old_rows), 6)
    categories = sum(new_rows[k]["warning_level"] != old_rows[k]["warning_level"] for k in old_rows)
    require(difference <= 0.001 and categories == 0, f"Same-window baseline discrepancy: max mm difference {difference}, category mismatches {categories}")
    return {"productionComparison":"SAME_WINDOW_MATCHED","maximum24hDifferenceMM":difference,"categoryMismatches":categories}


def main():
    require(len(sys.argv)==2, "Supply seed or advance")
    mode = sys.argv[1]
    require(not OUTPUT.exists(), "Unexpected existing shadow output")
    previous = json.loads(CACHE.read_text(encoding="utf-8")) if CACHE.exists() else None
    check_mode(mode, previous)
    production_raw = PRODUCTION.read_bytes()
    production = json.loads(production_raw.decode("utf-8-sig"))
    now = datetime.now(UTC)
    import update_imerg as legacy
    latest, urls = discover(legacy, now)
    names = select_seed_window(urls, production, now) if mode=="seed" else latest
    expected_new = N if mode=="seed" else advance_budget(names, previous)
    print(json.dumps({"mode": mode, "plannedNewIntervals": expected_new, "plannedReusedIntervals": N-expected_new, "shadowOnly":True}), flush=True)
    districts = legacy.load_districts()
    ids = sorted(districts["district_id"].tolist())
    boundary = digest(sorted((row.district_id, row.geometry.normalize().wkb_hex) for row in districts.itertuples()))
    state, reused = reuse_window(names, ids, boundary, previous, compute_provider(legacy, districts, urls))
    require(reused==N-expected_new, "Cache reuse accounting mismatch")
    result = snapshot(state, datetime.now(UTC))
    require(len(set(d["state"] for d in result["districts"])) == 16, "State identity count mismatch")
    baseline = compare_production(result, production, mode=="seed")
    replay, replayed = reuse_window(names, ids, boundary, state, refuse_compute)
    require(replay==state and replayed==N and snapshot(replay,utc(result["generated_at_utc"]))==result,"Offline replay mismatch")
    require(PRODUCTION.read_bytes()==production_raw, "Production JSON changed")
    # Save validated shadow state only after all checks, not on any failed test.
    atomic_json(OUTPUT, result)
    atomic_json(CACHE, state)
    print(json.dumps({
        "status":"PERSISTENT_SHADOW_SEED_VERIFIED" if mode=="seed" else "PERSISTENT_SHADOW_ADVANCE_VERIFIED",
        "mode":mode,"districts":160,"statesAndTerritories":16,"intervals":48,
        "newIntervals":expected_new,"reusedIntervals":reused,"offlineReplayedIntervals":replayed,
        "accumulationWindows":list(WINDOWS),"measurementEndUTC":result["timestamp_end_utc"],
        "measurementAgeHours":result["measurement_age_hours"],
        "previousMeasurementEndUTC":None if previous is None else (slot(previous["body"]["intervals"][-1]["filename"])+STEP).isoformat(),
        "productionMeasurementEndUTC":production["timestamp_end_utc"],**baseline,
        "productionSHA256": hashlib.sha256(production_raw).hexdigest(),
        "shadowOnly":True,"productionJSONModified":False,"publicationAllowed":False
    },indent=2))


if __name__=="__main__":
    main()
