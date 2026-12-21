"""Prepare a validated Wix-compatible rainfall feed and persistent state.
No warning issuance, retries, automatic re-seeding, or forecast API requests.
The GitHub workflow, not this module, commits both files together.
"""
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from imerg_interval_core import (
    N, STEP, WINDOWS, atomic_json, category, digest, finite_number,
    require, reuse_window, slot, snapshot, utc,
)
from imerg_persistent_shadow import (
    advance_budget, check_mode, compare_production, production_window, refuse_compute,
)
from update_imerg_shadow import discover, compute_provider

PRODUCTION = Path("IMERG_Latest_District_Warnings (1).json")
LIVE_CACHE = Path("IMERG_Interval_Cache_Live.json")
SHADOW_CACHE = Path("IMERG_Interval_Cache_Shadow.json")
MODE = "INCREMENTAL_LIVE_V1"
MAX_AGE = timedelta(hours=6)
LEGACY_METADATA = {
    "source": "NASA IMERG Early Run",
    "product": "3IMERG V07C RT",
    "measurement": "Satellite-estimated rainfall",
    "unit": "mm", "period_hours": 24, "interval_minutes": 30,
    "product_version_metadata": "07B",
    "algorithm_version": "3IMERGHH_7.0",
    "archive_filename_version": "V07C",
    "version_verification": "PENDING_NASA_PPS_CONFIRMATION",
}


def live_snapshot(state, now):
    result = snapshot(state, now)
    result["processing_algorithm_version"] = result["algorithm_version"]
    result.update(LEGACY_METADATA)
    result.pop("shadow_only")
    result.pop("publication_allowed")
    result["processing_mode"] = MODE
    result["official_warning_publication_allowed"] = False
    result["interval_cache_sha256"] = state["sha256"]
    return result


def validate_production(production, now):
    start, end = production_window(production, now)
    require(production.get("total_districts") == production.get("complete_districts") == 160,
            "Production district count not validated")
    require(all(production.get(k) == v for k, v in LEGACY_METADATA.items()),
            "Legacy product metadata differs; review before promotion")
    require(utc(production["generated_at_utc"]) >= end, "Invalid production generation time")
    require(utc(production["generated_at_utc"]) <= now, "Future production generation time")
    districts = production["districts"]
    require(len(districts) == 160, "Invalid production rows")
    ids = set()
    for d in districts:
        state, district = d["state"], d["district"]
        require(isinstance(state, str) and isinstance(district, str) and state.strip() and district.strip(),
                "Invalid production identity")
        ids.add(state.strip().lower()+"|"+district.strip().lower())
        rainfall = d["rainfall_24h_mm"]
        require(finite_number(rainfall) and rainfall >= 0 and d["warning_level"] == category(rainfall)
                and d["warning_active"] is (rainfall >= 60) and d["data_source"] == "NASA_IMERG"
                and finite_number(d["coverage"]) and 0.999 <= d["coverage"] <= 1.001,
                "Invalid production district evidence")
    require(len(ids) == 160 and len({i.split("|")[0] for i in ids}) == 16,
            "Production district identity mismatch")
    return start, end


def validate_previous(production, previous, live, now):
    validate_production(production, now)
    check_mode("advance", previous)
    if live:
        require(production.get("processing_mode") == MODE, "Live cache present without paired live snapshot")
        require(live_snapshot(previous, utc(production["generated_at_utc"])) == production,
                "Live cache and published snapshot differ")
    else:
        require("processing_mode" not in production and "interval_cache_sha256" not in production,
                "Published live cache missing; automatic reseed prohibited")


def prepare(production, previous, live, names, ids, boundary, compute, now, finished_at=None):
    """Pure except for injected interval computation; does not write files."""
    validate_previous(production, previous, live, now)
    missing = advance_budget(names, previous)
    end = slot(names[-1]) + STEP
    require(end >= utc(production["timestamp_end_utc"]), "Production measurement rollback blocked")
    require(timedelta(0) <= now - end <= MAX_AGE, "No eligible measurement within 6h")
    state, reused = reuse_window(names, ids, boundary, previous, compute)
    require(reused == N - missing, "Cache reuse accounting mismatch")
    finished = finished_at() if finished_at else now
    require(now <= finished and timedelta(0) <= finished-end <= MAX_AGE, "Measurement stale or clock regressed during processing")
    result = live_snapshot(state, finished)
    baseline = compare_production(result, production, False)
    replay, replayed = reuse_window(names, ids, boundary, state, refuse_compute)
    require(replay == state and replayed == N and live_snapshot(replay, finished) == result,
            "Offline replay mismatch")
    changed = not live or end > utc(production["timestamp_end_utc"])
    if not changed:
        require(state == previous, "Unchanged measurement does not match live state")
    report = {"districts":160, "statesAndTerritories":16, "newIntervals":missing,
              "reusedIntervals":reused, "offlineReplayedIntervals":replayed,
              "measurementEndUTC":result["timestamp_end_utc"],
              "measurementAgeHours":result["measurement_age_hours"],
              "previousMeasurementEndUTC":production["timestamp_end_utc"],
              "accumulationWindows":list(WINDOWS), "newSnapshotRequired":changed,
              **baseline, "officialWarningPublicationAllowed":False}
    return result, state, report


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def main():
    require(len(sys.argv) == 2 and sys.argv[1] in ("verify", "apply"), "Use verify or apply")
    mode = sys.argv[1]
    now = datetime.now(timezone.utc)
    raw = PRODUCTION.read_bytes()
    production = json.loads(raw.decode("utf-8-sig"))
    live = LIVE_CACHE.exists()
    previous_path = LIVE_CACHE if live else SHADOW_CACHE
    require(previous_path.is_file(), "Validated cache unavailable; stop for manual review")
    previous_raw = previous_path.read_bytes()
    previous = json.loads(previous_raw.decode("utf-8"))
    validate_previous(production, previous, live, now)
    import update_imerg as legacy
    names, urls = discover(legacy, now)
    # Enforce monotonic window and bounded download budget before geometry or HDF5 retrieval.
    missing = advance_budget(names, previous)
    end = slot(names[-1]) + STEP
    require(end >= utc(production["timestamp_end_utc"]) and timedelta(0) <= now-end <= MAX_AGE,
            "No eligible non-regressing measurement")
    print(json.dumps({"plannedNewIntervals":missing, "plannedReusedIntervals":N-missing}), flush=True)
    districts = legacy.load_districts()
    ids = sorted(districts["district_id"].tolist())
    boundary = digest(sorted((row.district_id, row.geometry.normalize().wkb_hex) for row in districts.itertuples()))
    result, state, report = prepare(
        production, previous, live, names, ids, boundary, compute_provider(legacy, districts, urls),
        now, lambda: datetime.now(timezone.utc))
    require(PRODUCTION.read_bytes() == raw and previous_path.read_bytes() == previous_raw,
            "Production input or cache changed during processing")
    wrote = False
    if mode == "apply" and report["newSnapshotRequired"]:
        # Both files are only exposed together after the guarded, non-force Git push.
        atomic_json(LIVE_CACHE, state)
        atomic_json(PRODUCTION, result)
        validate_previous(read_json(PRODUCTION), read_json(LIVE_CACHE), True, datetime.now(timezone.utc))
        wrote = True
    print(json.dumps({"status": "NASA_INCREMENTAL_CANDIDATE_VERIFIED" if mode=="verify"
                      else "NASA_INCREMENTAL_UPDATE_PREPARED" if wrote else "NASA_INCREMENTAL_NO_NEW_MEASUREMENT",
                      "mode":mode, "productionFilesPrepared":wrote, "gitPushPerformed":False,
                      "forecastApiRequestPerformed":False, **report}, indent=2))


if __name__ == "__main__":
    main()
