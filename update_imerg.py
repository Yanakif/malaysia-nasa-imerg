import os
import re
import json
import requests
import h5py
import numpy as np
import pandas as pd
import geopandas as gpd

from pathlib import Path
from datetime import datetime, timedelta, timezone
from urllib.parse import urljoin, unquote
from html.parser import HTMLParser
from shapely.geometry import box, Polygon, MultiPolygon, GeometryCollection
from shapely import make_valid


# ============================================================
# CONFIGURATION
# ============================================================

USERNAME = os.environ["NASA_PPS_USERNAME"]
PASSWORD = os.environ["NASA_PPS_PASSWORD"]

OUTPUT_FILE = Path("IMERG_Latest_District_Warnings (1).json")
DOWNLOAD_FOLDER = Path("imerg_downloads")

ARCHIVE_BASE = (
    "https://jsimpsonhttps.pps.eosdis.nasa.gov/imerg/early/"
)

DISTRICT_URL = (
    "https://raw.githubusercontent.com/dosm-malaysia/data-open/main/"
    "datasets/geodata/administrative_2_district.geojson"
)

EXPECTED_DISTRICTS = 160
INTERVAL_MINUTES = 30
REQUIRED_INTERVALS = 48


# ============================================================
# NASA PPS SESSION
# ============================================================

session = requests.Session()
session.auth = (USERNAME, PASSWORD)
session.headers.update({
    "User-Agent": "Malaysia-NASA-IMERG-Automation/1.0"
})


# ============================================================
# DISCOVER NASA ARCHIVE FILES
# ============================================================

class ArchiveParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links = []

    def handle_starttag(self, tag, attrs):
        if tag.lower() != "a":
            return

        for key, value in attrs:
            if key.lower() == "href" and value:
                self.links.append(unquote(value))


def discover_files():
    now = datetime.now(timezone.utc)

    months = []

    for offset in range(4):
        month_index = now.year * 12 + now.month - 1 - offset
        year = month_index // 12
        month_number = month_index % 12 + 1

        months.append(
            f"{year:04d}{month_number:02d}"
        )

    discovered = {}

    for month in months:
        archive_url = urljoin(
            ARCHIVE_BASE,
            month + "/"
        )

        print("Checking NASA archive:", archive_url)

        response = session.get(
            archive_url,
            timeout=120
        )
        response.raise_for_status()

        parser = ArchiveParser()
        parser.feed(response.text)

        for link in parser.links:
            filename = link.rsplit("/", 1)[-1]

            if not filename.endswith(".RT-H5"):
                continue

            match = re.search(
                r"3IMERG\.(\d{8})-S(\d{6})-",
                filename
            )

            if not match:
                continue

            date_str, slot = match.groups()

            interval_start = datetime.strptime(
                date_str + slot,
                "%Y%m%d%H%M%S"
            ).replace(tzinfo=timezone.utc)

            discovered[interval_start] = urljoin(
                archive_url,
                link
            )

    if not discovered:
        raise RuntimeError(
            "No NASA IMERG Early Run files were found."
        )

    ordered = sorted(discovered.items())

    print("Discovered files:", len(ordered))

    # Find the newest complete sequence of 48 half-hour intervals.
    selected = None

    for end_index in range(
        len(ordered) - 1,
        REQUIRED_INTERVALS - 2,
        -1
    ):
        candidate = ordered[
            end_index - REQUIRED_INTERVALS + 1:
            end_index + 1
        ]

        timestamps = [
            item[0] for item in candidate
        ]

        differences = [
            timestamps[i] - timestamps[i - 1]
            for i in range(1, len(timestamps))
        ]

        if all(
            difference == timedelta(minutes=INTERVAL_MINUTES)
            for difference in differences
        ):
            selected = candidate
            break

    if selected is None:
        raise RuntimeError(
            "Could not find 48 consecutive half-hourly NASA IMERG files."
        )

    print(
        "Selected interval:",
        selected[0][0].isoformat(),
        "to",
        selected[-1][0].isoformat()
    )

    return selected


# ============================================================
# DOWNLOAD AND VALIDATE HDF5 FILES
# ============================================================

def download_files(selected):
    DOWNLOAD_FOLDER.mkdir(
        parents=True,
        exist_ok=True
    )

    downloaded = []

    for index, (timestamp, url) in enumerate(
        selected,
        start=1
    ):
        filename = url.rsplit("/", 1)[-1]
        destination = DOWNLOAD_FOLDER / filename
        temporary = DOWNLOAD_FOLDER / (filename + ".part")

        print(
            f"Downloading {index}/{len(selected)}:",
            filename
        )

        if not destination.exists():
            response = session.get(
                url,
                stream=True,
                timeout=300
            )
            response.raise_for_status()

            with open(temporary, "wb") as file:
                for chunk in response.iter_content(
                    chunk_size=1024 * 1024
                ):
                    if chunk:
                        file.write(chunk)

            with open(temporary, "rb") as file:
                signature = file.read(8)

            if signature != b"\x89HDF\r\n\x1a\n":
                temporary.unlink(missing_ok=True)
                raise RuntimeError(
                    f"Invalid HDF5 file: {filename}"
                )

            os.replace(temporary, destination)

        downloaded.append(destination)

    return downloaded


# ============================================================
# LOAD AND REPAIR MALAYSIA DISTRICT BOUNDARIES
# ============================================================

def extract_polygons(geometry):
    if geometry is None or geometry.is_empty:
        return []

    if isinstance(geometry, Polygon):
        return [geometry]

    if isinstance(geometry, MultiPolygon):
        return list(geometry.geoms)

    if isinstance(geometry, GeometryCollection):
        polygons = []

        for part in geometry.geoms:
            polygons.extend(
                extract_polygons(part)
            )

        return polygons

    return []


def repair_district_geometry(geometry):
    if geometry is None or geometry.is_empty:
        return None

    repaired = make_valid(geometry)
    polygons = extract_polygons(repaired)

    if not polygons:
        return None

    if len(polygons) == 1:
        return polygons[0]

    return MultiPolygon(polygons)


def load_districts():
    print("Loading DOSM district boundaries...")

    response = requests.get(
        DISTRICT_URL,
        timeout=120
    )
    response.raise_for_status()

    district_data = response.json()

    districts = gpd.GeoDataFrame.from_features(
        district_data["features"],
        crs="EPSG:4326"
    )

    districts = districts[
        ["state", "district", "geometry"]
    ].copy()

    districts["geometry"] = districts.geometry.apply(
        repair_district_geometry
    )

    districts = districts[
        districts.geometry.notna() &
        ~districts.geometry.is_empty
    ].copy()

    districts["district_id"] = (
        districts["state"].astype(str).str.strip().str.lower()
        + "|"
        + districts["district"].astype(str).str.strip().str.lower()
    )

    if len(districts) != EXPECTED_DISTRICTS:
        raise RuntimeError(
            f"Expected {EXPECTED_DISTRICTS} districts; "
            f"found {len(districts)}."
        )

    if districts["district_id"].duplicated().any():
        raise RuntimeError(
            "Duplicate district identifiers found."
        )

    print(
        "Districts loaded:",
        len(districts),
        "| States:",
        districts["state"].nunique()
    )

    return districts


# ============================================================
# BUILD EXACT NASA GRID / DISTRICT INTERSECTIONS
# ============================================================

def build_intersections(first_file, districts):
    print("Reading NASA grid boundaries...")

    with h5py.File(first_file, "r") as file:
        lon_bounds = file["Grid/lon_bnds"][:]
        lat_bounds = file["Grid/lat_bnds"][:]

    nlon = len(lon_bounds)
    nlat = len(lat_bounds)

    lon_min = np.min(lon_bounds, axis=1)
    lon_max = np.max(lon_bounds, axis=1)
    lat_min = np.min(lat_bounds, axis=1)
    lat_max = np.max(lat_bounds, axis=1)

    lon_indices = np.where(
        (lon_max >= 99.5) &
        (lon_min <= 120.5)
    )[0]

    lat_indices = np.where(
        (lat_max >= 0.5) &
        (lat_min <= 7.5)
    )[0]

    grid_records = []

    for ix in lon_indices:
        for iy in lat_indices:
            grid_records.append({
                "grid_id": int(ix * nlat + iy),
                "geometry": box(
                    lon_min[ix],
                    lat_min[iy],
                    lon_max[ix],
                    lat_max[iy]
                )
            })

    grid = gpd.GeoDataFrame(
        grid_records,
        geometry="geometry",
        crs="EPSG:4326"
    )

    print("Selected NASA grid cells:", len(grid))

    # Equal-area projection for accurate area weighting.
    districts_projected = districts.to_crs(
        "EPSG:6933"
    )

    grid_projected = grid.to_crs(
        "EPSG:6933"
    )

    districts_projected["district_total_area"] = (
        districts_projected.geometry.area
    )

    intersections = gpd.overlay(
        districts_projected[
            ["district_id", "district_total_area", "geometry"]
        ],
        grid_projected[
            ["grid_id", "geometry"]
        ],
        how="intersection",
        keep_geom_type=False
    )

    intersections = intersections[
        intersections.geometry.geom_type.isin(
            ["Polygon", "MultiPolygon"]
        )
    ].copy()

    intersections["overlap_area_m2"] = (
        intersections.geometry.area
    )

    intersections = intersections[
        intersections["overlap_area_m2"] > 0
    ].copy()

    intersections["ix"] = (
        intersections["grid_id"] // nlat
    ).astype(int)

    intersections["iy"] = (
        intersections["grid_id"] % nlat
    ).astype(int)

    district_total_area = (
        districts_projected
        .set_index("district_id")["district_total_area"]
    )

    covered_area = (
        intersections.groupby("district_id")[
            "overlap_area_m2"
        ].sum()
    )

    coverage = (
        covered_area / district_total_area
    )

    if len(coverage) != EXPECTED_DISTRICTS:
        raise RuntimeError(
            "Not all 160 districts have grid coverage."
        )

    if coverage.min() < 0.999:
        raise RuntimeError(
            f"Incomplete grid coverage: {coverage.min():.6f}"
        )

    print(
        "Grid intersections:",
        len(intersections)
    )
    print(
        "Minimum district coverage:",
        coverage.min()
    )

    return (
        intersections,
        district_total_area,
        nlat
    )


# ============================================================
# CALCULATE HALF-HOURLY DISTRICT RAINFALL
# ============================================================

def process_intervals(
    files,
    selected,
    intersections,
    district_total_area
):
    records = []

    ix = intersections["ix"].to_numpy()
    iy = intersections["iy"].to_numpy()
    district_ids = intersections["district_id"].to_numpy()
    areas = intersections["overlap_area_m2"].to_numpy()

    for index, filepath in enumerate(files):
        interval_start = selected[index][0]

        print(
            f"Processing {index + 1}/{len(files)}:",
            filepath.name
        )

        with h5py.File(filepath, "r") as file:
            rainfall = file["Grid/precipitation"][0, :, :]

        rates = rainfall[ix, iy]

        valid = (
            np.isfinite(rates) &
            (rates > -9000)
        )

        temporary = pd.DataFrame({
            "district_id": district_ids[valid],
            "weighted_rainfall": (
                rates[valid] * 0.5 * areas[valid]
            ),
            "valid_area": areas[valid]
        })

        grouped = temporary.groupby(
            "district_id"
        ).agg(
            weighted_rainfall=(
                "weighted_rainfall", "sum"
            ),
            valid_area=("valid_area", "sum")
        )

        for district_id, total_area in (
            district_total_area.items()
        ):
            if district_id not in grouped.index:
                raise RuntimeError(
                    f"Missing rainfall for {district_id}"
                )

            row = grouped.loc[district_id]

            coverage = (
                row["valid_area"] / total_area
            )

            if coverage < 0.999:
                raise RuntimeError(
                    f"Incomplete rainfall coverage: {district_id}"
                )

            rainfall_mm = (
                row["weighted_rainfall"] /
                row["valid_area"]
            )

            state, district = district_id.split("|", 1)

            records.append({
                "timestamp_utc": interval_start,
                "state": state,
                "district": district,
                "district_id": district_id,
                "rainfall_mm": rainfall_mm,
                "coverage": coverage
            })

    interval_df = pd.DataFrame(records)

    expected = (
        len(files) * EXPECTED_DISTRICTS
    )

    if len(interval_df) != expected:
        raise RuntimeError(
            f"Expected {expected} records; "
            f"found {len(interval_df)}."
        )

    if interval_df["rainfall_mm"].isna().any():
        raise RuntimeError(
            "Missing rainfall values detected."
        )

    print(
        "Half-hourly records:",
        len(interval_df)
    )

    return interval_df


# ============================================================
# CALCULATE LATEST 24-HOUR RAINFALL
# ============================================================

def calculate_rolling_rainfall(interval_df):
    interval_df = interval_df.sort_values(
        ["timestamp_utc", "district_id"]
    )

    timestamps = sorted(
        interval_df["timestamp_utc"].unique()
    )

    if len(timestamps) != REQUIRED_INTERVALS:
        raise RuntimeError(
            f"Expected exactly {REQUIRED_INTERVALS} intervals."
        )

    differences = (
        pd.Series(timestamps).diff().dropna()
    )

    if not (
        differences ==
        pd.Timedelta(minutes=30)
    ).all():
        raise RuntimeError(
            "Missing or irregular half-hourly intervals."
        )

    rainfall_matrix = interval_df.pivot(
        index="timestamp_utc",
        columns="district_id",
        values="rainfall_mm"
    )

    coverage_matrix = interval_df.pivot(
        index="timestamp_utc",
        columns="district_id",
        values="coverage"
    )

    if rainfall_matrix.isna().any().any():
        raise RuntimeError(
            "Missing rainfall values in 24-hour window."
        )

    if (coverage_matrix < 0.999).any().any():
        raise RuntimeError(
            "Incomplete district coverage in 24-hour window."
        )

    totals = rainfall_matrix.sum(axis=0)

    window_start = timestamps[0]
    window_end = (
        pd.Timestamp(timestamps[-1]) +
        pd.Timedelta(minutes=30)
    )

    latest_records = []

    for district_id, rainfall_total in totals.items():
        state, district = district_id.split("|", 1)

        latest_records.append({
            "state": state,
            "district": district,
            "rainfall_24h_mm": round(
                float(rainfall_total), 3
            ),
            "coverage": 1.0
        })

    latest = pd.DataFrame(latest_records)

    conditions = [
        latest["rainfall_24h_mm"] < 20,
        latest["rainfall_24h_mm"] < 60,
        latest["rainfall_24h_mm"] < 151,
        latest["rainfall_24h_mm"] < 251
    ]

    latest["warning_level"] = np.select(
        conditions,
        ["WHITE", "BLUE", "YELLOW", "ORANGE"],
        default="RED"
    )

    latest["warning_active"] = (
        latest["rainfall_24h_mm"] >= 60
    )

    if len(latest) != EXPECTED_DISTRICTS:
        raise RuntimeError(
            "Latest rainfall data does not contain 160 districts."
        )

    if latest["rainfall_24h_mm"].isna().any():
        raise RuntimeError(
            "Missing latest 24-hour rainfall values."
        )

    return latest, window_start, window_end


# ============================================================
# GENERATE WIX-COMPATIBLE JSON
# ============================================================

def generate_json(latest, window_start, window_end):
    generated_at = datetime.now(
        timezone.utc
    ).isoformat()

    output = {
        "source": "NASA IMERG Early Run",
        "product": "3IMERG V07C RT",
        "measurement": "Satellite-estimated rainfall",
        "unit": "mm",
        "period_hours": 24,
        "interval_minutes": 30,
        "timestamp_start_utc": (
            pd.Timestamp(window_start).isoformat()
        ),
        "timestamp_end_utc": (
            pd.Timestamp(window_end).isoformat()
        ),
        "generated_at_utc": generated_at,
        "total_districts": EXPECTED_DISTRICTS,
        "complete_districts": EXPECTED_DISTRICTS,
        "product_version_metadata": "07B",
        "algorithm_version": "3IMERGHH_7.0",
        "archive_filename_version": "V07C",
        "version_verification": (
            "PENDING_NASA_PPS_CONFIRMATION"
        ),
        "districts": []
    }

    for _, row in latest.iterrows():
        output["districts"].append({
            "state": row["state"],
            "district": row["district"],
            "rainfall_24h_mm": float(
                row["rainfall_24h_mm"]
            ),
            "warning_level": row["warning_level"],
            "warning_active": bool(
                row["warning_active"]
            ),
            "data_source": "NASA_IMERG",
            "coverage": float(row["coverage"])
        })

    temporary_file = OUTPUT_FILE.with_suffix(
        OUTPUT_FILE.suffix + ".tmp"
    )

    with open(
        temporary_file,
        "w",
        encoding="utf-8"
    ) as file:
        json.dump(
            output,
            file,
            indent=2,
            ensure_ascii=False
        )

    os.replace(
        temporary_file,
        OUTPUT_FILE
    )

    print("\nJSON GENERATED SUCCESSFULLY")
    print("Total districts:", len(output["districts"]))
    print("Measurement end:", output["timestamp_end_utc"])
    print("File:", OUTPUT_FILE)

    print(
        "\nWarning distribution:",
        latest["warning_level"].value_counts().to_dict()
    )


# ============================================================
# MAIN AUTOMATION
# ============================================================

def main():
    selected = discover_files()

    files = download_files(selected)

    districts = load_districts()

    (
        intersections,
        district_total_area,
        nlat
    ) = build_intersections(
        files[0],
        districts
    )

    interval_df = process_intervals(
        files,
        selected,
        intersections,
        district_total_area
    )

    (
        latest,
        window_start,
        window_end
    ) = calculate_rolling_rainfall(
        interval_df
    )

    generate_json(
        latest,
        window_start,
        window_end
    )

    print("\nNASA IMERG AUTOMATION COMPLETED.")


if __name__ == "__main__":
    main()
