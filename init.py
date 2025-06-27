import argparse
import concurrent.futures

# import functools
import json
import logging
import os
import re
import tempfile
import time
import traceback
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import urlparse

import geopandas as gpd
import numpy as np
import pandas as pd
import requests
from requests.adapters import HTTPAdapter, Retry
from shapely.geometry import Point, shape
from tqdm import tqdm

logging.basicConfig(
    level=logging.INFO,
    format=" | %(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.FileHandler("pipeline.log", mode="w"), logging.StreamHandler()],
)


def skip_if_exists(filepath, min_bytes=100, log_prefix=""):
    """Return True if file exists and looks non-empty; else False."""
    fp = Path(filepath)
    if fp.exists() and fp.stat().st_size > min_bytes:
        logging.info(f"⚡ {log_prefix}Output exists, skipping: {filepath}")
        return True
    return False


# def skip_step_decorator(step_name=None):
#     """
#     Decorator to always skip the decorated function.
#     Intended for debugging: mark functions as 'no-op'.
#     """
#
#     def decorator(func):
#         @functools.wraps(func)
#         def wrapper(*args, **kwargs):
#             name = step_name or func.__name__
#             logging.warning(f"⏩ Skipping step '{name}' (decorator override).")
#             return None
#
#         return wrapper
#
#     return decorator


SOURCE_URLS = {
    "ABS_Datapacks_2021": "https://www.abs.gov.au/census/find-census-data/datapacks/download/2021_GCP_all_for_AUS_short-header.zip",
    "CER_Power_Stations_Status": "https://cer.gov.au/document/power-stations-and-projects-status",
    "CER_Postcode_Capacity_2011_Present": "https://cer.gov.au/document/sres-postcode-data-capacity-2011-to-present",
    "CER_Postcode_Installations_2011_Present": "https://cer.gov.au/document/sres-postcode-data-installations-2011-to-present",
    "LARGE_SOLAR_2021_HISTORICAL": "https://cer.gov.au/document/historical-accredited-power-stations-and-projects",
    "LGA_2021_AUST": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/LGA_2021_AUST.xlsx",
    "MB_2021_Alloc": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/MB_2021_AUST.xlsx",
    "MB_2021_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/MB_2021_AUST_SHP_GDA2020.zip",
    "Mesh_Block_Counts_2021": "https://www.abs.gov.au/census/guide-census-data/mesh-block-counts/2021/Mesh%20Block%20Counts%2C%202021.xlsx",
    "POA_2021_Alloc": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/POA_2021_AUST.xlsx",
    "POA_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/POA_2021_AUST_GDA2020_SHP.zip",
    "SA2_2021_AUST": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/SA2_2021_AUST.xlsx",
    "SA2_SEIFA": "https://www.abs.gov.au/statistics/people/people-and-communities/socio-economic-indexes-areas-seifa-australia/2021/Statistical%20Area%20Level%202%2C%20Indexes%2C%20SEIFA%202021.xlsx",
    "SA2_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/SA2_2021_AUST_SHP_GDA2020.zip",
    "SAL_2021_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/SAL_2021_AUST_GDA2020_SHP.zip",
    "MAT_PROC_DATASET": "https://raw.githubusercontent.com/matthewproctor/australianpostcodes/refs/heads/master/australian_postcodes.csv",
}

CER_FILES = [
    "sres-postcode-data-capacity-2011-to-present",
    "sres-postcode-data-installations-2011-to-present",
    "historical-accredited-power-stations-and-projects",
    "power-stations-and-projects-status",
]

BASE_DIRS = {
    "downloads": Path("downloads"),
    "extracted": Path("extracted"),
    "geojson": Path("geojson"),
    "normalized": Path("normalized"),
}

for path in BASE_DIRS.values():
    path.mkdir(parents=True, exist_ok=True)

PIPELINE_CONFIG = {
    "downloads": BASE_DIRS["downloads"],
    "normalized": BASE_DIRS["normalized"],
    "geojson": BASE_DIRS["geojson"],
    "extracted": BASE_DIRS["extracted"],
    "xls_extensions": CER_FILES,
    "zip_files": [
        "MB_2021_AUST_SHP_GDA2020.zip",
        "SAL_2021_AUST_GDA2020_SHP.zip",
        "SA2_2021_AUST_SHP_GDA2020.zip",
        "POA_2021_AUST_GDA2020_SHP.zip",
    ],
    "convert_shapefiles": True,
    "attach_centroids": [
        {
            "geojson_path": BASE_DIRS["geojson"] / "SA2_2021_AUST_GDA2020.geojson",
            "target_path": BASE_DIRS["normalized"]
            / "solar_installation_metrics_sa2.csv",
            "geojson_id_col": "SA2_CODE21",
            "target_id_col": "SA2_CODE_2021",
            "lat_col": "Latitude",
            "lng_col": "Longitude",
        }
    ],
}


def check_file_exists(fpath, error=True, context=""):
    if not Path(fpath).exists():
        msg = f"Required file missing: {fpath}"
        logging.error(f"{msg} | {context}")
        if error:
            raise FileNotFoundError(msg)


def project_to_espg3577(gdf):
    # Defensive: Project to Australian Albers (EPSG:3577) for area and centroid accuracy
    if gdf.crs is None or gdf.crs.to_epsg() != 3577:
        return gdf.to_crs(epsg=3577)
    else:
        return gdf


def attach_sa2_centroids_to_metrics(config):
    """
    Merges accurate lat/lng centroids and Albers area from SA2 GeoJSON into the metrics CSV.
    Updates and saves as 'solar_installation_metrics_with_seifa_sa2_with_centroids.csv'
    Ensures all region name columns are present by joining to the canonical allocation file.
    """

    metrics_csv = config["normalized"] / "solar_installation_metrics_with_seifa_sa2.csv"
    geojson_path = config["geojson"] / "SA2_2021_AUST_GDA2020.geojson"
    output_csv = (
        config["normalized"]
        / "solar_installation_metrics_with_seifa_sa2_with_centroids.csv"
    )
    alloc_path = config["normalized"] / "sa2_allocations.csv"
    # Use canonical source for name/label columns
    alloc = pd.read_csv(alloc_path, dtype=str)
    label_cols = [
        "SA2_CODE_2021",
        "SA2_NAME_2021",
        "STATE_NAME_2021",
        "SA3_NAME_2021",
        "SA4_NAME_2021",
        "LGA_NAME_2021",
    ]
    alloc = alloc[[c for c in label_cols if c in alloc.columns]].drop_duplicates(
        "SA2_CODE_2021"
    )

    metrics = pd.read_csv(metrics_csv, dtype=str)
    gdf = gpd.read_file(geojson_path)
    # Harmonize code fields
    metrics["SA2_CODE_2021"] = clean_code_series(metrics["SA2_CODE_2021"], 9)
    gdf["SA2_CODE_2021"] = clean_code_series(gdf["SA2_CODE21"], 9)

    gdf_proj = project_to_espg3577(gdf)

    # Compute centroids in projected CRS, then transform back to WGS84
    centroids_proj = gdf_proj.geometry.centroid
    centroids_wgs = gpd.GeoSeries(centroids_proj, crs="EPSG:3577").to_crs(epsg=4326)

    gdf["Longitude"] = centroids_wgs.x.round(6)
    gdf["Latitude"] = centroids_wgs.y.round(6)

    # AREA_ALBERS_SQKM extraction or computation
    if "AREA_ALBERS_SQKM" in gdf.columns:
        gdf["AREA_ALBERS_SQKM"] = pd.to_numeric(
            gdf["AREA_ALBERS_SQKM"], errors="coerce"
        )
    else:
        # Compute area in square kilometers using projected geometry (EPSG:3577, meters)
        gdf["AREA_ALBERS_SQKM"] = gdf_proj.geometry.area / 1_000_000

    centroids = gdf[
        ["SA2_CODE_2021", "Latitude", "Longitude", "AREA_ALBERS_SQKM"]
    ].copy()

    # Merge metrics with centroids, then with allocation names
    merged = pd.merge(metrics, centroids, on="SA2_CODE_2021", how="left")
    # Ensure ALL region name columns are present (by left join with alloc)
    merged = pd.merge(
        merged, alloc, on="SA2_CODE_2021", how="left", suffixes=("", "_alloc")
    )
    # If the column is missing, or has nulls, fill from alloc
    for col in label_cols:
        if col in merged.columns and f"{col}_alloc" in merged.columns:
            merged[col] = merged[col].combine_first(merged[f"{col}_alloc"])
        elif f"{col}_alloc" in merged.columns:
            merged[col] = merged[f"{col}_alloc"]

    # Compose columns for output (including new area field)
    out_cols = (
        ["SA2_CODE_2021", "Latitude", "Longitude", "AREA_ALBERS_SQKM"]
        + [col for col in label_cols if col != "SA2_CODE_2021"]
        + [col for col in metrics.columns if col not in label_cols]
    )
    out_cols = [c for c in out_cols if c in merged.columns]
    merged = merged[out_cols]

    merged = ensure_unique(merged, "SA2_CODE_2021", "metrics+centroids")
    write_table(
        output_csv, merged, join_key="SA2_CODE_2021", pre_merge_name="metrics+centroids"
    )
    logging.info(f"✅ Centroids, areas, and labels attached: {output_csv.resolve()}")
    return output_csv


def attach_centroids_to_df(
    data_frame, geojson_path, code_col, out_lat="Latitude", out_lng="Longitude"
):
    gdf = gpd.read_file(geojson_path)
    geojson_code_col = "SA2_CODE21"
    gdf[geojson_code_col] = gdf[geojson_code_col].astype(str)
    data_frame.loc[:, code_col] = data_frame[code_col].astype(str)

    # Project to projected CRS for centroid calculation
    gdf_proj = project_to_espg3577(gdf)

    centroids_proj = gdf_proj.geometry.centroid
    centroids_wgs = gpd.GeoSeries(centroids_proj, crs="EPSG:3577").to_crs(epsg=4326)

    gdf[out_lng] = centroids_wgs.x
    gdf[out_lat] = centroids_wgs.y

    # Merge by harmonized column names
    merged = data_frame.merge(
        gdf[[geojson_code_col, out_lat, out_lng]].rename(
            columns={geojson_code_col: code_col}
        ),
        on=code_col,
        how="left",
    )
    return merged


def open_json(p):
    with open(p, "r") as f:
        return json.load(f)


def merge_solar_metrics_with_geojson_sa2(
    csv_path: str, geojson_path: str, output_path: str
):
    """
    Merges the SEIFA+metrics+centroids CSV with SA2 geojson, outputs a cleaned GeoJSON for Tableau/Kepler.
    """
    solar_df = pd.read_csv(csv_path, dtype=str)
    features = open_json(geojson_path)["features"]
    valid_features = [f for f in features if f.get("geometry") is not None]
    properties = [f["properties"] for f in valid_features]
    geometries = [shape(f["geometry"]) for f in valid_features]
    geo_df = gpd.GeoDataFrame(properties, geometry=geometries)
    if geo_df.crs is None:
        geo_df = geo_df.set_crs("EPSG:4326")

    # Harmonize code columns
    geo_df["SA2_CODE_2021"] = clean_code_series(geo_df["SA2_CODE21"], 9)
    solar_df["SA2_CODE_2021"] = clean_code_series(solar_df["SA2_CODE_2021"], 9)

    # Merge
    merged = geo_df.merge(
        solar_df, on="SA2_CODE_2021", how="left", suffixes=("", "_csv")
    )

    # Always source names from CSV if available, otherwise fallback to GeoJSON (ABS)
    for col in [
        "SA2_NAME_2021",
        "STATE_NAME_2021",
        "LGA_NAME_2021",
        "SA3_NAME_2021",
        "SA4_NAME_2021",
        "GCCSA_NAME_2021",
    ]:
        col_csv = col + "_csv"
        if col not in merged.columns and col_csv in merged.columns:
            merged[col] = merged[col_csv]
        # If both exist, prefer CSV unless GeoJSON is non-null
        if col in merged.columns and col_csv in merged.columns:
            merged[col] = merged[col].combine_first(merged[col_csv])

    keep_columns = [
        "SA2_CODE_2021",
        "SA2_NAME_2021",
        "SA3_CODE_2021",
        "SA3_NAME_2021",
        "SA4_CODE_2021",
        "SA4_NAME_2021",
        "GCCSA_CODE_2021",
        "GCCSA_NAME_2021",
        "STATE_CODE_2021",
        "STATE_NAME_2021",
        "LGA_CODE_2021",
        "LGA_NAME_2021",
        "Population",
        "Dwelling_Count",
        "Total_Private_Dwellings",
        "Small_Solar_Installations",
        "Installations_Per_1000_Dwellings",
        "Latitude",
        "Longitude",
        # SEIFA
        "IRSD_SCORE",
        "IRSD_DECILE",
        "IRSAD_SCORE",
        "IRSAD_DECILE",
        "IER_SCORE",
        "IER_DECILE",
        "IEO_SCORE",
        "IEO_DECILE",
        "AREA_ALBERS_SQKM",
        "geometry",
    ]
    final_columns = [col for col in keep_columns if col in merged.columns]
    merged_clean = merged[final_columns].copy()

    # Defensive: ensure correct CRS
    if merged_clean.crs is None:
        merged_clean = merged_clean.set_crs("EPSG:4326")

    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    merged_clean.to_file(output_path, driver="GeoJSON")
    logging.info(f"✅ Merged and cleaned SA2 GeoJSON saved to: {output_path}")


def is_extracted(out_dir: Path, required_exts=None):
    """Returns True if out_dir exists and contains at least one file with required_exts."""
    if not out_dir.exists():
        return False
    if required_exts is None:
        # If no extensions required, any file means it's done
        return any(f.is_file() for f in out_dir.rglob("*"))
    files = [
        f
        for f in out_dir.rglob("*")
        if f.is_file() and f.suffix.lower() in required_exts
    ]
    return bool(files)


def extract_zip_safe(zip_path: Path, out_dir: Path, required_exts=None):
    time_counter = time.perf_counter()
    # Skip if already extracted unless force
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(zip_path, "r") as z:
            z.extractall(out_dir)
        if required_exts and not is_extracted(out_dir, required_exts):
            logging.warning(f"❌ Extraction may be incomplete: {zip_path}")
            return False, zip_path.name, time.perf_counter() - time_counter
        logging.info(
            f"🗜️ Extracted {zip_path.name} in {time.perf_counter() - time_counter:.2f} s"
        )
        return True, zip_path.name, time.perf_counter() - time_counter
    except Exception as ex:
        logging.error(f"❌ Failed to extract {zip_path}: {ex}")
        return False, zip_path.name, time.perf_counter() - time_counter


def extract_all_zip_archives_parallel(
    downloads_dir: Path,
    extracted_dir: Path,
    required_exts=None,
    folder_mode: str = "by_name",
    max_workers=4,
):
    """
    Extract all ZIP files in downloads_dir to extracted_dir, in parallel.
    Each ZIP extracts to a subfolder of extracted_dir named after the ZIP file (no extension).
    Only extracts if needed (idempotent).
    Shows tqdm progress, logs status.
    """
    zip_files = list(downloads_dir.glob("*.zip"))
    if not zip_files:
        logging.warning(f"🔍 No ZIP files found in {downloads_dir}")
        return

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        with tqdm(
            total=len(zip_files), desc="Extracting ZIPs", ncols=90, unit="zip"
        ) as pbar:
            future_to_zip = {}
            for zip_path in zip_files:
                folder_name = zip_path.stem if folder_mode == "by_name" else ""
                out_dir = extracted_dir / folder_name if folder_name else extracted_dir
                fut = executor.submit(
                    extract_zip_safe, zip_path, out_dir, required_exts
                )
                future_to_zip[fut] = zip_path
            for fut in as_completed(future_to_zip):
                fut.result()
                pbar.update(1)


def extract_all_zip_archives_step(config):
    extract_all_zip_archives_parallel(
        downloads_dir=config["downloads"],
        extracted_dir=config["extracted"],
        required_exts=[".shp", ".csv", ".xlsx"],
        folder_mode="by_name",
        max_workers=5,
    )


def convert_shapefiles_to_geojson_step(config):
    convert_shapefiles_to_geojson(
        search_dir=config["extracted"],
        geojson_dir=config["geojson"],
        expected_outputs={
            "MB_2021_AUST_GDA2020",
            "SAL_2021_AUST_GDA2020",
            "SA2_2021_AUST_GDA2020",
            "POA_2021_AUST_GDA2020",
        },
    )


def generate_normalized_demographic_allocation(config):
    sa2_file = config["downloads"] / "SA2_2021_AUST.xlsx"
    output_csv = config["normalized"] / "sa2_allocations.csv"
    data_frame = pd.read_excel(sa2_file, dtype=str)
    # Enforce uniqueness by join key before writing
    data_frame = ensure_unique(data_frame, "SA2_CODE_2021", "alloc")
    write_table(
        output_csv, data_frame, join_key="SA2_CODE_2021", pre_merge_name="alloc"
    )


# @skip_step_decorator("download_all_sources")
def download_all_sources(config):
    download_all(sources=SOURCE_URLS, download_dir=config["downloads"])


def extract_mb_population_from_counts_xlsx(config, min_population=1):
    mb_counts_path = config["downloads"] / "Mesh%20Block%20Counts%2C%202021.xlsx"
    output_csv = config["normalized"] / "mb_population.csv"

    if not mb_counts_path.exists():
        raise FileNotFoundError(
            f"Required file not found: {mb_counts_path}. Download mesh block counts first."
        )

    excel = pd.ExcelFile(mb_counts_path)
    sheet_candidates = [s for s in excel.sheet_names if "Table" in s]
    sheet_name = sheet_candidates[0]
    df_counts = excel.parse(sheet_name, header=6)
    df_counts = df_counts.rename(
        columns={
            "MB_CODE_2021": "MB_CODE_2021",
            "Dwelling": "MB_DWELLINGS",
            "Person": "MB_POP",
        }
    )
    df_counts["MB_POP"] = (
        pd.to_numeric(df_counts["MB_POP"], errors="coerce").fillna(0).astype(int)
    )
    df_counts["MB_DWELLINGS"] = (
        pd.to_numeric(df_counts["MB_DWELLINGS"], errors="coerce").fillna(0).astype(int)
    )
    df_counts = df_counts[df_counts["MB_POP"] >= min_population]
    df_counts.to_csv(output_csv, index=False)
    logging.info(f"✅ MB population written: {output_csv} ({len(df_counts)})")
    return df_counts


def spatial_point_in_polygon_join_wrapper(config):
    out_csv_path = config["normalized"] / "mb_sal_lookup.csv"
    if skip_if_exists(
        out_csv_path, log_prefix="spatial_point_in_polygon_join_wrapper: "
    ):
        return  # File exists, skip recompute

    mb_csv_path = config["normalized"] / "mb_population_with_centroids.csv"
    sal_geojson_path = config["geojson"] / "SAL_2021_AUST_GDA2020.geojson"
    spatial_point_in_polygon_join(
        str(mb_csv_path), str(sal_geojson_path), str(out_csv_path)
    )


def add_mb_centroids_to_population(config):
    mb_geojson = config["geojson"] / "MB_2021_AUST_GDA2020.geojson"
    pop_path = config["normalized"] / "mb_population.csv"
    output_csv = config["normalized"] / "mb_population_with_centroids.csv"

    if not mb_geojson.exists() or not pop_path.exists():
        raise FileNotFoundError("Required input missing for centroid calculation.")

    mb_gdf = gpd.read_file(mb_geojson)
    # mb_pop = pd.read_csv(pop_path, dtype={"MB_CODE_2021": str})

    # Project to Australian Albers (EPSG:3577) for centroids
    if mb_gdf.crs is None or mb_gdf.crs.to_epsg() != 3577:
        mb_gdf_proj = mb_gdf.to_crs(epsg=3577)
    else:
        mb_gdf_proj = mb_gdf

    # Compute centroids in projected CRS, reproject to WGS84 for output
    centroids_proj = mb_gdf_proj.geometry.centroid
    centroids_wgs = gpd.GeoSeries(centroids_proj, crs="EPSG:3577").to_crs(epsg=4326)

    mb_gdf["Longitude"] = centroids_wgs.x.round(6)
    mb_gdf["Latitude"] = centroids_wgs.y.round(6)
    centroids = (
        mb_gdf[["MB_CODE21", "Longitude", "Latitude"]]
        .rename(columns={"MB_CODE21": "MB_CODE_2021"})
        .copy()
    )
    mb_pop = pd.read_csv(pop_path, dtype={"MB_CODE_2021": str}).copy()
    out = mb_pop.merge(centroids, on="MB_CODE_2021", how="left")
    out.to_csv(output_csv, index=False)
    logging.info(f"✅ MB centroids merged: {output_csv} ({len(out)})")
    return out


def meshblock_crosswalk_step(config):
    """
    Generates a meshblock crosswalk table (MB_CODE_2021 → SA2, SAL, LGA, POA).
    Output: normalized/mb_crosswalk_complete.csv
    """
    mb_path = config["downloads"] / "MB_2021_AUST.xlsx"
    poa_path = config["downloads"] / "POA_2021_AUST.xlsx"
    lga_path = config["downloads"] / "LGA_2021_AUST.xlsx"
    sal_lookup = config["normalized"] / "mb_sal_lookup.csv"
    out_csv = config["normalized"] / "mb_crosswalk_complete.csv"

    if skip_if_exists(out_csv, log_prefix="meshblock_crosswalk_step: "):
        return out_csv

    # --- Read core meshblock allocation ---
    mb = pd.read_excel(mb_path, dtype=str)
    mb.columns = [c.strip().upper() for c in mb.columns]

    # --- Attach POA ---
    if "POA_CODE_2021" not in mb.columns:
        poa = pd.read_excel(poa_path, dtype=str)
        poa.columns = [c.strip().upper() for c in poa.columns]
        mb = mb.merge(
            poa[["MB_CODE_2021", "POA_CODE_2021"]], on="MB_CODE_2021", how="left"
        )

    # --- Attach LGA ---
    if "LGA_CODE_2021" not in mb.columns:
        lga = pd.read_excel(lga_path, dtype=str)
        lga.columns = [c.strip().upper() for c in lga.columns]
        mb = mb.merge(
            lga[["MB_CODE_2021", "LGA_CODE_2021"]], on="MB_CODE_2021", how="left"
        )

    # --- Attach SAL ---
    if "SAL_CODE_2021" not in mb.columns:
        if not sal_lookup.exists():
            raise FileNotFoundError(
                f"Required mb_sal_lookup.csv missing: run spatial_point_in_polygon_join first."
            )
        sal = pd.read_csv(sal_lookup, dtype=str)
        mb = mb.merge(
            sal[["MB_CODE_2021", "SAL_CODE_2021", "SAL_NAME_2021"]],
            on="MB_CODE_2021",
            how="left",
        )

    # --- Final Validation ---
    required = [
        "MB_CODE_2021",
        "SA2_CODE_2021",
        "SAL_CODE_2021",
        "LGA_CODE_2021",
        "POA_CODE_2021",
    ]
    for col in required:
        if col not in mb.columns:
            raise KeyError(f"mb_crosswalk_complete: missing column: {col}")

    mb[required].to_csv(out_csv, index=False)
    logging.info(f"✅ Meshblock crosswalk written: {out_csv.resolve()}")
    return out_csv


def convert_shapefile_to_geojson_batch(
    shp_file: Path, out_file: Path, chunk_size=100000
):
    gdf = gpd.read_file(shp_file)
    if gdf.crs is None:
        gdf = gdf.set_crs("EPSG:4326")

    with out_file.open("w", encoding="utf-8") as f:
        f.write('{"type": "FeatureCollection", "features": [\n')
        total_len = len(gdf)
        first_feature = True
        for chunk_start in range(0, total_len, chunk_size):
            chunk = gdf.iloc[chunk_start : chunk_start + chunk_size].copy()
            # Defensive: set CRS for each chunk
            if chunk.crs is None:
                chunk = chunk.set_crs("EPSG:4326")
            features_dict = json.loads(chunk.to_json())
            features = features_dict["features"]
            for feature in features:
                if not first_feature:
                    f.write(",\n")
                f.write(json.dumps(feature))
                first_feature = False
        f.write("\n]}")


def convert_shapefiles_to_geojson(
    search_dir: Path,
    geojson_dir: Path,
    expected_outputs: set[str] = None,
    chunk_size=100000,
    max_workers=10,
):
    # Defensive: Ensure chunk_size is scalar int
    if isinstance(chunk_size, list):
        chunk_size = chunk_size[0]
    if not isinstance(chunk_size, (int, float)):
        raise TypeError(
            f"❌ Invalid chunk_size: expected int or float, got {type(chunk_size)}"
        )
    chunk_size = int(chunk_size)

    geojson_dir.mkdir(parents=True, exist_ok=True)

    # Find all .shp files
    shp_files = list(search_dir.rglob("*.shp"))
    if expected_outputs:
        shp_files = [f for f in shp_files if f.stem in expected_outputs]
    if not shp_files:
        raise FileNotFoundError(f"No matching shapefiles found in {search_dir}")

    conversion_errors = []

    def is_valid_geojson(p: Path):
        if not p.exists() or p.stat().st_size < 100:
            return False
        try:
            js = open_json(p)
            return js.get("type") == "FeatureCollection" and "features" in js
        except Exception as feature_exception:
            logging.error(
                f"Geojson validity check failed due to missing or incorrect FeatureCollection",
                feature_exception,
            )
            return False

    def convert(shp_file: Path):
        out_file = geojson_dir / f"{shp_file.stem}.geojson"

        if is_valid_geojson(out_file):
            logging.info(
                f"⚡ Valid GeoJSON found, skipping conversion: {out_file.name}"
            )
            return
        try:
            gdf = gpd.read_file(shp_file)
            if len(gdf) > chunk_size:
                convert_shapefile_to_geojson_batch(
                    shp_file, out_file, chunk_size=chunk_size
                )
            else:
                gdf.to_file(out_file, driver="GeoJSON")
            logging.info(
                f"🗺️ Converted {shp_file.name} → {out_file.name} ({len(gdf)} features)"
            )
        except Exception as shape_file_exception:
            logging.info(
                f"❌ Failed conversion: {shp_file} → {out_file}, Error: {shape_file_exception}"
            )
            conversion_errors.append((shp_file, str(shape_file_exception)))

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        list(
            tqdm(
                executor.map(convert, shp_files),
                total=len(shp_files),
                desc="Converting to GeoJSON",
                ncols=90,
                unit="file",
            )
        )

    if conversion_errors:
        logging.warning(f"⚠️ {len(conversion_errors)} shapefile(s) failed to convert.")


def download_all(
    sources: dict,
    download_dir: Path,
    max_retries: int = 5,
):
    def is_valid_zip(p: Path) -> bool:
        try:
            with zipfile.ZipFile(p, "r") as z:
                return z.testzip() is None
        except Exception as zip_exception:
            logging.error(f"Attempt to extract failed", zip_exception)
            return False

    def get_session() -> requests.Session:
        s = requests.Session()
        s.mount(
            "https://",
            HTTPAdapter(
                max_retries=Retry(
                    total=3,
                    backoff_factor=1,
                    status_forcelist=[429, 500, 502, 503, 504],
                )
            ),
        )
        return s

    session = get_session()

    tasks = []
    for label, url in sources.items():
        parsed_url = urlparse(url)
        filename = download_dir / Path(parsed_url.path).name
        tasks.append((label, url, filename))

    total = len(tasks)
    with tqdm(total=total, desc="Downloading files", ncols=90, unit="file") as pbar:
        for i, (label, url, filename) in enumerate(tasks, start=1):
            for attempt in range(1, max_retries + 1):
                try:
                    response = session.get(url, stream=True, timeout=60)
                    response.raise_for_status()
                    with open(filename, "wb") as f:
                        for chunk in response.iter_content(chunk_size=8192):
                            f.write(chunk)
                    if filename.suffix.lower() == ".zip" and not is_valid_zip(filename):
                        raise IOError("Downloaded ZIP is corrupt or incomplete.")
                    break
                except Exception as file_exception:
                    logging.info(
                        f"⚠️ Attempt {attempt} failed for {filename.name}: {e}",
                        file_exception,
                    )
                    if filename.exists():
                        try:
                            filename.unlink()
                        except Exception as cleanup_err:
                            logging.info(
                                f"⚠️ Could not remove failed file: {cleanup_err}",
                                file_exception,
                            )
                    time.sleep(2 * attempt)
            else:
                logging.info(
                    f"❌ Exhausted retries for: {filename.name}", file_exception
                )
                raise RuntimeError(f"Failed to download valid file from: {url}")
            pbar.update(1)


def ensure_xls_extensions(config):
    download_dir = config["downloads"]
    base_names = CER_FILES
    for base in base_names:
        f_no_ext = download_dir / base
        f_ext = download_dir / (base + ".xls")
        if f_no_ext.exists() and not f_ext.exists():
            f_no_ext.rename(f_ext)
            logging.debug(f"📝 Renamed {f_no_ext.name} -> {f_ext.name}")
        elif not f_no_ext.exists() and not f_ext.exists():
            logging.warning(f"⚠️ Missing both {f_no_ext.name} and {f_ext.name}")


# -------------------------------------------------------------------
# Util: Standardized Table Write with Diagnostics
def write_table(
    filepath, data_frame, filetype="csv", join_key=None, pre_merge_name=None
):
    dirpath = os.path.dirname(filepath)
    temp_name = None
    # Diagnostics: enforce uniqueness before save if join_key provided
    if join_key:
        if not data_frame[join_key].is_unique:
            logging.warning(
                f"⚠️ [{pre_merge_name or filepath}] has duplicates on {join_key}: Fixing by keeping first occurrence."
            )
            data_frame = data_frame.drop_duplicates(subset=[join_key], keep="first")
        assert data_frame[
            join_key
        ].is_unique, f"{filepath}: not unique by {join_key} after deduplication!"
    try:
        with tempfile.NamedTemporaryFile(
            "w", delete=False, dir=dirpath, suffix=".tmp"
        ) as tf:
            temp_name = tf.name
            if filetype == "csv":
                data_frame.to_csv(tf, index=False)
            elif filetype == "parquet":
                data_frame.to_parquet(tf, index=False)
            elif filetype == "json":
                data_frame.to_json(tf, orient="records")
            elif filetype == "xlsx":
                data_frame.to_excel(tf, index=False)
            else:
                raise ValueError(f"Unsupported filetype: {filetype}")
            tf.flush()
            os.fsync(tf.fileno())
        os.replace(temp_name, filepath)
    except Exception as file_write_exception:
        if temp_name and os.path.exists(temp_name):
            os.unlink(temp_name)
        logging.error(
            f"❌ Failed to write {filepath}: {file_write_exception}\n{traceback.format_exc()}"
        )
    if join_key:
        logging.info(
            f"📝 {filepath}: {join_key} unique values: {data_frame[join_key].nunique()}, Rows: {len(data_frame)}"
        )
        # noinspection DuplicatedCode
        if "Population" in data_frame.columns:
            logging.info(
                f"📝 {filepath}: Population sum: {data_frame['Population'].astype(float).sum():,.0f}"
            )
        if "Dwelling_Count" in data_frame.columns:
            logging.info(
                f"📝 {filepath}: Dwellings sum: {data_frame['Dwelling_Count'].astype(float).sum():,.0f}"
            )
        if "Small_Solar_Installations" in data_frame.columns:
            logging.info(
                f"📝 {filepath}: Solar Installations sum: {data_frame['Small_Solar_Installations'].astype(float).sum():,.0f}"
            )


# -------------------------------------------------------------------
# Util: Pre/Post-merge diagnostics and collapse
def ensure_unique(data_frame, key, name):
    """Enforces uniqueness, logs, collapses as needed."""
    if not data_frame[key].is_unique:
        logging.warning(
            f"⚠️ [{name}] has duplicates on {key}: Fixing by keeping first occurrence."
        )
        data_frame = data_frame.drop_duplicates(subset=[key], keep="first")
    assert data_frame[key].is_unique, f"{name} not unique by {key} after deduplication!"
    return data_frame


def merge_unique(left, right, on, left_name, right_name, result_name, how="left"):
    left = ensure_unique(left, on, left_name)
    right = ensure_unique(right, on, right_name)
    merged = left.merge(right, on=on, how=how)
    # After merge: enforce collapse
    if not merged[on].is_unique:
        logging.warning(
            f"⚠️ [{result_name}] has duplicates on {on}: Fixing by keeping first occurrence."
        )
        merged = merged.groupby(on, as_index=False).first()
    assert merged[
        on
    ].is_unique, f"{result_name} not unique by {on} after merge/collapse!"
    return merged


# -------------------------------------------------------------------
# Patch for all merge operations: always deduplicate and diagnose
def merge_and_log(left, right, on, left_name, right_name, result_name, how="left"):
    merged = merge_unique(left, right, on, left_name, right_name, result_name, how=how)
    # noinspection DuplicatedCode
    if "Population" in merged.columns:
        logging.info(
            f"📝 {result_name}: Population sum: {merged['Population'].astype(float).sum():,.0f}"
        )
    if "Dwelling_Count" in merged.columns:
        logging.info(
            f"📝 {result_name}: Dwellings sum: {merged['Dwelling_Count'].astype(float).sum():,.0f}"
        )
    if "Small_Solar_Installations" in merged.columns:
        logging.info(
            f"📝 {result_name}: Solar Installations sum: {merged['Small_Solar_Installations'].astype(float).sum():,.0f}"
        )
    return merged


def meshblock_crosswalk(
    config,
    required_geos=None,
):
    if required_geos is None:
        required_geos = [
            "SA2_CODE_2021",
            "POA_CODE_2021",
            "LGA_CODE_2021",
            "SAL_CODE_2021",
        ]
    mb_path = config["downloads"] / "MB_2021_AUST.xlsx"
    check_file_exists(mb_path, context="meshblock_crosswalk")
    data_frame = pd.read_excel(mb_path, dtype=str)
    data_frame.columns = [c.strip().upper() for c in data_frame.columns]
    # If any geo code is missing, try to patch it from other sources
    patched = False
    if "POA_CODE_2021" not in data_frame.columns:
        poa_path = config["downloads"] / "POA_2021_AUST.xlsx"
        check_file_exists(poa_path, context="meshblock_crosswalk-POA")
        poa_df = pd.read_excel(poa_path, dtype=str)
        poa_df.columns = [c.strip().upper() for c in poa_df.columns]
        if {"MB_CODE_2021", "POA_CODE_2021"}.issubset(poa_df.columns):
            data_frame = data_frame.merge(
                poa_df[["MB_CODE_2021", "POA_CODE_2021"]], on="MB_CODE_2021", how="left"
            )
            patched = True
        else:
            logging.warning("POA_2021_AUST.xlsx missing expected columns.")
    if "LGA_CODE_2021" not in data_frame.columns:
        lga_path = config["downloads"] / "LGA_2021_AUST.xlsx"
        check_file_exists(lga_path, context="meshblock_crosswalk-LGA")
        lga_df = pd.read_excel(lga_path, dtype=str)
        lga_df.columns = [c.strip().upper() for c in lga_df.columns]
        if {"MB_CODE_2021", "LGA_CODE_2021"}.issubset(lga_df.columns):
            data_frame = data_frame.merge(
                lga_df[["MB_CODE_2021", "LGA_CODE_2021"]], on="MB_CODE_2021", how="left"
            )
            patched = True
        else:
            logging.warning("LGA_2021_AUST.xlsx missing expected columns.")
    if "SAL_CODE_2021" not in data_frame.columns:
        mb_sal_lookup = config["normalized"] / "mb_sal_lookup.csv"
        check_file_exists(mb_sal_lookup, context="meshblock_crosswalk-SAL")
        sal_df = pd.read_csv(mb_sal_lookup, dtype=str)
        if {"MB_CODE_2021", "SAL_CODE_2021"}.issubset(sal_df.columns):
            data_frame = data_frame.merge(
                sal_df[["MB_CODE_2021", "SAL_CODE_2021", "SAL_NAME_2021"]],
                on="MB_CODE_2021",
                how="left",
            )
            patched = True
        else:
            logging.warning("mb_sal_lookup.csv missing expected columns.")
    # Final check
    missing = [geo for geo in required_geos if geo not in data_frame.columns]
    if missing:
        raise KeyError(
            f"meshblock_crosswalk: Still missing required geographies: {missing}"
        )
    out_csv = config["normalized"] / "mb_crosswalk_complete.csv"
    data_frame[required_geos + ["MB_CODE_2021"]].to_csv(out_csv, index=False)
    logging.info(
        f"✅ Meshblock crosswalk written: {out_csv.resolve()} | Patched: {patched}"
    )
    return data_frame


def clean_code_series(series, expected_length):
    """
    Cleans a _CODE series to canonical ABS format:
    - Only numeric codes of the expected length are kept/padded.
    - Anything else is set to <pd.NA>.
    """
    ser = pd.Series(series).astype(str).str.strip()
    # Set all-nan or non-numeric to NA
    is_numeric = ser.str.match(r"^\d+$")
    ser[~is_numeric] = pd.NA
    # zfill only valid numeric and not NA
    ser[is_numeric] = ser[is_numeric].str.zfill(expected_length)
    # Anything not matching expected length set to NA
    ser[ser.str.len() != expected_length] = pd.NA
    return ser


def generate_postcode_sa2_allocation(config):
    """
    Creates postcode→SA2 allocation fractions using meshblock-to-SA2 and meshblock-to-POA crosswalks.
    Output: postcode_sa2_allocation.csv
    """
    mb_sa2_path = config["downloads"] / "MB_2021_AUST.xlsx"
    poa_path = config["downloads"] / "POA_2021_AUST.xlsx"
    output_csv = config["normalized"] / "postcode_sa2_allocation.csv"

    # --- Load meshblock→SA2 crosswalk ---
    mb_sa2 = pd.read_excel(mb_sa2_path, dtype=str)
    if not {"MB_CODE_2021", "SA2_CODE_2021"}.issubset(mb_sa2.columns):
        raise KeyError(
            f"MB_2021_AUST.xlsx missing required columns: {mb_sa2.columns.tolist()}"
        )

    # --- Load meshblock→POA crosswalk ---
    poa = pd.read_excel(poa_path, dtype=str)
    if not {"MB_CODE_2021", "POA_CODE_2021"}.issubset(poa.columns):
        raise KeyError(
            f"POA_2021_AUST.xlsx missing required columns: {poa.columns.tolist()}"
        )

    # --- Merge on meshblock code ---
    merged = mb_sa2[["MB_CODE_2021", "SA2_CODE_2021"]].merge(
        poa[["MB_CODE_2021", "POA_CODE_2021"]], on="MB_CODE_2021", how="inner"
    )

    # --- Remove meshblocks without valid POA or SA2 codes ---
    merged = merged[merged["POA_CODE_2021"].notna() & merged["SA2_CODE_2021"].notna()]
    merged["POA_CODE_2021"] = merged["POA_CODE_2021"].astype(str).str.zfill(4)
    # merged["SA2_CODE_2021"] = merged["SA2_CODE_2021"].astype(str).str.zfill(9)
    merged["SA2_CODE_2021"] = clean_code_series(merged["SA2_CODE_2021"], 9)

    # --- Group: meshblock count per (POA, SA2), then per POA ---
    count_df = (
        merged.groupby(["POA_CODE_2021", "SA2_CODE_2021"])
        .size()
        .reset_index(name="meshblock_count")
    )
    poa_totals = (
        count_df.groupby("POA_CODE_2021")["meshblock_count"]
        .sum()
        .reset_index(name="total_meshblocks")
    )

    # --- Merge to compute allocation fraction ---
    alloc = count_df.merge(poa_totals, on="POA_CODE_2021")
    alloc["allocation_fraction"] = alloc["meshblock_count"] / alloc["total_meshblocks"]

    # --- Defensive: drop zero-fraction and normalize ---
    alloc = alloc[alloc["allocation_fraction"] > 0]
    alloc = alloc[["POA_CODE_2021", "SA2_CODE_2021", "allocation_fraction"]].copy()
    alloc = alloc.rename(
        columns={"POA_CODE_2021": "POSTCODE"}
    )  # For compatibility with rest of pipeline

    # --- Check and log ---
    total_rows = len(alloc)
    if (
        not alloc.groupby("POSTCODE")["allocation_fraction"]
        .sum()
        .between(0.99, 1.01)
        .all()
    ):
        failed = alloc.groupby("POSTCODE")["allocation_fraction"].sum()
        failed = failed[(failed < 0.99) | (failed > 1.01)]
        logging.warning(
            f"Allocation fractions do not sum to 1 for postcodes: {failed.index.tolist()}"
        )
    logging.info(
        f"✅ postcode_sa2_allocation.csv generated: {output_csv} ({total_rows} rows)"
    )
    alloc = ensure_unique(alloc, "SA2_CODE_2021", "alloc")
    write_table(output_csv, alloc, join_key="SA2_CODE_2021", pre_merge_name="alloc")
    return output_csv


def add_lga_crosswalk_to_allocations(config):
    sa2_alloc_path = config["normalized"] / "sa2_allocations.csv"
    mb_sa2_path = config["downloads"] / "MB_2021_AUST.xlsx"
    lga_alloc_path = config["downloads"] / "LGA_2021_AUST.xlsx"
    output_path = config["normalized"] / "sa2_allocations.csv"

    def validate_excel_file(p, context="", min_bytes=1024, must_have_sheets=None):
        """Check file exists, is a valid Excel, and optionally has required sheets."""
        p = Path(p)
        if not p.exists():
            raise FileNotFoundError(f"[{context}] File not found: {p}")
        if p.stat().st_size < min_bytes:
            raise IOError(f"[{context}] File too small or likely incomplete: {p}")
        try:
            excel = pd.ExcelFile(p)
            if must_have_sheets:
                missing = [s for s in must_have_sheets if s not in excel.sheet_names]
                if missing:
                    raise ValueError(f"[{context}] Missing required sheets: {missing}")
            excel.close()
        except Exception as excel_exception:
            raise IOError(f"[{context}] Cannot read Excel: {p}\n{excel_exception}")

    # --- Robust file validation ---
    validate_excel_file(mb_sa2_path, "add_lga_crosswalk_to_allocations:MB")
    validate_excel_file(lga_alloc_path, "add_lga_crosswalk_to_allocations:LGA")

    # --- Read files after validation ---
    mb_sa2 = pd.read_excel(mb_sa2_path, dtype=str)
    mb_lga = pd.read_excel(lga_alloc_path, dtype=str)

    # --- Column normalization ---
    for data_frame in (mb_sa2, mb_lga):
        for c in data_frame.columns:
            data_frame[c] = data_frame[c].str.strip()

    cross = mb_sa2[["MB_CODE_2021", "SA2_CODE_2021"]].merge(
        mb_lga[["MB_CODE_2021", "LGA_CODE_2021", "LGA_NAME_2021"]],
        on="MB_CODE_2021",
        how="left",
    )

    # Output all MB crosswalks for transparency
    cross_count = (
        cross.groupby(["SA2_CODE_2021", "LGA_CODE_2021", "LGA_NAME_2021"])
        .size()
        .reset_index(name="MB_Count")
    )
    cross_count.to_csv(
        config["normalized"] / "sa2_lga_meshblock_overlap.csv", index=False
    )

    # Dominant LGA per SA2 (mode)
    lga_mode = (
        cross.groupby("SA2_CODE_2021")["LGA_CODE_2021"]
        .agg(lambda x: x.mode().iloc[0] if not x.mode().empty else pd.NA)
        .reset_index()
    )
    lga_name = (
        cross.groupby("SA2_CODE_2021")["LGA_NAME_2021"]
        .agg(lambda x: x.mode().iloc[0] if not x.mode().empty else pd.NA)
        .reset_index()
    )
    lga_cross = lga_mode.merge(lga_name, on="SA2_CODE_2021", how="left")

    sa2_alloc = pd.read_csv(sa2_alloc_path, dtype=str)
    sa2_alloc = sa2_alloc.merge(lga_cross, on="SA2_CODE_2021", how="left")
    n_missing = sa2_alloc["LGA_CODE_2021"].isna().sum()

    if n_missing > 0:
        logging.warning(
            f"⚠️ {n_missing} SA2s in allocations have no dominant LGA mapping."
        )

    sa2_alloc = ensure_unique(sa2_alloc, "SA2_CODE_2021", "alloc+LGA")
    write_table(
        output_path, sa2_alloc, join_key="SA2_CODE_2021", pre_merge_name="alloc+LGA"
    )
    return output_path


def join_seifa_metrics(
    main_df: pd.DataFrame,
    seifa_df: pd.DataFrame,
    seifa_value_cols: list = None,
    diagnostics: bool = True,
) -> pd.DataFrame:
    def get_sa2_code_column(data_frame):
        for col in ("SA2_CODE_2021", "SA2_CODE"):
            if col in data_frame.columns:
                return col
        raise KeyError(
            f"Neither 'SA2_CODE_2021' nor 'SA2_CODE' found in columns: {data_frame.columns}"
        )

    # --- Dynamically resolve join columns
    join_key_main = get_sa2_code_column(main_df)
    join_key_seifa = get_sa2_code_column(seifa_df)

    if seifa_value_cols is None:
        seifa_value_cols = [col for col in seifa_df.columns if col != join_key_seifa]

    enriched = pd.merge(
        main_df,
        seifa_df[[join_key_seifa] + seifa_value_cols],
        left_on=join_key_main,
        right_on=join_key_seifa,
        how="left",
    )

    if diagnostics:
        missing = enriched[enriched[seifa_value_cols[0]].isna()]
        if not missing.empty:
            logging.warning(
                f"⚠️ SEIFA join failed for {len(missing)} rows on key {join_key_main}"
            )
    return enriched


def generate_seifa_sa2_2021(config):
    seifa_xlsx = (
        config["downloads"]
        / "Statistical%20Area%20Level%202%2C%20Indexes%2C%20SEIFA%202021.xlsx"
    )
    output_csv = config["normalized"] / "seifa_sa2_2021.csv"
    data_frame = pd.read_excel(seifa_xlsx, sheet_name="Table 1", header=5, dtype=str)
    original_columns = data_frame.columns.tolist()
    expected_columns = {
        "SA2_CODE_2021": original_columns[0],
        "SA2_NAME": original_columns[1],
        "IRSD_SCORE": original_columns[2],
        "IRSD_DECILE": original_columns[3],
        "IRSAD_SCORE": original_columns[4],
        "IRSAD_DECILE": original_columns[5],
        "IER_SCORE": original_columns[6],
        "IER_DECILE": original_columns[7],
        "IEO_SCORE": original_columns[8],
        "IEO_DECILE": original_columns[9],
        "Population": original_columns[10],
    }
    data_frame = data_frame[list(expected_columns.values())]
    data_frame.columns = list(expected_columns.keys())
    data_frame["SA2_CODE_2021"] = data_frame["SA2_CODE_2021"].astype(str).str.zfill(9)
    for col in data_frame.columns:
        if col != "SA2_CODE_2021" and col != "SA2_NAME":
            data_frame[col] = pd.to_numeric(data_frame[col], errors="coerce")

    data_frame = data_frame[data_frame["Population"] > 0]
    data_frame = data_frame[data_frame["SA2_CODE_2021"].notnull()]
    data_frame = data_frame.drop(columns=["SA2_NAME"])
    data_frame = ensure_unique(data_frame, "SA2_CODE_2021", "seifa")
    write_table(
        output_csv, data_frame, join_key="SA2_CODE_2021", pre_merge_name="seifa"
    )
    logging.info(f"✅ SA2 SEIFA parsed and corrected: {output_csv} ({len(data_frame)})")
    return data_frame


def merge_solar_metrics_with_geojson(csv_path, geojson_path, output_path):
    solar_df = pd.read_csv(csv_path)
    geojson_data = open_json(geojson_path)
    features = geojson_data["features"]
    valid_features = [f for f in features if f.get("geometry") is not None]
    properties = [f["properties"] for f in valid_features]
    geometries = [shape(f["geometry"]) for f in valid_features]
    geo_df = gpd.GeoDataFrame(properties, geometry=geometries)
    geo_df["SA1_CODE_2021"] = (
        geo_df["SA1_CODE21"].astype(str).str.zfill(11)
        if "SA1_CODE21" in geo_df.columns
        else geo_df.iloc[:, 0].astype(str).str.zfill(11)
    )
    solar_df["SA1_CODE_2021"] = solar_df["SA1_CODE_2021"].astype(str).str.zfill(11)
    merged = geo_df.merge(solar_df, on="SA1_CODE_2021", how="left")

    # Keep only core codes, names, totals, SEIFA, geometry
    final_columns = [
        "SA1_CODE_2021",
        "SA2_CODE_2021",
        "SA2_NAME_2021",
        "SA3_CODE_2021",
        "SA3_NAME_2021",
        "SA4_CODE_2021",
        "SA4_NAME_2021",
        "LGA_CODE_2021",
        "LGA_NAME_2021",
        "GCCSA_CODE_2021",
        "GCCSA_NAME_2021",
        "STATE_CODE_2021",
        "STATE_NAME_2021",
        "Population",
        "Dwelling_Count",
        "Small_Solar_Installations",
        "Installations_Per_1000_Dwellings",
        "IRSD_DECILE",
        "IRSAD_DECILE",
        "IER_DECILE",
        "IEO_DECILE",
        "Latitude",
        "Longitude",
        "geometry",
    ]
    # Only include columns that are present in the merged dataframe
    final_columns = [col for col in final_columns if col in merged.columns]
    merged_clean = merged[final_columns].copy()

    # Export as GeoJSON
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    if merged_clean.crs is None:
        merged_clean = merged_clean.set_crs("EPSG:4326")
    merged_clean.to_file(output_path, driver="GeoJSON")

    print(f"✅ Merged and cleaned GeoJSON saved to: {output_path}")


def spatial_point_in_polygon_join(mb_csv_path, sal_geojson_path, out_csv_path):
    target_crs = "EPSG:3577"
    start_time = time.time()
    logging.info("⏳ Starting spatial join: MB → SAL")

    # --- Load MB centroids ---
    if mb_csv_path.endswith(".csv"):
        mb_df = pd.read_csv(mb_csv_path, dtype=str)
        for col in ["Longitude", "Latitude"]:
            if col not in mb_df.columns:
                raise ValueError(f"❌ Column {col} missing from MB CSV.")
        mb_df["Longitude"] = pd.to_numeric(mb_df["Longitude"], errors="coerce")
        mb_df["Latitude"] = pd.to_numeric(mb_df["Latitude"], errors="coerce")
        mb_df = mb_df.dropna(subset=["Longitude", "Latitude"])
        mb_gdf = gpd.GeoDataFrame(
            mb_df,
            geometry=[Point(xy) for xy in zip(mb_df["Longitude"], mb_df["Latitude"])],
            crs="EPSG:4326",
        )
        mb_code_col = "MB_CODE_2021" if "MB_CODE_2021" in mb_df.columns else "MB_CODE21"
    else:
        mb_gdf = gpd.read_file(mb_csv_path)
        mb_code_col = (
            "MB_CODE_2021" if "MB_CODE_2021" in mb_gdf.columns else "MB_CODE21"
        )

    logging.info(f"📍 Loaded {len(mb_gdf)} meshblock points")

    # --- Load SAL polygons ---
    sal_gdf = gpd.read_file(sal_geojson_path)
    sal_code_col = next((col for col in sal_gdf.columns if "SAL_CODE" in col), None)
    sal_name_col = next((col for col in sal_gdf.columns if "SAL_NAME" in col), None)
    if not sal_code_col or not sal_name_col:
        raise Exception("❌ SAL code/name columns not found!")

    # Reproject to target CRS
    if mb_gdf.crs != target_crs:
        mb_gdf = mb_gdf.to_crs(target_crs)
    if sal_gdf.crs != target_crs:
        sal_gdf = sal_gdf.to_crs(target_crs)

    logging.info(f"🌐 CRS transformed to {target_crs}")

    # Ensure geometry is Points
    if not all(mb_gdf.geometry.type == "Point"):
        mb_gdf["geometry"] = mb_gdf.geometry.centroid

    logging.info("🔄 Executing spatial join (within)...")

    # Perform spatial join
    joined = gpd.sjoin(
        mb_gdf[[mb_code_col, "geometry"]],
        sal_gdf[[sal_code_col, sal_name_col, "geometry"]],
        how="left",
        predicate="within",
    )

    matched = joined["index_right"].notna().sum()
    total = len(joined)
    unmatched = total - matched

    logging.info(
        f"✅ Spatial join complete: {matched:,} matched, {unmatched:,} unmatched"
    )

    # Rename and export
    joined = joined.rename(
        columns={sal_code_col: "SAL_CODE_2021", sal_name_col: "SAL_NAME_2021"}
    )
    joined[[mb_code_col, "SAL_CODE_2021", "SAL_NAME_2021"]].to_csv(
        out_csv_path, index=False
    )

    elapsed = time.time() - start_time
    logging.info(f"📦 MB–SAL join saved: {out_csv_path}")
    logging.info(f"⏱️ Spatial join duration: {elapsed:.2f} seconds")


def patch_mb_allocations_with_sal(config):
    mb_path = config["downloads"] / "MB_2021_AUST.xlsx"
    mb_df = pd.read_excel(mb_path, dtype=str)
    mb_df.columns = [c.strip().upper() for c in mb_df.columns]  # Normalize!

    # --- Patch POA_CODE_2021 if missing ---
    if "POA_CODE_2021" not in mb_df.columns:
        poa_path = config["downloads"] / "POA_2021_AUST.xlsx"
        if not poa_path.exists():
            raise FileNotFoundError(f"Required {poa_path} for POA patch is missing.")
        poa_df = pd.read_excel(poa_path, dtype=str)
        poa_df.columns = [c.strip().upper() for c in poa_df.columns]
        if {"MB_CODE_2021", "POA_CODE_2021"}.issubset(poa_df.columns):
            poa_map = poa_df[["MB_CODE_2021", "POA_CODE_2021"]].drop_duplicates()
            mb_df = mb_df.merge(poa_map, on="MB_CODE_2021", how="left")
        else:
            raise KeyError(
                "POA_2021_AUST.xlsx is missing expected columns for POA join."
            )

    # --- Patch LGA_CODE_2021 if missing ---
    if "LGA_CODE_2021" not in mb_df.columns:
        lga_path = config["downloads"] / "LGA_2021_AUST.xlsx"
        if not lga_path.exists():
            raise FileNotFoundError(f"Required {lga_path} for LGA patch is missing.")
        lga_df = pd.read_excel(lga_path, dtype=str)
        lga_df.columns = [c.strip().upper() for c in lga_df.columns]
        if {"MB_CODE_2021", "LGA_CODE_2021"}.issubset(lga_df.columns):
            lga_map = lga_df[["MB_CODE_2021", "LGA_CODE_2021"]].drop_duplicates()
            mb_df = mb_df.merge(lga_map, on="MB_CODE_2021", how="left")
        else:
            raise KeyError(
                "LGA_2021_AUST.xlsx is missing expected columns for LGA join."
            )

    # --- Patch SAL_CODE_2021 if missing, using mb_sal_lookup.csv ---
    if "SAL_CODE_2021" not in mb_df.columns:
        mb_sal_lookup = config["normalized"] / "mb_sal_lookup.csv"
        if not mb_sal_lookup.exists():
            raise FileNotFoundError(
                "mb_sal_lookup.csv not found; run spatial_point_in_polygon_join first."
            )
        sal_df = pd.read_csv(mb_sal_lookup, dtype=str)
        attach_cols = [
            col for col in ["SAL_CODE_2021", "SAL_NAME_2021"] if col in sal_df.columns
        ]
        mb_df = mb_df.merge(
            sal_df[["MB_CODE_2021"] + attach_cols], on="MB_CODE_2021", how="left"
        )

    # Write back (overwrite) the allocation file
    mb_df.to_excel(mb_path, index=False)
    logging.info(
        f"✅ MB allocation file patched with POA, LGA, and SAL codes: {mb_path}"
    )


def integrate_sa2_seifa_to_sa2(config):
    seifa_path = config["normalized"] / "seifa_sa2_2021.csv"
    metrics_path = config["normalized"] / "solar_installation_metrics_sa2.csv"
    alloc_path = config["normalized"] / "sa2_allocations.csv"
    output_path = config["normalized"] / "solar_installation_metrics_with_seifa_sa2.csv"
    # Read all, enforce unique
    seifa = pd.read_csv(seifa_path, dtype=str)
    metrics = pd.read_csv(metrics_path, dtype=str)
    alloc = pd.read_csv(alloc_path, dtype=str)
    for data_frame, name in [(seifa, "seifa"), (metrics, "metrics"), (alloc, "alloc")]:
        ensure_unique(data_frame, "SA2_CODE_2021", name)
    # Merge pattern
    merged = merge_and_log(
        alloc, metrics, "SA2_CODE_2021", "alloc", "metrics", "alloc+metrics"
    )
    merged = merge_and_log(
        merged, seifa, "SA2_CODE_2021", "alloc+metrics", "seifa", "alloc+metrics+seifa"
    )
    # Collapse population columns
    pop_cols = [c for c in merged.columns if c.lower().startswith("population")]
    if (
        "Population" not in merged.columns
        and "Population_x" in pop_cols
        and "Population_y" in pop_cols
    ):
        merged["Population"] = (
            pd.to_numeric(merged["Population_x"], errors="coerce").fillna(0).astype(int)
        )
        merged.drop(["Population_x", "Population_y"], axis=1, inplace=True)
    # Remove residual _x/_y
    drop_cols = [c for c in merged.columns if c.endswith("_x") or c.endswith("_y")]
    if drop_cols:
        merged.drop(drop_cols, axis=1, inplace=True)
    # Compose columns for final output
    keep = [
        "SA2_CODE_2021",
        "SA2_NAME_2021",
        "STATE_NAME_2021",
        "LGA_NAME_2021",
        "Population",
        "Total_Private_Dwellings",
        "Small_Solar_Installations",
        "Installations_Per_1000_Dwellings",
    ]
    seifa_decile_cols = [c for c in merged.columns if c.endswith("_DECILE")]
    final_cols = keep + seifa_decile_cols
    final_cols = [c for c in final_cols if c in merged.columns]
    merged = merged[final_cols]
    write_table(
        output_path,
        merged,
        join_key="SA2_CODE_2021",
        pre_merge_name="alloc+metrics+seifa",
    )
    logging.info(f"✅ SEIFA-integrated metrics written: {output_path.resolve()}")


def generate_demographic_profile_sa2(config):
    """
    Generates the SA2 demographic profile using canonical population and dwellings,
    preventing double-counting from G01/G36 breakdown rows.
    Guarantees: one row per SA2, no matter the breakdowns in source.
    """

    extract_dir = config["extracted"] / "2021_GCP_all_for_AUS_short-header"
    output_csv = config["normalized"] / "sa2_demographics.csv"
    sa2_base = extract_dir / "2021 Census GCP All Geographies for AUS" / "SA2"
    if not sa2_base.exists() or not list(sa2_base.glob("*")):
        sa2_base = (
            extract_dir / "2021 Census GCP All Geographies for AUS" / "SA2" / "AUS"
        )

    def find_gxx_file(base, table_id):
        patterns = [
            f"2021Census_{table_id}_AUST_SA2.csv",
            f"2021Census_{table_id}*_AUST_SA2.csv",
        ]
        for pattern in patterns:
            matches = list(base.rglob(pattern))
            if matches:
                return matches[0]
        candidates = list(base.rglob("2021Census_*_AUST_SA2.csv"))
        logging.error(f"Available SA2 census tables: {[f.name for f in candidates]}")
        raise FileNotFoundError(
            f"❌ {table_id} not found under {base} (searched recursively)"
        )

    def canonicalize_totals(
        data_frame,
        code_col,
        value_col,
        total_keys=("Persons", "Total", "All", "", None, np.nan),
    ):
        # Remove all rows with breakdowns except for "total"/"persons"
        breakdown_cols = [
            c for c in data_frame.columns if c not in (code_col, value_col)
        ]
        result = data_frame.copy()
        for col in breakdown_cols:
            result = result[result[col].isin(total_keys)]
        # Now, ensure one row per code
        n_dupes = (result[code_col].value_counts() > 1).sum()
        if n_dupes:
            dupe_codes = (
                result[code_col]
                .value_counts()[result[code_col].value_counts() > 1]
                .index.tolist()
            )
            logging.warning(
                f"SA2: {n_dupes} duplicate {code_col}s after canonicalization (showing up to 5): {dupe_codes[:5]}"
            )
            result = result.drop_duplicates(subset=[code_col])
        assert result[code_col].is_unique, f"Not unique after filtering {code_col}"
        result[value_col] = (
            pd.to_numeric(result[value_col], errors="coerce").fillna(0).astype(int)
        )
        return result[[code_col, value_col]]

    # --- G36: Dwellings ---
    g36_path = find_gxx_file(sa2_base, "G36")
    g36_df = pd.read_csv(g36_path, dtype=str)
    g36_df["SA2_CODE_2021"] = g36_df["SA2_CODE_2021"].astype(str).str.zfill(9)
    dwelling_cols = {
        "OPDs_Tot_OPDs_Dwellings": "Occupied_Private_Dwellings",
        "Unoccupied_PDs_Dwgs": "Unoccupied_Private_Dwellings",
        "Total_PDs_Dwellings": "Total_Private_Dwellings",
    }
    for old_col, new_col in dwelling_cols.items():
        g36_df[new_col] = (
            pd.to_numeric(g36_df[old_col], errors="coerce").fillna(0).astype(int)
        )
    # Canonicalize to just one row per SA2
    dwelling_df = canonicalize_totals(
        g36_df[["SA2_CODE_2021", "Total_Private_Dwellings"]],
        "SA2_CODE_2021",
        "Total_Private_Dwellings",
    )
    occ_df = canonicalize_totals(
        g36_df[["SA2_CODE_2021", "Occupied_Private_Dwellings"]],
        "SA2_CODE_2021",
        "Occupied_Private_Dwellings",
    )
    unocc_df = canonicalize_totals(
        g36_df[["SA2_CODE_2021", "Unoccupied_Private_Dwellings"]],
        "SA2_CODE_2021",
        "Unoccupied_Private_Dwellings",
    )
    dwelling_df = dwelling_df.merge(occ_df, on="SA2_CODE_2021", how="left").merge(
        unocc_df, on="SA2_CODE_2021", how="left"
    )
    dwelling_df["Dwelling_Count"] = dwelling_df["Total_Private_Dwellings"]

    # --- G01: Population ---
    g01_path = find_gxx_file(sa2_base, "G01")
    g01_df = pd.read_csv(g01_path, dtype=str)
    g01_df["SA2_CODE_2021"] = g01_df["SA2_CODE_2021"].astype(str).str.zfill(9)
    pop_df = canonicalize_totals(
        g01_df[["SA2_CODE_2021", "Tot_P_P"]], "SA2_CODE_2021", "Tot_P_P"
    )
    pop_df = pop_df.rename(columns={"Tot_P_P": "Population"})

    # --- Merge ---
    merged = pd.merge(pop_df, dwelling_df, on="SA2_CODE_2021", how="outer").fillna(0)
    merged["Population"] = merged["Population"].astype(int)
    merged["Occupied_Private_Dwellings"] = merged["Occupied_Private_Dwellings"].astype(
        int
    )
    merged["Unoccupied_Private_Dwellings"] = merged[
        "Unoccupied_Private_Dwellings"
    ].astype(int)
    merged["Total_Private_Dwellings"] = merged["Total_Private_Dwellings"].astype(int)
    merged["Dwelling_Count"] = merged["Dwelling_Count"].astype(int)

    export_cols = [
        "SA2_CODE_2021",
        "Population",
        "Occupied_Private_Dwellings",
        "Unoccupied_Private_Dwellings",
        "Total_Private_Dwellings",
        "Dwelling_Count",
    ]
    merged = merged[export_cols]

    # ENFORCE UNIQUENESS
    assert merged[
        "SA2_CODE_2021"
    ].is_unique, "Not unique: SA2_CODE_2021 after merge in demographic profile"

    # LOG TOTALS FOR DIAGNOSIS
    logging.info(
        f"SA2 DEMOGRAPHICS: Rows: {len(merged)}, Population sum: {merged['Population'].sum()}, Dwellings sum: {merged['Dwelling_Count'].sum()}"
    )

    merged = ensure_unique(merged, "SA2_CODE_2021", "demographics")
    write_table(
        output_csv, merged, join_key="SA2_CODE_2021", pre_merge_name="demographics"
    )
    logging.info(f"✅ SA2 demographic profile written: {output_csv.resolve()}")


def generate_sres_sa2_installations(config):
    """
    Aggregate SRES postcode-level installations (2011–present) to SA2 using postcode→SA2 allocation.
    Outputs:
      - solar_installation_totals_sa2.csv (SA2-level sums)
      - sres_unmapped_postcodes.csv (unmappable postcodes and install counts)
    Logs full mapping and loss stats.
    """

    sres_xls = (
        config["downloads"] / "sres-postcode-data-installations-2011-to-present.xls"
    )

    # ---- Robust loader for SRES file in wide format ----
    def load_sres_postcode_wide_xls(p, max_header_rows=10, dtype=str):
        excel = pd.ExcelFile(p)
        data = []
        data_frame = pd.DataFrame(data)
        sheet = excel.sheet_names[0]
        for header in range(max_header_rows):
            data_frame = excel.parse(sheet, header=header, dtype=dtype)
            cols = [str(c) for c in data_frame.columns]
            pc_cols = [c for c in cols if "postcode" in c.lower()]
            if pc_cols:
                col = pc_cols[0]
                vals = data_frame[col].astype(str).str.extract(r"(\d{4})")[0].dropna()
                if len(vals) > 0.5 * len(data_frame):
                    excel.close()
                    logging.info(
                        f"Detected postcode column: '{col}' (header row: {header}) in {p}"
                    )
                    return data_frame, col
        excel.close()

        raise KeyError(
            f"No suitable postcode column found in SRES XLS: {p}. Columns tried: {list(data_frame.columns)}"
        )

    sres_df, postcode_col = load_sres_postcode_wide_xls(
        sres_xls, max_header_rows=10, dtype=str
    )

    # ---- Standardize postcodes, filter plausible ----
    sres_df[postcode_col] = sres_df[postcode_col].astype(str).str.zfill(4)
    sres_df = sres_df[sres_df[postcode_col].str.match(r"^\d{4}$")].copy()
    sres_postcodes = set(sres_df[postcode_col].unique())
    logging.info(f"SRES unique postcodes: {len(sres_postcodes)}, rows: {len(sres_df)}")

    # ---- Find installation columns and sum to annual total ----
    install_col_re = re.compile(
        r"^(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) \d{4} - Installation Quantity$"
    )
    install_cols = [c for c in sres_df.columns if install_col_re.match(str(c))]
    if not install_cols:
        logging.error(
            f"No installation quantity columns found. Columns available: {list(sres_df.columns)}"
        )
        raise KeyError("No installation quantity columns found in SRES data.")
    inst_vals = (
        sres_df[install_cols]
        .apply(pd.to_numeric, errors="coerce")
        .fillna(0)
        .to_numpy(dtype=int)
    )
    sres_df["Small_Solar_Installations"] = inst_vals.sum(axis=1)

    # ---- Deduplicate by postcode (first occurrence only) ----
    sres_df = sres_df.drop_duplicates(subset=[postcode_col])
    postcode_sum = sres_df["Small_Solar_Installations"].sum()
    logging.info(f"📝 SRES: Postcode sum (deduped): {postcode_sum:,}")

    # ---- Load postcode→SA2 crosswalk ----
    crosswalk = pd.read_csv(
        config["normalized"] / "postcode_sa2_allocation.csv", dtype=str
    )
    crosswalk["POSTCODE"] = crosswalk["POSTCODE"].astype(str).str.zfill(4)
    crosswalk["SA2_CODE_2021"] = crosswalk["SA2_CODE_2021"].astype(str).str.zfill(9)
    crosswalk["allocation_fraction"] = pd.to_numeric(
        crosswalk["allocation_fraction"], errors="coerce"
    ).fillna(1.0)
    crosswalk = crosswalk.drop_duplicates(subset=["POSTCODE", "SA2_CODE_2021"])

    # ---- PATCH: Manual allocations override crosswalk ----
    manual_path = config["normalized"] / "manual_postcode_sa2_allocation.csv"
    if manual_path.exists():
        manual = pd.read_csv(manual_path, dtype=str)
        manual = manual.rename(columns={col: col.strip() for col in manual.columns})
        manual = manual[manual["SA2_CODE_2021"].notnull()]
        manual["POSTCODE"] = manual["POSTCODE"].astype(str).str.zfill(4)

        manual["SA2_CODE_2021"] = clean_code_series(manual["SA2_CODE_2021"], 9)
        manual = manual.drop_duplicates(subset=["POSTCODE", "SA2_CODE_2021"])
        manual["allocation_fraction"] = 1.0

        # Remove those postcodes from main crosswalk and append manual
        patch_postcodes = set(manual["POSTCODE"].unique())
        crosswalk = crosswalk[~crosswalk["POSTCODE"].isin(patch_postcodes)]
        crosswalk = pd.concat(
            [crosswalk, manual[["POSTCODE", "SA2_CODE_2021", "allocation_fraction"]]],
            ignore_index=True,
        )
        crosswalk = crosswalk.drop_duplicates(subset=["POSTCODE", "SA2_CODE_2021"])
        logging.info(
            f"✅ Patched crosswalk with {len(manual)} manual postcode→SA2 allocations."
        )

    # ---- Core logic: precise allocation (no silent loss) ----
    allocation_rows = []
    unallocated_rows = []

    for idx, row in sres_df.iterrows():
        post_code = row[postcode_col]
        total_installs = row["Small_Solar_Installations"]
        allocations = crosswalk[crosswalk["POSTCODE"] == post_code]
        if allocations.empty:
            unallocated_rows.append(
                {
                    "SA2_CODE_2021": "Unallocated",
                    "Small_Solar_Installations": total_installs,
                    "POSTCODE": post_code,
                }
            )
        else:
            frac_total = allocations["allocation_fraction"].sum()
            if frac_total > 1.0001:
                logging.warning(
                    f"⚠️ Allocation fractions for postcode {post_code} sum to {frac_total}, which is >1. Fix your crosswalk."
                )
            allocated = 0
            for _, alloc in allocations.iterrows():
                sa2 = alloc["SA2_CODE_2021"]
                frac = float(alloc["allocation_fraction"])
                allocated_count = total_installs * frac
                allocation_rows.append(
                    {
                        "SA2_CODE_2021": sa2,
                        "Small_Solar_Installations": allocated_count,
                        "POSTCODE": post_code,
                    }
                )
                allocated += allocated_count
            remainder = total_installs * (1 - frac_total)
            if remainder > 0.5:
                unallocated_rows.append(
                    {
                        "SA2_CODE_2021": "Unallocated",
                        "Small_Solar_Installations": remainder,
                        "POSTCODE": post_code,
                    }
                )

    # ---- Aggregate allocations ----
    alloc_df = pd.DataFrame(allocation_rows)
    sa2_installs = alloc_df.groupby("SA2_CODE_2021", as_index=False)[
        "Small_Solar_Installations"
    ].sum()
    sa2_installs["Small_Solar_Installations"] = (
        sa2_installs["Small_Solar_Installations"].round().astype(int)
    )

    # ---- Aggregate "Unallocated" ----
    unalloc_df = pd.DataFrame(unallocated_rows)
    if not unalloc_df.empty:
        unalloc_summary = unalloc_df.groupby("SA2_CODE_2021", as_index=False)[
            "Small_Solar_Installations"
        ].sum()
        unalloc_summary["Small_Solar_Installations"] = (
            unalloc_summary["Small_Solar_Installations"].round().astype(int)
        )
        sa2_installs = pd.concat([sa2_installs, unalloc_summary], ignore_index=True)

    # ---- Output unmapped postcodes for audit ----
    unmappable_csv = config["normalized"] / "sres_unmapped_postcodes.csv"
    if not unalloc_df.empty:
        unalloc_pc_df = unalloc_df[["POSTCODE", "Small_Solar_Installations"]].copy()
        unalloc_pc_df = unalloc_pc_df.groupby("POSTCODE", as_index=False)[
            "Small_Solar_Installations"
        ].sum()
        unalloc_pc_df = unalloc_pc_df.sort_values(
            by="Small_Solar_Installations", ascending=False
        )
        unalloc_pc_df.to_csv(unmappable_csv, index=False)
    else:
        pd.DataFrame(columns=["POSTCODE", "Small_Solar_Installations"]).to_csv(
            unmappable_csv, index=False
        )

    # ---- Diagnostics and invariant check ----
    final_sum = sa2_installs["Small_Solar_Installations"].sum()
    logging.info(f"📝 SRES total installs: {postcode_sum:,}")
    mapped_total = sa2_installs[sa2_installs["SA2_CODE_2021"] != "Unallocated"][
        "Small_Solar_Installations"
    ].sum()
    unallocated_total = sa2_installs[sa2_installs["SA2_CODE_2021"] == "Unallocated"][
        "Small_Solar_Installations"
    ].sum()
    logging.info(f"📝 SRES mapped installs (SA2): {mapped_total:,}")
    logging.info(f"📝 SRES unallocated installs: {unallocated_total:,}")
    logging.info(f"📝 Percent mapped: {100 * mapped_total / postcode_sum:.1f}%")
    logging.info(
        f"📝 Percent unallocated: {100 * unallocated_total / postcode_sum:.1f}%"
    )

    # <0.001% error or 12 installs, whichever is higher
    allowed_error = max(12, int(0.0005 * postcode_sum))
    assert (
        abs(final_sum - postcode_sum) <= allowed_error
    ), f"Final SA2 total (including Unallocated: {final_sum}) does not match SRES XLS ({postcode_sum})"

    # ---- Output combined SA2 totals to CSV ----
    output_csv = config["normalized"] / "solar_installation_totals_sa2.csv"
    sa2_installs = sa2_installs.sort_values("SA2_CODE_2021").reset_index(drop=True)
    sa2_installs.to_csv(output_csv, index=False)
    logging.info(
        f"✅ SA2 SRES solar installs (with unallocated) written: {output_csv} (rows: {len(sa2_installs)})"
    )

    # ---- Reload canonical CSV for downstream logic ----
    canonical_sa2 = pd.read_csv(
        output_csv, dtype={"SA2_CODE_2021": str, "Small_Solar_Installations": int}
    )
    canonical_sa2["SA2_CODE_2021"] = (
        canonical_sa2["SA2_CODE_2021"].astype(str).str.zfill(9)
    )
    canonical_sa2["Small_Solar_Installations"] = (
        pd.to_numeric(canonical_sa2["Small_Solar_Installations"], errors="coerce")
        .fillna(0)
        .astype(int)
    )
    return canonical_sa2


def generate_sres_sa2_installations_time_series(config):
    """
    Aggregates the SA1-level solar installation time series up to SA2, using the latest crosswalk.
    Output: solar_installation_time_series_sa2.csv
    """
    sa1_ts = pd.read_csv(
        config["normalized"] / "solar_installation_time_series_sa1.csv", dtype=str
    )
    sa1_to_sa2 = pd.read_excel(config["downloads"] / "SA1_2021_AUST.xlsx", dtype=str)[
        ["SA1_CODE_2021", "SA2_CODE_2021"]
    ]

    sa1_ts["SA1_CODE_2021"] = sa1_ts["SA1_CODE_2021"].astype(str).str.zfill(11)
    sa1_ts["Installations_This_Year"] = (
        pd.to_numeric(sa1_ts["Installations_This_Year"], errors="coerce")
        .fillna(0)
        .astype(int)
    )
    sa1_ts["Year"] = pd.to_numeric(sa1_ts["Year"], errors="coerce")
    sa1_ts = sa1_ts[sa1_ts["Year"].notnull()]
    sa1_ts["Year"] = sa1_ts["Year"].astype(int)

    sa1_to_sa2["SA1_CODE_2021"] = sa1_to_sa2["SA1_CODE_2021"].astype(str).str.zfill(11)
    sa1_to_sa2["SA2_CODE_2021"] = sa1_to_sa2["SA2_CODE_2021"].astype(str).str.zfill(9)

    merged = sa1_ts.merge(sa1_to_sa2, on="SA1_CODE_2021", how="left")

    unresolved = merged[merged["SA2_CODE_2021"] == "Unresolved"]
    if not unresolved.empty:
        unresolved_out = config["normalized"] / "unresolved_postcode_installations.csv"
        unresolved.to_csv(unresolved_out, index=False)
        logging.warning(
            f"⚠️ {len(unresolved)} postcode installs could not be allocated to an SA2 (see {unresolved_out})"
        )

    grouped = merged.groupby(["SA2_CODE_2021", "Year"], as_index=False)[
        "Installations_This_Year"
    ].sum()

    grouped = grouped[grouped["SA2_CODE_2021"].notnull()]
    grouped["SA2_CODE_2021"] = grouped["SA2_CODE_2021"].astype(str).str.zfill(9)
    output_csv = config["normalized"] / "solar_installation_time_series_sa2.csv"
    grouped.to_csv(output_csv, index=False)
    logging.info(f"✅ SA2-level time series saved: {output_csv.resolve()}")


def generate_metrics_table_sa2(config):
    demo = pd.read_csv(config["normalized"] / "sa2_demographics.csv", dtype=str)
    installs = pd.read_csv(
        config["normalized"] / "solar_installation_totals_sa2.csv", dtype=str
    )
    alloc = pd.read_excel(config["downloads"] / "SA2_2021_AUST.xlsx", dtype=str)
    join_id = "SA2_CODE_2021"
    demo = ensure_unique(demo, join_id, "demo")
    installs = ensure_unique(installs, join_id, "installs")
    alloc = ensure_unique(alloc, join_id, "alloc")
    merged = merge_and_log(alloc, demo, join_id, "alloc", "demo", "alloc+demo")
    merged = merge_and_log(
        merged, installs, join_id, "alloc+demo", "installs", "alloc+demo+installs"
    )

    # Collapse population columns if needed
    if "Population_x" in merged and "Population_y" in merged:
        merged["Population"] = (
            pd.to_numeric(merged["Population_x"], errors="coerce").fillna(0).astype(int)
        )
        merged.drop(["Population_x", "Population_y"], axis=1, inplace=True)
    # Remove any residual _x/_y columns
    for col in list(merged.columns):
        if col.endswith("_x") or col.endswith("_y"):
            merged.drop(col, axis=1, inplace=True)

    # Compute derived metrics
    merged["Small_Solar_Installations"] = (
        pd.to_numeric(merged["Small_Solar_Installations"], errors="coerce")
        .fillna(0)
        .astype(int)
    )
    merged["Dwelling_Count"] = (
        pd.to_numeric(merged["Dwelling_Count"], errors="coerce").fillna(0).astype(int)
    )
    merged["Installations_Per_1000_Dwellings"] = np.where(
        merged["Dwelling_Count"] > 0,
        (merged["Small_Solar_Installations"] / (merged["Dwelling_Count"] / 1000)),
        np.nan,
    )
    merged["Installations_Per_Dwelling_Scaled"] = np.where(
        merged["Dwelling_Count"] > 0,
        (merged["Small_Solar_Installations"] / merged["Dwelling_Count"] / 1000),
        np.nan,
    )
    output_csv = config["normalized"] / "solar_installation_metrics_sa2.csv"
    write_table(output_csv, merged, join_key=join_id, pre_merge_name="final metrics")
    return output_csv


def parse_cer_xls(xls_path: Path, cer_xls_label: str) -> pd.DataFrame:
    # Use the correct header row (row index 3)
    data_frame = pd.read_excel(xls_path, header=3)
    data_frame.columns = [str(col).strip() for col in data_frame.columns]

    # Detect and rename Accreditation Code
    acc_code_col = next(
        (
            col
            for col in data_frame.columns
            if "accreditation" in col.lower() and "code" in col.lower()
        ),
        None,
    )
    if not acc_code_col:
        raise KeyError("Accreditation_Code column could not be located.")
    data_frame = data_frame.rename(columns={acc_code_col: "Accreditation_Code"})

    # Detect and rename Installed Capacity
    capacity_col = next(
        (col for col in data_frame.columns if "capacity" in col.lower()), None
    )
    if not capacity_col:
        raise KeyError("Installed_Capacity_MW column could not be located.")
    data_frame = data_frame.rename(columns={capacity_col: "Installed_Capacity_MW"})

    # Defensive column remapping
    col_map = {
        "Power station name": "Station_Name",
        "State": "State",
        "Postcode": "Postcode",
        "Fuel source(s)": "Fuel_Sources",
        "Accreditation start date": "Start_Date",
        "Suspension status": "Suspension_Status",
        "Baseline (MWh)": "Baseline_MWh",
        "Comment": "Comment",
    }

    # Only keep known/valid columns
    valid_cols = [col for col in col_map if col in data_frame.columns]
    data_frame = data_frame[
        ["Accreditation_Code", "Installed_Capacity_MW"] + valid_cols
    ]
    data_frame = data_frame.rename(
        columns={k: v for k, v in col_map.items() if k in data_frame.columns}
    )

    # Add derived and metadata columns
    data_frame["Data_Source"] = cer_xls_label
    data_frame["Installed_Capacity_kW"] = (
        pd.to_numeric(data_frame["Installed_Capacity_MW"], errors="coerce") * 1000
    ).round(2)
    data_frame["Postcode"] = data_frame["Postcode"].astype(str).str.zfill(4)

    # Remove obviously invalid Accreditation Codes
    data_frame = data_frame[data_frame["Accreditation_Code"].notnull()]
    data_frame = data_frame[data_frame["Accreditation_Code"].astype(str).str.len() > 2]
    data_frame = data_frame[
        ~data_frame["Accreditation_Code"].astype(str).str.match(r"\d{4}-\d{2}-\d{2}")
    ]

    # Clean whitespace
    if "Station_Name" in data_frame.columns:
        data_frame["Station_Name"] = data_frame["Station_Name"].astype(str).str.strip()
    if "Fuel_Sources" in data_frame.columns:
        data_frame["Fuel_Sources"] = data_frame["Fuel_Sources"].astype(str).str.strip()

    return data_frame


def generate_unified_large_scale_solar_summary(config):
    summary_frames = []

    sources = [
        (
            config["downloads"]
            / "historical-accredited-power-stations-and-projects.xls",
            "CER Historical",
        ),
        (config["downloads"] / "power-stations-and-projects-status.xls", "CER Status"),
    ]
    for xls_path, cer_xls_label in sources:
        if xls_path.exists():
            try:
                summary_frames.append(parse_cer_xls(xls_path, cer_xls_label))
            except Exception as parse_exception:
                logging.error(f"Failed parsing {xls_path}: {parse_exception}")

    if not summary_frames:
        raise FileNotFoundError("No valid large-scale CER source files parsed.")

    merged = pd.concat(summary_frames, ignore_index=True, sort=False)
    # Deduplicate on core identifying fields
    dedup_cols = ["Accreditation_Code", "Station_Name", "State"]
    merged = merged.drop_duplicates(subset=dedup_cols, keep="first")
    # Only include plausible rows
    merged = merged[merged["Installed_Capacity_kW"] > 0]
    merged = merged[merged["Station_Name"].notnull()]
    # Save
    output_csv = config["normalized"] / "large_scale_solar_summary.csv"
    write_table(output_csv, merged)
    logging.info(
        f"✅ Unified large-scale solar summary written: {output_csv.resolve()}"
    )


def patch_unmapped_postcodes_with_poa(config):
    """
    Resolve unmapped postcodes using POA shapefile centroid→SA2 spatial join.
    Fallback to australian_postcodes.csv. Every input postcode is output (even if unmappable).
    Produces: manual_postcode_sa2_allocation.csv
    """

    unmapped_csv = config["normalized"] / "sres_unmapped_postcodes.csv"
    poa_geojson = config["geojson"] / "POA_2021_AUST_GDA2020.geojson"
    sa2_geojson = config["geojson"] / "SA2_2021_AUST_GDA2020.geojson"
    mat_proc_path = config["downloads"] / "australian_postcodes.csv"
    output_csv = config["normalized"] / "manual_postcode_sa2_allocation.csv"

    if not unmapped_csv.exists():
        logging.warning(f"No unmapped postcode file found: {unmapped_csv}")
        return

    if not poa_geojson.exists() or not sa2_geojson.exists():
        raise FileNotFoundError("POA or SA2 GeoJSON missing.")

    data_frame = pd.read_csv(unmapped_csv, dtype=str)
    postcode_col = next((c for c in data_frame.columns if "post" in c.lower()), None)
    if postcode_col is None:
        raise KeyError(
            f"Could not find postcode column in unmapped CSV: {list(data_frame.columns)}"
        )

    data_frame[postcode_col] = data_frame[postcode_col].astype(str).str.zfill(4)
    input_postcodes = set(data_frame[postcode_col])
    installs_map = dict(
        zip(
            data_frame[postcode_col],
            data_frame.get("Small_Solar_Installations", [0] * len(data_frame)),
        )
    )

    # -- Try POA centroid mapping
    poa_gdf = gpd.read_file(str(poa_geojson))
    sa2_gdf = gpd.read_file(str(sa2_geojson))
    poa_gdf["POA_CODE21"] = poa_gdf["POA_CODE21"].astype(str).str.zfill(4)
    sa2_gdf["SA2_CODE21"] = sa2_gdf["SA2_CODE21"].astype(str).str.zfill(9)
    allocations = []

    mapped_by_poa = set()
    for postcode in input_postcodes:
        poa_row = poa_gdf[poa_gdf["POA_CODE21"] == postcode]
        try:
            installs = int(round(float(installs_map.get(postcode, 0) or 0)))
        except Exception as install_exception:
            logging.error(
                f"There was an issue registering installations!", install_exception
            )
            installs = 0

        if not poa_row.empty:
            centroid = poa_row.geometry.iloc[0].centroid
            point_gdf = gpd.GeoDataFrame(
                [[postcode, centroid]],
                columns=["POSTCODE", "geometry"],
                crs=poa_gdf.crs,
            )
            join = gpd.sjoin(
                point_gdf,
                sa2_gdf[["SA2_CODE21", "geometry"]],
                how="left",
                predicate="within",
            )
            sa2_code = join["SA2_CODE21"].iloc[0] if not join.empty else None
            if sa2_code and pd.notnull(sa2_code):
                allocations.append(
                    {
                        "POSTCODE": postcode,
                        "SA2_CODE_2021": sa2_code,
                        "Small_Solar_Installations": installs,
                        "Mapping_Method": "poa_centroid",
                    }
                )
                mapped_by_poa.add(postcode)
                continue

    # -- Try MAT_PROC for not-yet-mapped postcodes
    mapped_by_matproc = set()
    if mat_proc_path.exists():
        mat_proc = pd.read_csv(mat_proc_path, dtype=str)
        mat_proc["postcode"] = mat_proc["postcode"].astype(str).str.zfill(4)
        mat_proc["SA2_CODE_2021"] = mat_proc["SA2_CODE_2021"].astype(str).str.zfill(9)
        mat_proc = mat_proc[
            mat_proc["SA2_CODE_2021"].notnull() & mat_proc["postcode"].notnull()
        ]
        for postcode in input_postcodes - mapped_by_poa:
            try:
                installs = int(round(float(installs_map.get(postcode, 0) or 0)))
            except Exception as install_exception:
                logging.error(
                    f"There was an issue registering installations", install_exception
                )
                installs = 0
            subset = mat_proc[mat_proc["postcode"] == postcode]
            unique_sa2s = subset["SA2_CODE_2021"].unique()
            n = len(unique_sa2s)
            if n > 0:
                per_sa2 = int(round(installs / n)) if n > 1 else installs
                for sa2_code in unique_sa2s:
                    allocations.append(
                        {
                            "POSTCODE": postcode,
                            "SA2_CODE_2021": sa2_code,
                            "Small_Solar_Installations": per_sa2,
                            "Mapping_Method": "mat_proc_dataset",
                        }
                    )
                mapped_by_matproc.add(postcode)

    # -- Output for all input postcodes
    all_results = []
    for postcode in sorted(input_postcodes):
        allocs = [a for a in allocations if a["POSTCODE"] == postcode]
        if allocs:
            all_results.extend(allocs)
        else:
            all_results.append(
                {
                    "POSTCODE": postcode,
                    "SA2_CODE_2021": pd.NA,
                    "Small_Solar_Installations": installs_map.get(postcode, 0),
                    "Mapping_Method": pd.NA,
                }
            )

    out_df = pd.DataFrame(all_results)
    out_df = out_df.drop_duplicates(subset=["POSTCODE", "SA2_CODE_2021"])
    out_df.to_csv(output_csv, index=False)

    # Diagnostics
    # total = len(input_postcodes)
    poa_mapped = len(mapped_by_poa)
    matproc_mapped = len(mapped_by_matproc)
    not_mapped = len([r for r in all_results if pd.isna(r["SA2_CODE_2021"])])
    logging.info(
        f"✅ manual_postcode_sa2_allocation.csv written: {output_csv} ({len(out_df)} rows)"
    )
    logging.info(
        f"Mapped via POA centroid: {poa_mapped} | via MAT_PROC: {matproc_mapped} | unmapped: {not_mapped}"
    )


def generate_postcode_summary(config):
    install_xlsx = (
        config["downloads"] / "sres-postcode-data-installations-2011-to-present.xls"
    )
    capacity_xlsx = (
        config["downloads"] / "sres-postcode-data-capacity-2011-to-present.xls"
    )
    output_csv = config["normalized"] / "postcode_summary.csv"
    inst = pd.read_excel(install_xlsx, sheet_name="SGU-Solar", dtype=str)
    cap = pd.read_excel(capacity_xlsx, sheet_name="SGU-Solar", dtype=str)
    for data_frame in (inst, cap):
        data_frame.columns = data_frame.iloc[2].fillna("").str.strip()
    inst, cap = inst.iloc[3:].copy(), cap.iloc[3:].copy()
    inst = inst.rename(columns={inst.columns[0]: "Postcode"})
    cap = cap.rename(columns={cap.columns[0]: "Postcode"})
    inst = inst[inst["Postcode"].str.match(r"^\d{1,4}$", na=False)]
    cap = cap[cap["Postcode"].str.match(r"^\d{1,4}$", na=False)]
    inst["Postcode"] = inst["Postcode"].astype(str).str.zfill(4)
    cap["Postcode"] = cap["Postcode"].astype(str).str.zfill(4)
    long_inst = inst.melt(
        id_vars=["Postcode"], var_name="Month", value_name="Install_Count"
    )
    long_cap = cap.melt(
        id_vars=["Postcode"], var_name="Month", value_name="Capacity_kW"
    )
    long_inst["Install_Count"] = (
        pd.to_numeric(long_inst["Install_Count"], errors="coerce").fillna(0).astype(int)
    )
    long_cap["Capacity_kW"] = (
        pd.to_numeric(long_cap["Capacity_kW"], errors="coerce").fillna(0).astype(float)
    )
    pc_installs = long_inst.groupby("Postcode", as_index=False)["Install_Count"].sum()
    pc_capacity = long_cap.groupby("Postcode", as_index=False)["Capacity_kW"].sum()
    all_postcodes = pd.DataFrame(
        {
            "Postcode": sorted(
                set(pc_installs["Postcode"]) | set(pc_capacity["Postcode"])
            )
        }
    )
    summary = all_postcodes.merge(pc_installs, on="Postcode", how="left").merge(
        pc_capacity, on="Postcode", how="left"
    )
    summary["Install_Count"] = summary["Install_Count"].fillna(0).astype(int)
    summary["Capacity_kW"] = summary["Capacity_kW"].fillna(0).astype(float)
    summary = summary.drop_duplicates(subset=["Postcode"])
    write_table(output_csv, summary)
    logging.info(f"✅ Postcode summary created: {output_csv.resolve()}")

    # --- Attach postcode centroids ---
    geojson_path = config["geojson"] / "POA_2021_AUST_GDA2020.geojson"
    if geojson_path.exists():
        summary = pd.read_csv(output_csv, dtype=str)
        summary = attach_centroids_to_df(
            summary,
            geojson_path,
            code_col="Postcode",
            out_lat="Latitude",
            out_lng="Longitude",
        )
        write_table(output_csv, summary)
        logging.info("✅ Centroids added to postcode summary table.")


def post_pipeline_merge_sa2(config):
    merge_solar_metrics_with_geojson_sa2(
        str(
            config["normalized"]
            / "solar_installation_metrics_with_seifa_sa2_with_centroids.csv"
        ),
        str(config["geojson"] / "SA2_2021_AUST_GDA2020.geojson"),
        str(config["normalized"] / "merged_kepler_ready_sa2.geojson"),
    )


PIPELINE_REGISTRY = {
    # 1. Download all data
    "download_all_sources": {
        "func": download_all_sources,
        "outputs": [
            os.path.basename(urlparse(url).path) for url in SOURCE_URLS.values()
        ],
        "depends_on": [],
    },
    # 2. Fix CER file extensions if needed
    "ensure_xls_extensions": {
        "func": ensure_xls_extensions,
        "outputs": [f"{f}.xls" for f in CER_FILES],
        "depends_on": ["download_all_sources"],
    },
    # 3. Unzip all datasets
    "extract_all_zip_archives_step": {
        "func": extract_all_zip_archives_step,
        "outputs": [
            "extracted/MB_2021_AUST_SHP_GDA2020",
            "extracted/SAL_2021_AUST_GDA2020_SHP",
            "extracted/SA2_2021_AUST_SHP_GDA2020",
            "extracted/2021_GCP_all_for_AUS_short-header",
        ],
        "depends_on": ["ensure_xls_extensions"],
    },
    # 4. Convert all shapefiles to GeoJSON
    "convert_shapefiles_to_geojson_step": {
        "func": convert_shapefiles_to_geojson_step,
        "outputs": [
            "geojson/MB_2021_AUST_GDA2020.geojson",
            "geojson/SAL_2021_AUST_GDA2020.geojson",
            "geojson/SA2_2021_AUST_GDA2020.geojson",
            "geojson/POA_2021_AUST_GDA2020.geojson",
        ],
        "depends_on": ["extract_all_zip_archives_step"],
    },
    # 5. Extract Mesh Block population counts
    "extract_mb_population_from_counts_xlsx": {
        "func": extract_mb_population_from_counts_xlsx,
        "outputs": ["mb_population.csv"],
        "depends_on": ["ensure_xls_extensions"],
    },
    # 6. Attach MB centroids (requires MB pop and GeoJSON)
    "add_mb_centroids_to_population": {
        "func": add_mb_centroids_to_population,
        "outputs": ["mb_population_with_centroids.csv"],
        "depends_on": [
            "extract_mb_population_from_counts_xlsx",
            "convert_shapefiles_to_geojson_step",
        ],
    },
    # 7. Spatial join Mesh Block → SAL polygons
    "spatial_point_in_polygon_join_wrapper": {
        "func": spatial_point_in_polygon_join_wrapper,
        "outputs": ["mb_sal_lookup.csv"],
        "depends_on": [
            "add_mb_centroids_to_population",
            "convert_shapefiles_to_geojson_step",
        ],
    },
    # 8. Meshblock crosswalk (MB → SA2, LGA, SAL, POA)
    "meshblock_crosswalk_step": {
        "func": meshblock_crosswalk_step,
        "outputs": ["mb_crosswalk_complete.csv"],
        "depends_on": ["spatial_point_in_polygon_join_wrapper"],
    },
    # 9. Postcode→SA2 allocation (via MB crosswalk)
    "generate_postcode_sa2_allocation": {
        "func": generate_postcode_sa2_allocation,
        "outputs": ["postcode_sa2_allocation.csv"],
        "depends_on": ["meshblock_crosswalk_step"],
    },
    # 10. Normalized allocation for demographic joins
    "generate_normalized_demographic_allocation": {
        "func": generate_normalized_demographic_allocation,
        "outputs": ["sa2_allocations.csv"],
        "depends_on": ["ensure_xls_extensions"],
    },
    # 11. Demographics extraction from census
    "generate_demographic_profile_sa2": {
        "func": generate_demographic_profile_sa2,
        "outputs": ["sa2_demographics.csv"],
        "depends_on": ["extract_all_zip_archives_step"],
    },
    # 12. Generate SRES mapping (find unmapped postcodes)
    "generate_sres_sa2_installations_initial": {
        "func": generate_sres_sa2_installations,
        "outputs": ["solar_installation_totals_sa2.csv", "sres_unmapped_postcodes.csv"],
        "depends_on": [
            "generate_postcode_sa2_allocation",
        ],
    },
    # 13. Patch unmapped postcodes, using unmapped file from previous step
    "patch_unmapped_postcodes_with_poa": {
        "func": patch_unmapped_postcodes_with_poa,
        "outputs": ["manual_postcode_sa2_allocation.csv"],
        "depends_on": [
            "generate_sres_sa2_installations_initial",
            "convert_shapefiles_to_geojson_step",
            "generate_postcode_sa2_allocation",
        ],
    },
    # 14. Generate *final* SRES mapping, now that patching is done
    "generate_sres_sa2_installations_final": {
        "func": generate_sres_sa2_installations,
        "outputs": ["solar_installation_totals_sa2.csv", "sres_unmapped_postcodes.csv"],
        "depends_on": [
            "patch_unmapped_postcodes_with_poa",
        ],
    },
    # 15. Unified metrics table (demographics + installs + allocation)
    "generate_metrics_table_sa2": {
        "func": generate_metrics_table_sa2,
        "outputs": ["solar_installation_metrics_sa2.csv"],
        "depends_on": [
            "generate_demographic_profile_sa2",
            "generate_sres_sa2_installations_patched",  # use the patched output!
            "generate_normalized_demographic_allocation",
        ],
    },
    # 16. SEIFA parsing
    "generate_seifa_sa2_2021": {
        "func": generate_seifa_sa2_2021,
        "outputs": ["seifa_sa2_2021.csv"],
        "depends_on": ["ensure_xls_extensions"],
    },
    # 17. Integrate SEIFA to metrics
    "integrate_sa2_seifa_to_sa2": {
        "func": integrate_sa2_seifa_to_sa2,
        "outputs": ["solar_installation_metrics_with_seifa_sa2.csv"],
        "depends_on": [
            "generate_seifa_sa2_2021",
            "generate_metrics_table_sa2",
        ],
    },
    # 18. Attach geospatial coordinates (centroids) to metrics table
    "attach_sa2_centroids_to_metrics": {
        "func": attach_sa2_centroids_to_metrics,
        "outputs": ["solar_installation_metrics_with_seifa_sa2_with_centroids.csv"],
        "depends_on": [
            "integrate_sa2_seifa_to_sa2",
            "convert_shapefiles_to_geojson_step",
        ],
    },
    # 19. Final merge for Tableau/Kepler-ready output (GeoJSON)
    "post_pipeline_merge_sa2": {
        "func": post_pipeline_merge_sa2,
        "outputs": ["normalized/merged_kepler_ready_sa2.geojson"],
        "depends_on": [
            "attach_sa2_centroids_to_metrics",
            "convert_shapefiles_to_geojson_step",
        ],
    },
}


def get_ready_steps(completed):
    ready = []
    for step, meta in PIPELINE_REGISTRY.items():
        if step in completed:
            continue
        unmet = []
        for dep in meta["depends_on"]:
            if dep in PIPELINE_REGISTRY and dep not in completed:
                unmet.append(dep)
        if not unmet:
            ready.append(step)
    return ready


def run_pipeline(config, max_workers=10):
    completed = set()
    pending = set(PIPELINE_REGISTRY.keys())
    running_futures = {}
    results = {}
    already_warned = set()
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        while pending or running_futures:
            ready = get_ready_steps(completed)
            if not ready and not running_futures:
                logging.error(
                    "No ready steps, but pipeline not complete; check dependencies!"
                )
                break
            for step in ready:
                if step not in pending:
                    if step not in already_warned:
                        logging.warning(f"Step {step} already launched; skipping.")
                        already_warned.add(step)
                    continue
                if step in running_futures.values():
                    if step not in already_warned:
                        logging.warning(f"Step % {step} is already running; skipping.")
                        already_warned.add(step)
                    continue
                fut = executor.submit(PIPELINE_REGISTRY[step]["func"], config)
                running_futures[fut] = step
                pending.remove(step)
            done, _ = concurrent.futures.wait(
                list(running_futures.keys()),
                return_when=concurrent.futures.FIRST_COMPLETED,
            )
            for fut in done:
                step = running_futures.get(fut)
                if step is None:
                    logging.error(f"Future {fut} not found in running_futures!")
                    continue
                try:
                    results[step] = fut.result()
                    completed.add(step)
                    logging.info(f"✅ Step complete: {step}")
                except Exception as exc:
                    logging.error(
                        f"❌ Step failed: {step}\n{exc}\n{traceback.format_exc()}"
                    )
                running_futures.pop(fut)
    logging.info("✅ All pipeline steps complete.")


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Australian Solar & Demographic Data Pipeline (SA2 Mode)"
    )
    parser.add_argument(
        "--loglevel", default="INFO", help="Logging level (default: INFO)"
    )
    parser.add_argument(
        "--max-workers",
        default=10,
        type=int,
        help="Maximum parallel workers for pipeline steps",
    )
    args = parser.parse_args()

    # Set up logging as per argument
    numeric_level = getattr(logging, args.loglevel.upper(), None)
    if not isinstance(numeric_level, int):
        raise ValueError(f"Invalid log level: {args.loglevel}")
    logging.getLogger().setLevel(numeric_level)

    t0 = time.time()
    try:
        run_pipeline(PIPELINE_CONFIG, max_workers=args.max_workers)
    except Exception as e:
        logging.error(f"Pipeline failed: {e}\n{traceback.format_exc()}")
        raise
    t1 = time.time()
    logging.info(f"🎯 Pipeline run complete. Total time: {t1 - t0:.2f} seconds.")