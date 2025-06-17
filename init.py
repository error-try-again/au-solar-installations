import concurrent.futures
import hashlib
import json
import logging
import os
import traceback
import zipfile
from datetime import datetime, timedelta
from pathlib import Path
from typing import List, Optional
from urllib.parse import urlparse

import geopandas as gpd
import numpy as np
import pandas as pd
import requests
from geopandas import GeoDataFrame
from prophet import Prophet
from requests.adapters import HTTPAdapter, Retry
from shapely.geometry import shape

logging.basicConfig(
    level=logging.DEBUG,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.FileHandler("pipeline.log", mode="w"),
              logging.StreamHandler()],
)

BASE_DIRS = {
    "downloads": Path("downloads"),
    "extracted": Path("extracted"),
    "geojson": Path("geojson"),
    "normalized": Path("normalized"),
}

for path in BASE_DIRS.values():
    path.mkdir(parents=True, exist_ok=True)

CACHE_FILE = Path("file_cache.csv")
CACHE_DIR = Path("cer_certificate_cache")
CACHE_DIR.mkdir(exist_ok=True)
OUTPUT_CSV = BASE_DIRS["normalized"] / "cer_flat_data.csv"
START_DATE = "2024-05-01"
END_DATE = "2024-05-31"
API_URL = "https://rec-registry.gov.au/rec-registry/app/api/public-register/certificate-actions?date={date}"

SOURCE_URLS = {
    "AES_2024": "https://www.energy.gov.au/publications/australian-energy-statistics-2024-machine-readable-files",
    "ABS_Datapacks_2021": "https://www.abs.gov.au/census/find-census-data/datapacks/download/2021_GCP_all_for_AUS_short-header.zip",
    "SA2_2021_Alloc": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/SA2_2021_AUST.xlsx",
    "POA_2021_Alloc": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/POA_2021_AUST.xlsx",
    "MB_2021_Alloc": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/MB_2021_AUST.xlsx",
    "SA2_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/SA2_2021_AUST_SHP_GDA2020.zip",
    "POA_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/POA_2021_AUST_GDA2020_SHP.zip",
    "SAL_2021_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/SAL_2021_AUST_GDA2020_SHP.zip",
    "MB_2021_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/MB_2021_AUST_SHP_GDA2020.zip",
    "CER_Postcode_Installations_2011_Present": "https://cer.gov.au/document/sres-postcode-data-installations-2011-to-present",
    "CER_Postcode_Capacity_2011_Present": "https://cer.gov.au/document/sres-postcode-data-capacity-2011-to-present",
    "LARGE_SOLAR_2021_HISTORICAL": "https://cer.gov.au/document/historical-accredited-power-stations-and-projects",
    "CER_Power_Stations_Status": "https://cer.gov.au/document/power-stations-and-projects-status",
    "Mesh_Block_Counts_2021": "https://www.abs.gov.au/census/guide-census-data/mesh-block-counts/2021/Mesh%20Block%20Counts%2C%202021.xlsx",
    "LGA_2021_AUST": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/LGA_2021_AUST.xlsx",
    "SA1_SEIFA": "https://www.abs.gov.au/statistics/people/people-and-communities/socio-economic-indexes-areas-seifa-australia/2021/Statistical%20Area%20Level%201%2C%20Indexes%2C%20SEIFA%202021.xlsx",
    "SA1_2021_ALLOC": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/SA1_2021_AUST.xlsx",
}

CER_FILES = [
    "sres-postcode-data-capacity-2011-to-present",
    "sres-postcode-data-installations-2011-to-present",
    "historical-accredited-power-stations-and-projects",
    "power-stations-and-projects-status",
]

PIPELINE_CONFIG = {
    "downloads": BASE_DIRS["downloads"],
    "normalized": BASE_DIRS["normalized"],
    "geojson": BASE_DIRS["geojson"],
    "extracted": BASE_DIRS["extracted"],
    "xls_extensions": CER_FILES,
    "zip_files": [
        "SA2_2021_AUST_SHP_GDA2020.zip",
        "POA_2021_AUST_GDA2020_SHP.zip",
        "SAL_2021_AUST_GDA2020_SHP.zip",
        "MB_2021_AUST_SHP_GDA2020.zip",
    ],
    "convert_shapefiles": True,
    "attach_centroids": [
        {
            "geojson_path": BASE_DIRS[
                                "geojson"] / "SA2_2021_AUST_GDA2020.geojson",
            "target_path": BASE_DIRS[
                               "normalized"] / "solar_installation_metrics.csv",
            "geojson_id_col": "SA2_CODE21",
            "target_id_col": "SA2_CODE",
            "lat_col": "Latitude",
            "lng_col": "Longitude",
        },
        {
            "geojson_path": BASE_DIRS[
                                "geojson"] / "POA_2021_AUST_GDA2020.geojson",
            "target_path": BASE_DIRS["normalized"] / "postcode_summary.csv",
            "geojson_id_col": "POA_CODE21",
            "target_id_col": "Postcode",
            "lat_col": "Latitude",
            "lng_col": "Longitude",
        },
    ],
}

PIPELINE_STEPS = [
    "extract_and_prepare_shapefiles",  # 0
    "extract_mb_population_from_counts_xlsx",  # 1: mb_population.csv
    "add_mb_centroids_to_population",  # 2: mb_population_with_centroids.csv
    "spatial_point_in_polygon_join_wrapper",  # 3: mb_sal_lookup.csv
    "patch_mb_allocations_with_sal",  # 4: enrich mb_population_with_sal.csv
    "generate_demographic_profile",
    "generate_normalized_demographic_allocation",
    "generate_sres_sa2_installations",
    "generate_unified_large_scale_solar_summary",
    "generate_metrics_table",
    "integrate_sa1_seifa_to_sa2",
    "generate_sres_sa2_installations_time_series",
    "generate_postcode_summary",
    "add_lga_crosswalk_to_allocations",
    "aggregate_and_export_geographic_levels",
]

DEPENDENCIES = {
    # Core prerequisite data generation
    "generate_normalized_demographic_allocation": [],
    "extract_and_prepare_shapefiles": [],
    "extract_mb_population_from_counts_xlsx": [],
    "generate_demographic_profile": [
        "generate_normalized_demographic_allocation"],
    # Solar metrics generation
    "generate_enhanced_metrics_with_seifa": ["generate_demographic_profile"],
    # Large-scale solar summary (independent unless spatially joined)
    "generate_unified_large_scale_solar_summary": [
        "generate_normalized_demographic_allocation"
    ],
    # Forecasts must follow metric generation
    "generate_forecast_table": ["generate_enhanced_metrics_with_seifa"],
    # Final exports depend on metric and profile generation
    "export_spatial_joined_geojson": [
        "extract_and_prepare_shapefiles",
        "generate_enhanced_metrics_with_seifa",
    ],
    "add_mb_centroids_to_population": [
        "extract_mb_population_from_counts_xlsx",
        "extract_and_prepare_shapefiles",
    ],
    "spatial_point_in_polygon_join_wrapper": [
        "add_mb_centroids_to_population",
        "extract_and_prepare_shapefiles",
    ],
    "aggregate_and_export_geographic_levels": [
        "generate_sres_sa2_installations_time_series",
        "generate_normalized_demographic_allocation",
    ],
    "generate_metrics_table": [
        "generate_demographic_profile",
        "generate_sres_sa2_installations",
        "generate_normalized_demographic_allocation",
    ],
    # Optional: diagnostics and final aggregation logic
    "run_data_quality_checks": [
        "generate_enhanced_metrics_with_seifa",
        "generate_forecast_table",
    ],
    "patch_mb_allocations_with_sal": ["spatial_point_in_polygon_join_wrapper"],
    "integrate_sa1_seifa_to_sa2": ["generate_metrics_table"],
}


def check_file_exists(fpath, error=True, context=""):
    if not Path(fpath).exists():
        msg = f"Required file missing: {fpath}"
        logging.error(f"{msg} | {context}")
        if error:
            raise FileNotFoundError(msg)


def check_columns_exist(df, columns, error=True, context=""):
    missing = [c for c in columns if c not in df.columns]
    if missing:
        msg = f"Missing columns: {missing} | Context: {context}"
        logging.error(msg)
        if error:
            raise KeyError(msg)


def enhanced_geographic_aggregation_check(
    timeseries_path, region_col=None, agg_col="Installations_This_Year"
):
    """
    Enhanced QA: Checks that aggregated time series by region sum to expected values.
    Handles dynamic selection of grouping columns.
    """
    timeseries_path = str(timeseries_path)
    logging.info(f"[QA] Checking time series aggregation: {timeseries_path}")

    df = pd.read_csv(timeseries_path)
    cols = set(df.columns)
    group_candidates = [
        region_col,  # User-supplied, preferred if present
        "STATE_NAME_2021",
        "STATE_CODE_2021",
        "GCCSA_NAME_2021",
        "GCCSA_CODE_2021",
        "SA4_NAME_2021",
        "SA4_CODE_2021",
        "SA3_NAME_2021",
        "SA3_CODE_2021",
        "LGA_NAME_2021",
        "LGA_CODE_2021",
        "SA2_NAME_2021",
        "SA2_CODE_2021",
        "POA_CODE_2021",
    ]

    # Build group columns (remove Nones, use only those present)
    group_cols = [col for col in group_candidates if col and col in cols]

    # Fallback: pick any _NAME_2021 or _CODE_2021 col
    if not group_cols:
        group_cols = [
            c for c in cols if
            c.endswith("_NAME_2021") or c.endswith("_CODE_2021")
        ]
        if group_cols:
            logging.warning(
                f"[QA] No explicit region column found; fallback to {group_cols}"
            )

    # Add 'Year' for time series, if present
    if "Year" in cols and "Year" not in group_cols:
        group_cols.append("Year")

    if not group_cols:
        logging.warning(
            f"[QA] No grouping columns found for {timeseries_path}; skipping."
        )
        return

    if agg_col not in cols:
        logging.warning(
            f"[QA] Column {agg_col} not found in {timeseries_path}; skipping."
        )
        return

    # Perform groupby/aggregation
    try:
        grouped = df.groupby(group_cols)[agg_col].sum().reset_index()
        logging.info(f"[QA] Aggregated by {group_cols}:")
        logging.info(f"\n{grouped.head(10)}")
        if grouped[agg_col].isnull().any():
            logging.warning(
                f"[QA] Nulls found after aggregation in {timeseries_path}")
    except Exception as e:
        logging.error(
            f"[QA] Groupby/aggregation failed for {timeseries_path}: {e}")


def enhanced_time_series_quality_control(
    timeseries_path,
    year_col="Year",
    value_col="Installations_This_Year",
    region_col=None,
):
    """
    Enhanced QA: Time series checks for missing years, NaNs, negatives, duplicate rows, outliers.
    """
    timeseries_path = str(timeseries_path)
    logging.info(f"[QA] Running time series quality control: {timeseries_path}")
    df = pd.read_csv(timeseries_path)

    # Try to infer region column if not given
    if region_col is None:
        possible = [
            c
            for c in df.columns
            if c.endswith("_NAME_2021") or c.endswith("_CODE_2021")
        ]
        region_col = possible[0] if possible else None

    if region_col is None or region_col not in df.columns:
        logging.warning(
            f"[QA] Could not detect region column in {timeseries_path}; skipping region checks."
        )
    else:
        # Check for missing regions
        missing_regions = df[region_col].isnull().sum()
        if missing_regions > 0:
            logging.warning(
                f"[QA] {missing_regions} rows missing region in {region_col}"
            )

    # Check for missing years
    if year_col not in df.columns:
        logging.warning(
            f"[QA] No '{year_col}' column in {timeseries_path}; skipping year checks."
        )
    else:
        min_year, max_year = df[year_col].min(), df[year_col].max()
        all_years = set(range(int(min_year), int(max_year) + 1))
        actual_years = set(df[year_col].dropna().astype(int))
        missing_years = all_years - actual_years
        if missing_years:
            logging.warning(
                f"[QA] Missing years in {timeseries_path}: {sorted(missing_years)}"
            )
        else:
            logging.info(f"[QA] No missing years in {timeseries_path}")

    # Check for NaN/negative values
    if value_col in df.columns:
        n_nan = df[value_col].isnull().sum()
        n_neg = (df[value_col] < 0).sum()
        if n_nan > 0:
            logging.warning(f"[QA] {n_nan} NaNs in {value_col}")
        if n_neg > 0:
            logging.warning(f"[QA] {n_neg} negatives in {value_col}")

        # Outlier detection (z-score)
        vals = df[value_col].dropna()
        if len(vals) > 10:
            mean = np.mean(vals)
            std = np.std(vals)
            z_scores = (vals - mean) / std if std else np.zeros_like(vals)
            n_outliers = (np.abs(z_scores) > 5).sum()
            if n_outliers:
                logging.warning(
                    f"[QA] {n_outliers} extreme outliers in {value_col} (|z|>5)"
                )
    else:
        logging.warning(
            f"[QA] Column {value_col} not found in {timeseries_path}")

    # Duplicates
    n_dupes = df.duplicated().sum()
    if n_dupes > 0:
        logging.warning(
            f"[QA] {n_dupes} duplicate rows found in {timeseries_path}")

    logging.info(f"[QA] Quality control finished for {timeseries_path}")


# --- Meshblock crosswalk production sequence, robust to missing geographies ---
def meshblock_crosswalk(
    config,
    required_geos=["SA2_CODE_2021", "POA_CODE_2021", "LGA_CODE_2021",
                   "SAL_CODE_2021"],
):
    mb_path = config["downloads"] / "MB_2021_AUST.xlsx"
    check_file_exists(mb_path, context="meshblock_crosswalk")
    df = pd.read_excel(mb_path, dtype=str)
    df.columns = [c.strip().upper() for c in df.columns]
    # If any geo code is missing, try to patch it from other sources
    patched = False
    if "POA_CODE_2021" not in df.columns:
        poa_path = config["downloads"] / "POA_2021_AUST.xlsx"
        check_file_exists(poa_path, context="meshblock_crosswalk-POA")
        poa_df = pd.read_excel(poa_path, dtype=str)
        poa_df.columns = [c.strip().upper() for c in poa_df.columns]
        if {"MB_CODE_2021", "POA_CODE_2021"}.issubset(poa_df.columns):
            df = df.merge(
                poa_df[["MB_CODE_2021", "POA_CODE_2021"]], on="MB_CODE_2021",
                how="left"
            )
            patched = True
        else:
            logging.warning("POA_2021_AUST.xlsx missing expected columns.")
    if "LGA_CODE_2021" not in df.columns:
        lga_path = config["downloads"] / "LGA_2021_AUST.xlsx"
        check_file_exists(lga_path, context="meshblock_crosswalk-LGA")
        lga_df = pd.read_excel(lga_path, dtype=str)
        lga_df.columns = [c.strip().upper() for c in lga_df.columns]
        if {"MB_CODE_2021", "LGA_CODE_2021"}.issubset(lga_df.columns):
            df = df.merge(
                lga_df[["MB_CODE_2021", "LGA_CODE_2021"]], on="MB_CODE_2021",
                how="left"
            )
            patched = True
        else:
            logging.warning("LGA_2021_AUST.xlsx missing expected columns.")
    if "SAL_CODE_2021" not in df.columns:
        mb_sal_lookup = config["normalized"] / "mb_sal_lookup.csv"
        check_file_exists(mb_sal_lookup, context="meshblock_crosswalk-SAL")
        sal_df = pd.read_csv(mb_sal_lookup, dtype=str)
        if {"MB_CODE_2021", "SAL_CODE_2021"}.issubset(sal_df.columns):
            df = df.merge(
                sal_df[["MB_CODE_2021", "SAL_CODE_2021", "SAL_NAME_2021"]],
                on="MB_CODE_2021",
                how="left",
            )
            patched = True
        else:
            logging.warning("mb_sal_lookup.csv missing expected columns.")
    # Final check
    missing = [geo for geo in required_geos if geo not in df.columns]
    if missing:
        raise KeyError(
            f"meshblock_crosswalk: Still missing required geographies: {missing}"
        )
    out_csv = config["normalized"] / "mb_crosswalk_complete.csv"
    df[required_geos + ["MB_CODE_2021"]].to_csv(out_csv, index=False)
    logging.info(
        f"✅ Meshblock crosswalk written: {out_csv.resolve()} | Patched: {patched}"
    )
    return df


def attach_centroids_to_df(
    df, geojson_path, code_col, out_lat="Latitude", out_lng="Longitude"
):
    gdf = gpd.read_file(geojson_path)

    # Attempt to find the matching code column in the GeoJSON file
    geojson_code_candidates = [
        code_col,
        "POA_CODE21",
        "POA_CODE_2021",
        "postcode",
        "Postcode",
    ]
    geojson_code_col = next(
        (c for c in geojson_code_candidates if c in gdf.columns), None
    )

    if geojson_code_col is None:
        raise KeyError(
            f"No matching postcode field found in {geojson_path.name}. Columns: {gdf.columns}"
        )

    # Harmonize both code columns to string for merge
    gdf[geojson_code_col] = gdf[geojson_code_col].astype(str)
    df[code_col] = df[code_col].astype(str)

    # Compute centroids
    if gdf.crs is None or not gdf.crs.is_geographic:
        gdf = gdf.to_crs(epsg=4326)
    gdf["centroid"] = gdf.geometry.centroid
    gdf[out_lat] = gdf["centroid"].y
    gdf[out_lng] = gdf["centroid"].x

    # Merge by harmonized column names
    merged = df.merge(
        gdf[[geojson_code_col, out_lat, out_lng]].rename(
            columns={geojson_code_col: code_col}
        ),
        on=code_col,
        how="left",
    )

    return merged


def fetch_sa1_seifa(
    seifa_xlsx_path,
    cache_path=Path("normalized/seifa_sa1_2021.csv"),
    force=False,
):
    """
    Loads SA1-level SEIFA (2021) Table 1, assigning unambiguous column names.
    """
    if Path(cache_path).exists() and not force:
        logging.info(f"✅ Using cached SA1 SEIFA at {cache_path}")
        return pd.read_csv(cache_path, dtype=str)

    # Assign correct column names
    seifa_columns = [
        "SA1_CODE_2021",
        "IRSD_SCORE",
        "IRSD_DECILE",  # Disadvantage
        "IRSAD_SCORE",
        "IRSAD_DECILE",  # Advantage/Disadvantage
        "IER_SCORE",
        "IER_DECILE",  # Economic Resources
        "IEO_SCORE",
        "IEO_DECILE",  # Education/Occupation
        "Population",
    ]
    df = pd.read_excel(
        seifa_xlsx_path, sheet_name="Table 1", header=5, nrows=99999, dtype=str
    )
    # Trim to the expected columns (sometimes the sheet may have more)
    df = df.iloc[:, : len(seifa_columns)]
    df.columns = seifa_columns

    # Coerce codes and numerics
    df["SA1_CODE_2021"] = df["SA1_CODE_2021"].astype(str).str.zfill(11)
    num_cols = [c for c in df.columns if c != "SA1_CODE_2021"]
    for c in num_cols:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df = df[df["SA1_CODE_2021"].notnull()]
    df = df[df["Population"] > 0]

    df.to_csv(cache_path, index=False)
    logging.info(f"✅ Robust SA1 SEIFA parsed: {cache_path} ({len(df)})")
    return df


def fetch_sa1_to_sa2_allocation(
    crosswalk_path="SA1_2021_AUST.xlsx",
    cache_path=Path("normalized/sa1_to_sa2.csv"),
    force=False,
):
    """
    Loads and caches SA1→SA2 allocation.
    """
    if Path(cache_path).exists() and not force:
        return pd.read_csv(cache_path, dtype=str)
    df = pd.read_excel(crosswalk_path, dtype=str)
    df = df[["SA1_CODE_2021", "SA2_CODE_2021", "SA2_NAME_2021"]]
    df = df[df["SA1_CODE_2021"].notnull()]
    df["SA1_CODE_2021"] = df["SA1_CODE_2021"].astype(str).str.zfill(11)
    df.to_csv(cache_path, index=False)
    logging.info(f"✅ Cached SA1→SA2 allocation: {cache_path} ({len(df)})")
    return df


def harmonize_geocode_columns(df, mapping=None, inplace=True):
    """
    Standardizes all geocode columns to canonical names.
    Example: SA2_CODE_2021, sa2_code -> SA2_CODE, etc.
    """
    if mapping is None:
        mapping = {  # Expand as needed
            "SA2_CODE_2021": "SA2_CODE",
            "sa2_code_2021": "SA2_CODE",
            "sa2_code": "SA2_CODE",
            "SA2 Maincode 2021": "SA2_CODE",
            "LGA_CODE_2021": "LGA_CODE",
            "lga_code": "LGA_CODE",
            "lga_code_2021": "LGA_CODE",
            "GCCSA_CODE_2021": "GCCSA_CODE",
            "gccsa_code_2021": "GCCSA_CODE",
            # add more as required
        }
    for src, tgt in mapping.items():
        if src in df.columns and tgt not in df.columns:
            df.rename(columns={src: tgt}, inplace=True)
    return df if not inplace else None


def extract_shapefile_zips(downloads_dir, extracted_dir, zip_file_names):
    """
    Extract each ZIP in downloads_dir to a named folder in extracted_dir.
    Ensures blocking extraction for all ZIPs.
    """
    for zip_name in zip_file_names:
        zip_path = downloads_dir / zip_name
        folder_name = zip_name.replace(".zip", "")  # Remove .zip for folder
        out_dir = extracted_dir / folder_name
        if not zip_path.exists():
            logging.warning(f"⛔ Missing shapefile zip: {zip_path}")
            continue

        # Always re-extract if folder is empty
        if out_dir.exists() and any(out_dir.iterdir()):
            logging.info(f"✅ Already extracted: {out_dir}")
            continue
        logging.info(f"🗜️ Extracting {zip_path} to {out_dir}")
        out_dir.mkdir(parents=True, exist_ok=True)
        try:
            with zipfile.ZipFile(zip_path, "r") as z:
                z.extractall(out_dir)

            # Ensure all files are extracted (e.g., .shp, .dbf, .shx, .prj at minimum)
            extracted_files = list(out_dir.iterdir())
            if not any(f.suffix == ".shp" for f in extracted_files):
                raise IOError(f"Extraction incomplete: No .shp in {out_dir}")

            logging.info(f"✅ Extracted {zip_name} to {out_dir}")
        except Exception as ex:
            logging.error(f"❌ Failed to extract {zip_path}: {ex}")
            raise  # Force pipeline failure immediately


def get_sa2_code_column(df):
    for col in ("SA2_CODE_2021", "SA2_CODE"):
        if col in df.columns:
            return col
    raise KeyError(
        f"Neither 'SA2_CODE_2021' nor 'SA2_CODE' found in columns: {df.columns}"
    )


def join_seifa_metrics(
    main_df: pd.DataFrame,
    seifa_df: pd.DataFrame,
    seifa_value_cols: list = None,
    diagnostics: bool = True,
) -> pd.DataFrame:
    # --- Dynamically resolve join columns
    join_key_main = get_sa2_code_column(main_df)
    join_key_seifa = get_sa2_code_column(seifa_df)

    if seifa_value_cols is None:
        seifa_value_cols = [col for col in seifa_df.columns if
                            col != join_key_seifa]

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


def extract_and_prepare_shapefiles(config):
    """
    Extracts all listed shapefile ZIPs to the extracted directory,
    and converts all .shp files to GeoJSON in geojson dir.
    Ensures output directories exist.
    """
    zip_files = config.get("zip_files", [])
    extract_dir = config["extracted"]
    geojson_dir = config["geojson"]

    # Extract all shapefile ZIPs
    for zip_name in zip_files:
        zip_path = config["downloads"] / zip_name
        if not zip_path.exists():
            logging.error(f"❌ Shapefile ZIP not found: {zip_path}")
            continue
        extract_zip(zip_path, extract_dir)

    # Check for expected subdirectories (fail early if not found)
    required_dirs = [
        "MB_2021_AUST_SHP_GDA2020",
        "SAL_2021_AUST_GDA2020_SHP",
    ]
    for d in required_dirs:
        dirpath = extract_dir / d
        if not dirpath.exists() or not any(dirpath.iterdir()):
            raise FileNotFoundError(
                f"Required extracted shapefile directory missing or empty: {dirpath}. "
                f"Check that {d}.zip was downloaded and extracted."
            )

    # Convert shapefiles to GeoJSON
    convert_shapefiles_to_geojson(extract_dir, geojson_dir)
    logging.info("✅ Shapefiles extracted and converted to GeoJSON.")


def deduplicate(df, subset_cols):
    return df.drop_duplicates(subset=subset_cols)


def enrich_with_demographics(metrics, tenure, roof):
    if (
        "Owner_Occupancy_Rate" in tenure.columns
        and "Suitable_Roof_Fraction" in roof.columns
    ):
        metrics = metrics.merge(
            tenure[["SA2_CODE_2021", "Owner_Occupancy_Rate"]],
            on="SA2_CODE_2021",
            how="left",
        )
        metrics = metrics.merge(roof, on="SA2_CODE", how="left")
        metrics["Eligible_Dwellings"] = (
            metrics["Dwelling_Count"]
            * metrics["Owner_Occupancy_Rate"].fillna(1.0)
            * metrics["Suitable_Roof_Fraction"].fillna(1.0)
        )
    else:
        logging.warning("Demographic overlays missing expected columns.")
    return metrics


def enrich_with_commercial_overlay(summary, grid):
    if "LGA_CODE" in grid.columns and "Hosting_MW" in grid.columns:
        return summary.merge(
            grid[["LGA_CODE", "Hosting_MW"]], on="LGA_CODE", how="left"
        )
    else:
        logging.warning("Commercial grid overlay missing expected columns.")
        return summary


def forecast_with_uncertainty(ts, value_col="Installations_This_Year",
    periods=5):
    if Prophet is None:
        logging.warning("Prophet not installed, skipping forecasting.")
        return pd.DataFrame()
    m = Prophet(interval_width=0.95, yearly_seasonality=True)
    df = ts.rename(columns={"Year": "ds", value_col: "y"})
    df["ds"] = pd.to_datetime(df["ds"], format="%Y")
    m.fit(df)
    future = m.make_future_dataframe(periods=periods, freq="Y")
    forecast = m.predict(future)
    return forecast[["ds", "yhat", "yhat_lower", "yhat_upper"]]


def benchmark_vs_external(pipeline_df, benchmark_df, key="Year",
    val="Installations"):
    compare = pipeline_df[[key, val]].merge(
        benchmark_df[[key, val]], on=key, suffixes=("_pipeline", "_benchmark")
    )
    compare["Abs_Diff"] = (
        compare[val + "_pipeline"] - compare[val + "_benchmark"]
    ).abs()
    compare["Rel_Diff"] = compare["Abs_Diff"] / compare[
        val + "_benchmark"].replace(
        0, np.nan
    )
    return compare


def enrich_metrics_sector_commercial(
    metrics_path, tenure_path, roof_path, grid_path, out_path
):
    try:
        metrics = pd.read_csv(metrics_path)
        tenure = pd.read_csv(tenure_path)
        roof = pd.read_csv(roof_path)
        grid = pd.read_csv(grid_path)
        metrics = enrich_with_demographics(metrics, tenure, roof)
        metrics = enrich_with_commercial_overlay(metrics, grid)
        metrics.to_csv(out_path, index=False)
        logging.info(
            f"Sector/commercial overlays and demographic enrichment applied: {out_path}"
        )
    except Exception as e:
        logging.warning(f"Sector/commercial overlay enrichment skipped: {e}")


def run_forecast_for_geos(config, geos=("state", "gccsa", "sa4")):
    for region in geos:
        path = config["normalized"] / f"robust_{region}_time_series.csv"
        if path.exists():
            df = pd.read_csv(path)
            forecast = forecast_with_uncertainty(
                df, value_col="Installations_This_Year", periods=5
            )
            if not forecast.empty:
                out_path = config[
                               "normalized"] / f"forecast_{region}_time_series.csv"
                forecast.to_csv(out_path, index=False)
                logging.info(f"🔮 {region.upper()} forecast written: {out_path}")


def run_benchmark_vs_apvi(config, region="state"):
    apvi_path = config["normalized"] / "external_apvi_state.csv"
    ts_path = config["normalized"] / f"robust_{region}_time_series.csv"
    if ts_path.exists() and apvi_path.exists():
        pipeline_ts = pd.read_csv(ts_path)
        apvi = pd.read_csv(apvi_path)
        comparison = benchmark_vs_external(
            pipeline_ts, apvi, key="Year", val="Installations_This_Year"
        )
        comparison.to_csv(
            config["normalized"] / f"benchmark_vs_apvi_{region}.csv",
            index=False
        )
        logging.info(f"Benchmark vs APVI written for {region}.")
    else:
        logging.warning(f"Benchmarking skipped for {region}: Data unavailable.")


def aggregate_group(args):
    df, group_cols, value_cols = args
    return df.groupby(group_cols, as_index=False)[value_cols].sum(min_count=1)


def compute_sha256(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def normalize_filename_from_url(url: str) -> str:
    name = os.path.basename(urlparse(url).path)
    return name.split("?")[0].split("#")[0]


def get_session() -> requests.Session:
    s = requests.Session()
    s.mount(
        "https://",
        HTTPAdapter(
            max_retries=Retry(
                total=3, backoff_factor=1,
                status_forcelist=[429, 500, 502, 503, 504]
            )
        ),
    )
    return s


def load_cache(cache_file: Path) -> pd.DataFrame:
    if cache_file.exists():
        try:
            return pd.read_csv(cache_file)
        except Exception as e:
            logging.warning(f"⚠️ Failed to load cache from {cache_file}: {e}")
    return pd.DataFrame(columns=["url", "file", "timestamp", "sha256"])


def save_cache(cache_df: pd.DataFrame, cache_file: Path):
    try:
        cache_df.to_csv(cache_file, index=False)
    except Exception as e:
        logging.warning(f"⚠️ Failed to write cache to {cache_file}: {e}")


def download_all_with_cache(
    sources: dict,
    download_dir: Path,
    cache_file: Path,
    force_redownload: bool = False,
    max_retries: int = 5,
):
    import time
    import zipfile

    def is_valid_zip(path: Path) -> bool:
        """Check if a ZIP file is valid and not corrupted."""
        try:
            with zipfile.ZipFile(path, "r") as z:
                return z.testzip() is None
        except Exception:
            return False

    session = get_session()
    cache_df = load_cache(cache_file)
    updated_cache_entries = []

    for label, url in sources.items():
        parsed_url = urlparse(url)
        filename = download_dir / Path(parsed_url.path).name

        # Determine if it's cached and valid
        already_cached = (not force_redownload) and any(cache_df["url"] == url)
        if already_cached and filename.exists() and is_valid_zip(filename):
            logging.info(f"✅ Using cached valid ZIP: {filename.name}")
            continue

        # Retry loop
        for attempt in range(1, max_retries + 1):
            try:
                logging.info(f"⬇️ [{attempt}/{max_retries}] Downloading: {url}")
                response = session.get(url, stream=True, timeout=60)
                response.raise_for_status()

                # Write to disk
                with open(filename, "wb") as f:
                    for chunk in response.iter_content(chunk_size=8192):
                        f.write(chunk)

                if filename.suffix.lower() == ".zip" and not is_valid_zip(
                    filename):
                    raise IOError("Downloaded ZIP is corrupt or incomplete.")

                # SHA-256 checksum
                sha256 = compute_sha256(filename)
                updated_cache_entries.append(
                    {
                        "url": url,
                        "file": filename.name,
                        "timestamp": datetime.utcnow().isoformat(),
                        "sha256": sha256,
                    }
                )
                logging.info(f"✅ Downloaded and validated: {filename.name}")
                break  # Success
            except Exception as e:
                logging.warning(
                    f"⚠️ Attempt {attempt} failed for {filename.name}: {e}")
                if filename.exists():
                    try:
                        filename.unlink()
                    except Exception as cleanup_err:
                        logging.warning(
                            f"⚠️ Could not remove failed file: {cleanup_err}"
                        )
                time.sleep(2 * attempt)
        else:
            logging.error(f"❌ Exhausted retries for: {filename.name}")
            raise RuntimeError(f"Failed to download valid file from: {url}")

    if updated_cache_entries:
        combined_df = pd.concat(
            [cache_df, pd.DataFrame(updated_cache_entries)], ignore_index=True
        )
        save_cache(combined_df, cache_file)
        logging.info(
            f"📦 Cache updated with {len(updated_cache_entries)} new file(s).")
    else:
        logging.info("📦 No new downloads. Cache unchanged.")


def extract_zip(filepath: Path, output_dir: Optional[Path] = None) -> Optional[
    Path]:
    out_dir = output_dir or (BASE_DIRS["extracted"] / filepath.stem)
    if out_dir.exists() and any(out_dir.iterdir()):
        return out_dir
    try:
        with zipfile.ZipFile(filepath) as zf:
            zf.extractall(out_dir)
        logging.info(f"📂 Extracted: {filepath.name} to {out_dir}")
        return out_dir
    except Exception:
        logging.exception(f"❌ Extraction failed: {filepath}")
        return None


def merge_solar_metrics_with_geojson(
    csv_path: str, geojson_path: str, output_path: str
) -> None:
    """
    Merge solar installation metrics CSV with SA2 GeoJSON boundaries,
    harmonizing fields and exporting a Kepler.gl-compatible GeoJSON.

    Parameters:
        csv_path (str): Path to the enriched solar metrics CSV.
        geojson_path (str): Path to the raw SA2 GeoJSON file.
        output_path (str): Destination file path for the merged GeoJSON.
    """
    # Load CSV
    solar_df = pd.read_csv(csv_path)

    # Load GeoJSON
    with open(geojson_path, "r") as f:
        geojson_data = json.load(f)

    features = geojson_data["features"]
    valid_features = [f for f in features if f.get("geometry") is not None]

    # Construct GeoDataFrame
    properties = [f["properties"] for f in valid_features]
    geometries = [shape(f["geometry"]) for f in valid_features]
    geo_df = GeoDataFrame(properties, geometry=geometries)

    # Standardize join keys
    geo_df["SA2_CODE21"] = geo_df["SA2_CODE21"].astype(str).str.zfill(9)
    solar_df["SA2_CODE_2021"] = (
        solar_df["SA2_CODE_2021"].astype(str).str.split(".").str[0].str.zfill(9)
    )

    # Merge datasets
    merged = geo_df.merge(
        solar_df, left_on="SA2_CODE21", right_on="SA2_CODE_2021", how="left"
    )

    # Export as GeoJSON
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    merged.to_file(output_path, driver="GeoJSON")
    print(f"✅ Merged GeoJSON saved to: {output_path}")


def extract_mb_population_from_counts_xlsx(config, min_population=1):
    mb_counts_path = config[
                         "downloads"] / "Mesh%20Block%20Counts%2C%202021.xlsx"
    output_csv = config["normalized"] / "mb_population.csv"

    if not mb_counts_path.exists():
        raise FileNotFoundError(
            f"Required file not found: {mb_counts_path}. Download mesh block counts first."
        )

    xl = pd.ExcelFile(mb_counts_path)
    sheet_candidates = [s for s in xl.sheet_names if "Table" in s]
    sheet_name = sheet_candidates[0]
    df_counts = xl.parse(sheet_name, header=6)
    df_counts = df_counts.rename(
        columns={
            "MB_CODE_2021": "MB_CODE_2021",
            "Dwelling": "MB_DWELLINGS",
            "Person": "MB_POP",
        }
    )
    df_counts["MB_POP"] = (
        pd.to_numeric(df_counts["MB_POP"], errors="coerce").fillna(0).astype(
            int)
    )
    df_counts["MB_DWELLINGS"] = (
        pd.to_numeric(df_counts["MB_DWELLINGS"], errors="coerce").fillna(
            0).astype(int)
    )
    df_counts = df_counts[df_counts["MB_POP"] >= min_population]
    df_counts.to_csv(output_csv, index=False)
    logging.info(f"✅ MB population written: {output_csv} ({len(df_counts)})")
    return df_counts


def add_mb_centroids_to_population(config):
    mb_geojson = config["geojson"] / "MB_2021_AUST_GDA2020.geojson"
    pop_path = config["normalized"] / "mb_population.csv"
    output_csv = config["normalized"] / "mb_population_with_centroids.csv"

    if not mb_geojson.exists() or not pop_path.exists():
        raise FileNotFoundError(
            "Required input missing for centroid calculation.")

    mb_gdf = gpd.read_file(mb_geojson)
    mb_pop = pd.read_csv(pop_path, dtype={"MB_CODE_2021": str})

    # Project to Australian Albers (EPSG:3577) for centroids
    if mb_gdf.crs is None or mb_gdf.crs.to_epsg() != 3577:
        mb_gdf_proj = mb_gdf.to_crs(epsg=3577)
    else:
        mb_gdf_proj = mb_gdf

    # Compute centroids in projected CRS, reproject to WGS84 for output
    centroids_proj = mb_gdf_proj.geometry.centroid
    centroids_wgs = gpd.GeoSeries(centroids_proj, crs="EPSG:3577").to_crs(
        epsg=4326)

    mb_gdf["Longitude"] = centroids_wgs.x.round(6)
    mb_gdf["Latitude"] = centroids_wgs.y.round(6)
    centroids = mb_gdf[["MB_CODE21", "Longitude", "Latitude"]].rename(
        columns={"MB_CODE21": "MB_CODE_2021"}
    )
    out = mb_pop.merge(centroids, on="MB_CODE_2021", how="left")
    out.to_csv(output_csv, index=False)
    logging.info(f"✅ MB centroids merged: {output_csv} ({len(out)})")
    return out


def spatial_point_in_polygon_join_wrapper(config):
    mb_csv_path = config["normalized"] / "mb_population_with_centroids.csv"
    sal_geojson_path = config["geojson"] / "SAL_2021_AUST_GDA2020.geojson"
    out_csv_path = config["normalized"] / "mb_sal_lookup.csv"
    spatial_point_in_polygon_join(
        str(mb_csv_path), str(sal_geojson_path), str(out_csv_path)
    )


def spatial_point_in_polygon_join(mb_csv_path, sal_geojson_path, out_csv_path):
    import geopandas as gpd
    import pandas as pd
    from shapely.geometry import Point

    TARGET_CRS = "EPSG:3577"

    # --- Load MBs as CSV with Lat/Lon and convert to GeoDataFrame ---
    if mb_csv_path.endswith(".csv"):
        mb_df = pd.read_csv(mb_csv_path, dtype=str)
        # Ensure proper column names and numeric types
        for col in ["Longitude", "Latitude"]:
            if col not in mb_df.columns:
                raise ValueError(f"Column {col} missing from MB CSV.")
        mb_df["Longitude"] = pd.to_numeric(mb_df["Longitude"], errors="coerce")
        mb_df["Latitude"] = pd.to_numeric(mb_df["Latitude"], errors="coerce")
        mb_df = mb_df.dropna(subset=["Longitude", "Latitude"])
        mb_gdf = gpd.GeoDataFrame(
            mb_df,
            geometry=[Point(xy) for xy in
                      zip(mb_df["Longitude"], mb_df["Latitude"])],
            crs="EPSG:4326",
        )
        mb_code_col = "MB_CODE_2021" if "MB_CODE_2021" in mb_df.columns else "MB_CODE21"
    else:
        mb_gdf = gpd.read_file(mb_csv_path)
        mb_code_col = (
            "MB_CODE_2021" if "MB_CODE_2021" in mb_gdf.columns else "MB_CODE21"
        )

    sal_gdf = gpd.read_file(sal_geojson_path)

    # Reproject
    if mb_gdf.crs != TARGET_CRS:
        mb_gdf = mb_gdf.to_crs(TARGET_CRS)
    if sal_gdf.crs != TARGET_CRS:
        sal_gdf = sal_gdf.to_crs(TARGET_CRS)

    # Get SAL code/name columns
    sal_code_col = next((col for col in sal_gdf.columns if "SAL_CODE" in col),
                        None)
    sal_name_col = next((col for col in sal_gdf.columns if "SAL_NAME" in col),
                        None)
    if not sal_code_col or not sal_name_col:
        raise Exception("SAL code/name columns not found!")

    # Ensure MB geometry is points
    if not all(mb_gdf.geometry.type == "Point"):
        mb_gdf["geometry"] = mb_gdf.geometry.centroid

    # Spatial join
    joined = gpd.sjoin(
        mb_gdf[[mb_code_col, "geometry"]],
        sal_gdf[[sal_code_col, sal_name_col, "geometry"]],
        how="left",
        predicate="within",
    )

    # Rename columns for downstream compatibility
    joined = joined.rename(
        columns={sal_code_col: "SAL_CODE_2021", sal_name_col: "SAL_NAME_2021"}
    )

    joined[[mb_code_col, "SAL_CODE_2021", "SAL_NAME_2021"]].to_csv(
        out_csv_path, index=False
    )
    logging.info(f"✅ MB–SAL spatial join complete and saved: {out_csv_path}")


def convert_shapefiles_to_geojson(search_dir: Path, geojson_dir: Path):
    geojson_dir.mkdir(exist_ok=True)
    shp_files = list(search_dir.rglob("*.shp"))
    if not shp_files:
        logging.warning(
            f"No shapefiles found for GeoJSON conversion in {search_dir}")
        return

    def convert(shp_file):
        out_file = geojson_dir / (shp_file.stem + ".geojson")
        try:
            gdf = gpd.read_file(shp_file)
            gdf.to_file(out_file, driver="GeoJSON")
            logging.info(f"🗺️ Converted {shp_file.name} → {out_file.name}")
        except Exception as e:
            logging.warning(f"❌ Failed to convert {shp_file}: {e}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        executor.map(convert, shp_files)


def ensure_xls_extensions(download_dir: Path, base_names: List[str]):
    for base in base_names:
        f_no_ext = download_dir / base
        f_ext = download_dir / (base + ".xls")
        if f_no_ext.exists() and not f_ext.exists():
            f_no_ext.rename(f_ext)
            logging.info(f"📝 Renamed {f_no_ext.name} -> {f_ext.name}")
        elif not f_no_ext.exists() and not f_ext.exists():
            logging.warning(f"⚠️ Missing both {f_no_ext.name} and {f_ext.name}")


def patch_mb_allocations_with_sal(config):
    mb_path = config["downloads"] / "MB_2021_AUST.xlsx"
    mb_df = pd.read_excel(mb_path, dtype=str)
    mb_df.columns = [c.strip().upper() for c in mb_df.columns]  # Normalize!

    # --- Patch POA_CODE_2021 if missing ---
    if "POA_CODE_2021" not in mb_df.columns:
        poa_path = config["downloads"] / "POA_2021_AUST.xlsx"
        if not poa_path.exists():
            raise FileNotFoundError(
                f"Required {poa_path} for POA patch is missing.")
        poa_df = pd.read_excel(poa_path, dtype=str)
        poa_df.columns = [c.strip().upper() for c in poa_df.columns]
        if {"MB_CODE_2021", "POA_CODE_2021"}.issubset(poa_df.columns):
            poa_map = poa_df[
                ["MB_CODE_2021", "POA_CODE_2021"]].drop_duplicates()
            mb_df = mb_df.merge(poa_map, on="MB_CODE_2021", how="left")
        else:
            raise KeyError(
                "POA_2021_AUST.xlsx is missing expected columns for POA join."
            )

    # --- Patch LGA_CODE_2021 if missing ---
    if "LGA_CODE_2021" not in mb_df.columns:
        lga_path = config["downloads"] / "LGA_2021_AUST.xlsx"
        if not lga_path.exists():
            raise FileNotFoundError(
                f"Required {lga_path} for LGA patch is missing.")
        lga_df = pd.read_excel(lga_path, dtype=str)
        lga_df.columns = [c.strip().upper() for c in lga_df.columns]
        if {"MB_CODE_2021", "LGA_CODE_2021"}.issubset(lga_df.columns):
            lga_map = lga_df[
                ["MB_CODE_2021", "LGA_CODE_2021"]].drop_duplicates()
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
            col for col in ["SAL_CODE_2021", "SAL_NAME_2021"] if
            col in sal_df.columns
        ]
        mb_df = mb_df.merge(
            sal_df[["MB_CODE_2021"] + attach_cols], on="MB_CODE_2021",
            how="left"
        )

    # Write back (overwrite) the allocation file
    mb_df.to_excel(mb_path, index=False)
    logging.info(
        f"✅ MB allocation file patched with POA, LGA, and SAL codes: {mb_path}"
    )


def attach_centroids_to_table(
    geojson_path: Path,
    target_path: Path,
    geojson_id_col: str,
    target_id_col: str,
    lat_col: str = "Latitude",
    lng_col: str = "Longitude",
):
    gdf = gpd.read_file(geojson_path)
    # Project to Albers for centroid, then back to WGS84 for coordinates
    if gdf.crs is None or not gdf.crs.is_projected:
        gdf = gdf.to_crs(epsg=3577)
    centroids_proj = gdf.geometry.centroid
    centroids_wgs = centroids_proj.to_crs(epsg=4326)
    gdf["Latitude"] = centroids_wgs.y
    gdf["Longitude"] = centroids_wgs.x
    gdf["Centroid"] = gdf.apply(lambda row: f"{row.Latitude},{row.Longitude}",
                                axis=1)
    centroids = gdf[
        [geojson_id_col, "Latitude", "Longitude", "Centroid"]].rename(
        columns={geojson_id_col: target_id_col}
    )
    table = pd.read_csv(target_path, dtype=str)
    centroids[target_id_col] = centroids[target_id_col].astype(str)
    table[target_id_col] = table[target_id_col].astype(str)
    # Drop if columns exist
    for col in ["Latitude", "Longitude", "Centroid"]:
        if col in table.columns:
            table = table.drop(columns=[col])
    merged = table.merge(centroids, on=target_id_col, how="left")
    merged["Latitude"] = pd.to_numeric(merged["Latitude"],
                                       errors="coerce").round(6)
    merged["Longitude"] = pd.to_numeric(merged["Longitude"],
                                        errors="coerce").round(6)
    write_table(target_path, merged)
    logging.info(
        f"✅ Centroids added to {target_path.name} using {geojson_path.name}")


def load_sa2_centroids(geojson_path):
    gdf = gpd.read_file(geojson_path)
    # If not WGS84, reproject
    if gdf.crs is None or gdf.crs.to_epsg() != 4326:
        gdf = gdf.to_crs(epsg=4326)
    gdf["Longitude"] = gdf.geometry.centroid.x.round(6)
    gdf["Latitude"] = gdf.geometry.centroid.y.round(6)
    gdf["Centroid"] = gdf.apply(lambda row: f"{row.Latitude},{row.Longitude}",
                                axis=1)
    # Standardize the key
    gdf["SA2_CODE"] = gdf["SA2_CODE21"].astype(str)
    return gdf[["SA2_CODE", "Latitude", "Longitude", "Centroid"]]


def attach_sa2_coordinates(df, sa2_centroids):
    if "SA2_CODE" not in df.columns:
        sa2_code_col = next((c for c in df.columns if c.startswith("SA2_CODE")),
                            None)
        if sa2_code_col:
            df = df.rename(columns={sa2_code_col: "SA2_CODE"})
        else:
            raise ValueError("Cannot attach coordinates: No SA2_CODE column.")
    # Merge lat/lon and Centroid
    for col in ["Latitude", "Longitude", "Centroid"]:
        if col in df.columns:
            df = df.drop(columns=[col])
    return df.merge(sa2_centroids, on="SA2_CODE", how="left")


def coerce_numeric(df, columns):
    for c in columns:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def fetch_and_cache_for_date(date_str: str) -> dict:
    cache_file = CACHE_DIR / f"{date_str}.json"
    if cache_file.exists():
        with open(cache_file, "r") as f:
            data = json.load(f)
        logging.info(f"📦 Using cached CER data for {date_str}")
        return data
    url = API_URL.format(date=date_str)
    try:
        r = requests.get(url, timeout=30)
        r.raise_for_status()
        data = r.json()
        with open(cache_file, "w") as f:
            json.dump(data, f)
        logging.info(f"⬇️ Fetched & cached CER data for {date_str}")
        return data
    except Exception as e:
        logging.warning(f"⚠️ Failed to fetch data for {date_str}: {e}")
        return {}


def get_cer_data_range(start_date: str, end_date: str) -> list:
    current = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")
    all_entries = []
    while current <= end:
        date_str = current.strftime("%Y-%m-%d")
        resp = fetch_and_cache_for_date(date_str)
        entries = resp.get("result", resp)
        if isinstance(entries, dict):
            entries = [entries]
        if isinstance(entries, list):
            all_entries.extend(entries)
        current += timedelta(days=1)
    return all_entries


def flatten_certificates(entries):
    records = []
    for entry in entries:
        action_type = entry.get("actionType")
        completed_time = entry.get("completedTime")
        for cert in entry.get("certificateRanges", []):
            record = {
                "actionType": action_type,
                "completedTime": completed_time,
                "certificateType": cert.get("certificateType"),
                "generationYear": cert.get("generationYear"),
                "generationState": cert.get("generationState"),
                "generationMonth": cert.get("generationMonth", {}).get(
                    "displayName"),
                "startSerialNumber": cert.get("startSerialNumber"),
                "endSerialNumber": cert.get("endSerialNumber"),
                "accreditationCode": cert.get("accreditationCode"),
                "ownerAccount": cert.get("ownerAccount"),
                "status": cert.get("status"),
                "fuelSource": cert.get("fuelSource"),
                "registeredPersonNumber": cert.get("registeredPersonNumber"),
                "creationDate": cert.get("creationDate"),
            }
            try:
                record["certificateCount"] = (
                    int(cert["endSerialNumber"]) - int(
                    cert["startSerialNumber"]) + 1
                )
            except Exception:
                record["certificateCount"] = None
            records.append(record)
    return pd.DataFrame(records)


def write_table(filepath, df, filetype="csv"):
    try:
        if filetype == "csv":
            df.to_csv(filepath, index=False)
        elif filetype == "parquet":
            df.to_parquet(filepath, index=False)
        elif filetype == "json":
            df.to_json(filepath, orient="records")
        elif filetype == "xlsx":
            df.to_excel(filepath, index=False)
        else:
            raise ValueError(f"Unsupported filetype: {filetype}")
        logging.info(f"✅ Table written: {filepath}")
    except Exception as e:
        logging.error(
            f"❌ Failed to write {filepath}: {e}\n{traceback.format_exc()}")


def generate_demographic_profile(config):
    datapack_zip = config["downloads"] / "2021_GCP_all_for_AUS_short-header.zip"
    output_csv = config["normalized"] / "sa2_demographics.csv"
    extract_dir = BASE_DIRS["extracted"] / "2021_GCP_all_for_AUS_short-header"
    if not extract_dir.exists():
        with zipfile.ZipFile(datapack_zip, "r") as z:
            z.extractall(extract_dir)
    target_csv = next(
        (
            f
            for f in extract_dir.rglob("*.csv")
            if "G01" in f.name and "SA2" in f.name.upper()
        ),
        None,
    )
    if not target_csv:
        raise FileNotFoundError(
            "❌ Required demographic CSV (G01/SA2) not found.")
    df = pd.read_csv(
        target_csv,
        dtype=str,
        usecols=["SA2_CODE_2021", "Tot_P_P", "Count_psns_occ_priv_dwgs_P"],
    )
    df = df.rename(
        columns={
            "SA2_CODE_2021": "SA2_CODE",
            "Tot_P_P": "Population",
            "Count_psns_occ_priv_dwgs_P": "Dwelling_Count",
        }
    )
    df["Population"] = (
        pd.to_numeric(df["Population"], errors="coerce").fillna(0).astype(int)
    )
    df["Dwelling_Count"] = (
        pd.to_numeric(df["Dwelling_Count"], errors="coerce").fillna(0).astype(
            int)
    )
    write_table(output_csv, df)
    logging.info(f"✅ Demographic profile written: {output_csv.resolve()}")


def generate_normalized_demographic_allocation(config):
    sa2_file = config["downloads"] / "SA2_2021_AUST.xlsx"
    output_csv = config["normalized"] / "sa2_allocations.csv"
    df = pd.read_excel(sa2_file, dtype=str)
    write_table(output_csv, df)
    logging.info(f"✅ Allocation table written: {output_csv.resolve()}")


def validate_excel_file(path, context="", min_bytes=1024,
    must_have_sheets=None):
    """Check file exists, is a valid Excel, and optionally has required sheets."""
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"[{context}] File not found: {path}")
    if path.stat().st_size < min_bytes:
        raise IOError(
            f"[{context}] File too small or likely incomplete: {path}")
    try:
        xl = pd.ExcelFile(path)
        if must_have_sheets:
            missing = [s for s in must_have_sheets if s not in xl.sheet_names]
            if missing:
                raise ValueError(
                    f"[{context}] Missing required sheets: {missing}")
        xl.close()
    except Exception as e:
        raise IOError(f"[{context}] Cannot read Excel: {path}\n{e}")


def add_lga_crosswalk_to_allocations(config):
    sa2_alloc_path = config["normalized"] / "sa2_allocations.csv"
    mb_sa2_path = config["downloads"] / "MB_2021_AUST.xlsx"
    lga_alloc_path = config["downloads"] / "LGA_2021_AUST.xlsx"
    output_path = config["normalized"] / "sa2_allocations.csv"

    # --- Robust file validation ---
    validate_excel_file(mb_sa2_path, "add_lga_crosswalk_to_allocations:MB")
    validate_excel_file(lga_alloc_path, "add_lga_crosswalk_to_allocations:LGA")

    # --- Read files after validation ---
    mb_sa2 = pd.read_excel(mb_sa2_path, dtype=str)
    mb_lga = pd.read_excel(lga_alloc_path, dtype=str)

    # --- Column normalization ---
    for df in (mb_sa2, mb_lga):
        for c in df.columns:
            df[c] = df[c].str.strip()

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

    sa2_alloc.to_csv(output_path, index=False)
    logging.info(
        f"✅ LGA columns integrated to {output_path.resolve()} ({len(sa2_alloc)})"
    )
    return output_path


def aggregate_seifa_sa1_to_sa2(
    sa1_seifa_df,
    sa1_to_sa2_df,
    cache_path="normalized/seifa_by_sa2.csv",
):
    """
    Aggregates SA1 SEIFA to SA2 using population-weighted mean.
    Ensures numeric types and explicit field mapping.
    """
    # Merge on SA1 code
    df = sa1_seifa_df.merge(
        sa1_to_sa2_df, on="SA1_CODE_2021", how="inner", suffixes=("", "_alloc")
    )
    logging.info(f"[DEBUG] Columns after merge: {df.columns.tolist()}")
    logging.info(f"[DEBUG] Types: {df.dtypes}")

    # Confirm and coerce population field to numeric
    pop_col = "Population"
    if pop_col not in df.columns:
        logging.error(
            f"[ERROR] '{pop_col}' not found in merged DataFrame. Columns: {df.columns.tolist()}"
        )
        raise KeyError(
            "Population column not found in merged SEIFA/SA1-to-SA2 table.")
    df[pop_col] = pd.to_numeric(df[pop_col], errors="coerce")
    if df[pop_col].isnull().all():
        raise ValueError("All population values are NaN after coercion.")

    # Score fields: Only SEIFA scores/deciles, EXCLUDE Population and any non-numeric or code columns
    score_fields = [
        c
        for c in sa1_seifa_df.columns
        if (
            any(x in c.lower() for x in
                ["score", "decile"]) and "code" not in c.lower()
        )
    ]
    # Drop 'Population' if accidentally included
    score_fields = [c for c in score_fields if c != pop_col]
    logging.info(f"[DEBUG] Using score fields: {score_fields}")

    # Coerce all scores to numeric
    for c in score_fields:
        df[c] = pd.to_numeric(df[c], errors="coerce")

    # Group and compute population-weighted mean
    def popwmean(g, col):
        vals = g[col]
        pops = g[pop_col]
        # Only use rows with valid population and score
        mask = (~vals.isnull()) & (~pops.isnull()) & (pops > 0)
        if mask.sum() == 0:
            return np.nan
        try:
            return np.average(vals[mask], weights=pops[mask])
        except Exception as e:
            logging.error(f"Failed weighted mean for {col}: {e}")
            return np.nan

    grouped = []
    for sa2, group in df.groupby("SA2_CODE_2021"):
        row = {"SA2_CODE_2021": sa2}
        for field in score_fields:
            row[field] = popwmean(group, field)
        grouped.append(row)

    out = pd.DataFrame(grouped)
    out.to_csv(cache_path, index=False)
    logging.info(f"✅ Aggregated SA2 SEIFA: {cache_path} ({len(out)})")
    logging.info(f"[DEBUG] Output sample:\n{out.head(3)}")
    return out


def integrate_sa1_seifa_to_sa2(config):
    """
    Loads SA1-level SEIFA, crosswalks to SA2, aggregates, and merges to core metrics.
    """
    # Files/paths (adapt if you move them)
    sa1_seifa_xlsx = (
        config["downloads"]
        / "Statistical%20Area%20Level%201%2C%20Indexes%2C%20SEIFA%202021.xlsx"
    )
    sa1_to_sa2_xlsx = config["downloads"] / "SA1_2021_AUST.xlsx"
    metrics_csv = config["normalized"] / "solar_installation_metrics.csv"
    output_csv = config[
                     "normalized"] / "solar_installation_metrics_with_seifa.csv"

    # Load and process
    sa1_seifa_df = fetch_sa1_seifa(sa1_seifa_xlsx)
    sa1_to_sa2_df = fetch_sa1_to_sa2_allocation(sa1_to_sa2_xlsx)
    sa2_seifa_df = aggregate_seifa_sa1_to_sa2(sa1_seifa_df, sa1_to_sa2_df)
    # Merge with core metrics
    metrics = pd.read_csv(metrics_csv, dtype=str)
    merged = metrics.merge(
        sa2_seifa_df, left_on="SA2_CODE", right_on="SA2_CODE_2021", how="left"
    )
    merged.to_csv(output_csv, index=False)
    logging.info(f"✅ Merged SEIFA to metrics: {output_csv} ({len(merged)})")
    return merged


def extract_abs_gxx_stats(
    census_dir: Path,
    gxx_pattern: str = "G01",
    geo_levels: list = None,
    field_patterns: list = None,
) -> dict:
    if geo_levels is None:
        geo_levels = ["SA2", "SAL", "LGA", "POA", "STE", "AUS"]
    if field_patterns is None:
        field_patterns = ["CODE", "Tot_P_P", "Dwell", "Tot_F", "Tot_M",
                          "Income", "Inc"]

    files = list(census_dir.glob(f"2021Census_{gxx_pattern}_AUST_*.csv"))
    out = {}
    for file in files:
        geo_level = next((gl for gl in geo_levels if f"_{gl}." in str(file)),
                         "UNKNOWN")
        # Identify header row by searching for CODE
        preview = pd.read_csv(file, nrows=20, dtype=str)
        header_row = next(
            (
                i
                for i, row in enumerate(preview.values)
                if any("CODE" in str(x) for x in row)
            ),
            0,
        )
        df = pd.read_csv(file, skiprows=header_row, dtype=str)
        df.columns = [c.strip() for c in df.columns]
        extract_cols = [
            c
            for c in df.columns
            if any(pat.lower() in c.lower() for pat in field_patterns)
        ]
        if not extract_cols:
            logging.warning(f"No extraction columns found in {file}")
            continue
        code_col = next((c for c in extract_cols if "CODE" in c),
                        extract_cols[0])
        result = df[extract_cols].copy()
        result = result[result[code_col].notnull()]
        for col in extract_cols:
            if col != code_col:
                result[col] = pd.to_numeric(result[col], errors="coerce")
        out[(geo_level, gxx_pattern)] = result
    return out


def join_census_overlay_to_mb_alloc(
    mb_alloc_path: Path,
    overlay_df: pd.DataFrame,
    overlay_code_col: str = "SAL_CODE_2021",
    overlay_value_fields: list = None,
):
    # Defensive column normalization
    mb = pd.read_excel(mb_alloc_path, dtype=str)
    mb.columns = [c.strip().upper() for c in mb.columns]
    code_col = overlay_code_col.upper()
    overlay = overlay_df.copy()
    overlay.columns = [c.upper() for c in overlay.columns]
    if overlay_value_fields is None:
        overlay_value_fields = [c for c in overlay.columns if c != code_col]
    mb = normalize_sal_code(mb, col=code_col)
    overlay = normalize_sal_code(overlay, col=code_col)
    return mb.merge(
        overlay[[code_col] + overlay_value_fields],
        left_on=code_col,
        right_on=code_col,
        how="left",
    )


def join_seifa_to_mb_alloc(mb_df: pd.DataFrame, seifa_df: pd.DataFrame):
    # Defensive normalization
    mb_df = mb_df.copy()
    seifa_df = seifa_df.copy()
    mb_df.columns = [c.upper() for c in mb_df.columns]
    seifa_df.columns = [c.upper() for c in seifa_df.columns]
    if "SAL_CODE_2021" not in mb_df.columns or "SAL_CODE_2021" not in seifa_df.columns:
        raise KeyError(
            "SAL_CODE_2021 required in both MB allocation and SEIFA tables.")
    merged = mb_df.merge(
        seifa_df, on="SAL_CODE_2021", how="left", suffixes=("", "_SEIFA")
    )
    return merged


def pop_weighted_mean(x, pop):
    v = pd.to_numeric(x, errors="coerce")
    w = pd.to_numeric(pop, errors="coerce")
    mask = (~v.isna()) & (~w.isna())
    v, w = v[mask], w[mask]
    return (v * w).sum() / w.sum() if w.sum() else np.nan


def normalize_columns(df):
    df.columns = [c.upper().strip() for c in df.columns]
    return df


def normalize_code_columns(df):
    """Standardizes all code columns in the meshblock allocation dataframe."""
    col_map = {}
    for col in df.columns:
        lcol = col.lower().replace("-", "_").replace(" ", "_")
        if "sa2_code" in lcol and not lcol.endswith("2021"):
            col_map[col] = "SA2_CODE_2021"
        elif "poa_code" in lcol and not lcol.endswith("2021"):
            col_map[col] = "POA_CODE_2021"
        elif "lga_code" in lcol and not lcol.endswith("2021"):
            col_map[col] = "LGA_CODE_2021"
        elif "sal_code" in lcol and not lcol.endswith("2021"):
            col_map[col] = "SAL_CODE_2021"  # Add more as needed
    df = df.rename(columns=col_map)
    return df


def resolve_code_suffixes(
    df, codes=("SA2_CODE_2021", "POA_CODE_2021", "LGA_CODE_2021")
):
    # Ensure geo code columns are available and unsuffixed after merges
    for code in codes:
        x, y = f"{code}_X", f"{code}_Y"
        if x in df.columns and y in df.columns:
            df[code] = df[x].combine_first(df[y])
            df.drop([x, y], axis=1, inplace=True)
        elif x in df.columns:
            df[code] = df[x]
            df.drop([x], axis=1, inplace=True)
        elif y in df.columns:
            df[code] = df[y]
            df.drop([y], axis=1, inplace=True)
    return df


# Always coerce SAL_CODE_2021 to string and remove '.0' if present
def normalize_sal_code(df, col="SAL_CODE_2021"):
    if col in df.columns:
        df[col] = df[col].astype(str).str.replace(r"\.0$", "",
                                                  regex=True).str.zfill(5)
    return df


def meshblock_crosswalk(config):
    """
    Returns the meshblock-to-geography crosswalk DataFrame.
    """
    mb_path = config["downloads"] / "MB_2021_AUST.xlsx"
    df = pd.read_excel(mb_path, dtype=str)
    # Normalize column names
    df.columns = [c.strip().upper() for c in df.columns]
    expected_cols = [
        "MB_CODE_2021",
        "SA2_CODE_2021",
        "POA_CODE_2021",
        "LGA_CODE_2021",
        "SAL_CODE_2021",
    ]
    # Ensure required columns exist
    for col in expected_cols:
        if col not in df.columns:
            raise KeyError(
                f"Missing column {col} in meshblock allocation file.")
    return df[expected_cols]


def aggregate_and_export_geographic_levels(config):
    logging.info("🔁 Aggregating across geographic levels")
    ts_path = config["normalized"] / "solar_installation_time_series.csv"
    alloc_path = config["normalized"] / "sa2_allocations.csv"
    geojson_path = BASE_DIRS["geojson"] / "SA2_2021_AUST_GDA2020.geojson"
    out_dir = config["normalized"]
    check_file_exists(ts_path, context="aggregate_and_export_geographic_levels")
    check_file_exists(alloc_path,
                      context="aggregate_and_export_geographic_levels")
    ts = pd.read_csv(ts_path, dtype={"SA2_CODE": str})
    alloc = pd.read_csv(alloc_path, dtype=str)
    harmonize_geocode_columns(ts)
    harmonize_geocode_columns(alloc)
    check_columns_exist(
        ts, ["SA2_CODE"], context="aggregate_and_export_geographic_levels: ts"
    )
    check_columns_exist(
        alloc, ["SA2_CODE"],
        context="aggregate_and_export_geographic_levels: alloc"
    )
    if "Sector" not in ts.columns:
        ts["Sector"] = "Unspecified"
    join_cols = [
        "SA2_CODE",
        "LGA_CODE_2021",
        "LGA_NAME_2021",
        "SA3_CODE_2021",
        "SA3_NAME_2021",
        "SA4_CODE_2021",
        "SA4_NAME_2021",
        "GCCSA_CODE_2021",
        "GCCSA_NAME_2021",
        "STATE_CODE_2021",
        "STATE_NAME_2021",
    ]
    join_cols_present = [c for c in join_cols if c in alloc.columns]
    mapping = alloc[join_cols_present].drop_duplicates(subset="SA2_CODE")
    ts_merged = ts.merge(mapping, on="SA2_CODE", how="left")
    # Attach centroids if possible
    if geojson_path.exists():
        sa2_centroids = load_sa2_centroids(geojson_path)
        ts_merged = attach_sa2_coordinates(ts_merged, sa2_centroids)
    geo_levels = {
        "lga": ["LGA_CODE_2021", "LGA_NAME_2021"],
        "sa3": ["SA3_CODE_2021", "SA3_NAME_2021"],
        "sa4": ["SA4_CODE_2021", "SA4_NAME_2021"],
        "gccsa": ["GCCSA_CODE_2021", "GCCSA_NAME_2021"],
        "state": ["STATE_CODE_2021", "STATE_NAME_2021"],
    }
    value_cols = [
        c for c in ts_merged.columns if
        c in ["Installations_This_Year", "Capacity_kW"]
    ]
    drop_cols = ["Latitude", "Longitude", "Centroid"]
    for geo, group_cols in geo_levels.items():
        group_present = [c for c in group_cols if c in ts_merged.columns]
        group = group_present + ["Year", "Sector"]
        agg_cols = [c for c in value_cols if c not in drop_cols]
        if not all(col in ts_merged.columns for col in group):
            logging.warning(
                f"Skipping {geo.upper()} aggregation: group columns missing."
            )
            continue
        ts_grouped = (
            ts_merged.groupby(group, as_index=False)[agg_cols]
            .sum(min_count=1)
            .sort_values(group)
        )
        for c in drop_cols:
            if c in ts_grouped.columns:
                ts_grouped = ts_grouped.drop(columns=[c])
        output_ts = out_dir / f"robust_{geo}_time_series.csv"
        ts_grouped.to_csv(output_ts, index=False)
        logging.info(f"✅ Time Series: {output_ts.name} ({len(ts_grouped)})")
    # State/year/sector snapshot
    snapshot_cols = [c for c in value_cols if c not in drop_cols]
    group_snapshot = ["Year", "STATE_CODE_2021", "STATE_NAME_2021", "Sector"]
    if not all(c in ts_merged.columns for c in group_snapshot):
        logging.warning("Skipping state snapshot: group columns missing.")
        return
    snapshot = ts_merged.groupby(group_snapshot, as_index=False)[
        snapshot_cols].sum(
        min_count=1
    )
    if {"Latitude", "Longitude"}.issubset(ts_merged.columns):
        centroid_means = ts_merged.groupby(group_snapshot, as_index=False)[
            ["Latitude", "Longitude"]
        ].mean()
        snapshot = snapshot.merge(centroid_means, on=group_snapshot, how="left")
        snapshot["Centroid"] = snapshot.apply(
            lambda row: (
                f"{round(row.Latitude, 6)},{round(row.Longitude, 6)}"
                if pd.notnull(row.Latitude) and pd.notnull(row.Longitude)
                else ""
            ),
            axis=1,
        )
    snapshot_out = out_dir / "robust_state_snapshot.csv"
    snapshot.to_csv(snapshot_out, index=False)
    logging.info(f"✅ State snapshot written: {snapshot_out.name}")


def generate_sres_sa2_installations(config):
    install_xlsx = (
        config[
            "downloads"] / "sres-postcode-data-installations-2011-to-present.xls"
    )
    poa_xlsx = config["downloads"] / "POA_2021_AUST.xlsx"
    mb_xlsx = config["downloads"] / "MB_2021_AUST.xlsx"
    output_csv = config["normalized"] / "solar_installation_totals.csv"
    poa = pd.read_excel(poa_xlsx, dtype=str)
    solar_df = pd.read_excel(install_xlsx, sheet_name="SGU-Solar", dtype=str)
    solar_df.columns = solar_df.iloc[2].fillna("").str.strip()
    solar_data = (
        solar_df.iloc[3:].copy().rename(
            columns={solar_df.columns[0]: "Postcode"})
    )
    solar_data = solar_data[
        solar_data["Postcode"].str.match(r"^\d{1,4}$", na=False)]
    solar_data["Postcode"] = solar_data["Postcode"].astype(str).str.zfill(4)
    solar_long = solar_data.melt(
        id_vars=["Postcode"], var_name="Month", value_name="Install_Count"
    )
    solar_long[["Install_Month", "Install_Year"]] = solar_long[
        "Month"].str.extract(
        r"([A-Za-z]{3,9})\s+(\d{4})"
    )
    solar_long["Install_Count"] = (
        pd.to_numeric(solar_long["Install_Count"], errors="coerce")
        .fillna(0)
        .astype(int)
    )
    solar_yearly = solar_long.groupby("Postcode")[
        "Install_Count"].sum().reset_index()
    if "SA2_CODE_2021" in poa.columns and "POA_CODE_2021" in poa.columns:
        direct_map = poa[["POA_CODE_2021", "SA2_CODE_2021"]].drop_duplicates()
        solar_yearly["POA_CODE_2021"] = solar_yearly["Postcode"]
        merged = pd.merge(solar_yearly, direct_map, on="POA_CODE_2021",
                          how="left")
        sa2_installs = (
            merged.groupby("SA2_CODE_2021")["Install_Count"].sum().reset_index()
        )
        sa2_installs = sa2_installs.rename(
            columns={
                "SA2_CODE_2021": "SA2_CODE",
                "Install_Count": "Small_Solar_Installations",
            }
        )
        sa2_installs["Small_Solar_Installations"] = (
            sa2_installs["Small_Solar_Installations"].round().astype(int)
        )
        write_table(output_csv, sa2_installs)
        logging.info(f"✅ SA2 direct POA→SA2 mapping: {output_csv.resolve()}")
        return
    mb = pd.read_excel(mb_xlsx, dtype=str)
    poa = poa.rename(
        columns={"POA_CODE_2021": "Postcode", "MB_CODE_2021": "MB_CODE"})
    mb = mb.rename(
        columns={"MB_CODE_2021": "MB_CODE", "SA2_CODE_2021": "SA2_CODE"})
    solar_postcode_totals = (
        solar_yearly.groupby("Postcode")["Install_Count"].sum().to_dict()
    )
    poa = poa[poa["Postcode"].isin(solar_postcode_totals)]
    poa["Install_Count"] = poa["Postcode"].map(solar_postcode_totals)
    mb_counts = poa.groupby("Postcode")["MB_CODE"].count()
    poa["MB_Count"] = poa["Postcode"].map(mb_counts)
    poa["Install_per_MB"] = poa["Install_Count"] / poa["MB_Count"]
    poa_sa2 = (
        poa.merge(mb, on="MB_CODE", how="left")
        .dropna(subset=["SA2_CODE"])
        .drop_duplicates()
    )
    sa2_installs = poa_sa2.groupby("SA2_CODE")[
        "Install_per_MB"].sum().reset_index()
    sa2_installs = sa2_installs.rename(
        columns={"SA2_CODE": "SA2_CODE",
                 "Install_per_MB": "Small_Solar_Installations"}
    )
    sa2_installs["Small_Solar_Installations"] = (
        sa2_installs["Small_Solar_Installations"].round().astype(int)
    )
    write_table(output_csv, sa2_installs)
    logging.info(f"✅ SA2 MB fallback mapping: {output_csv.resolve()}")


def generate_unified_large_scale_solar_summary(config):
    summary_frames = []

    def parse_cer_xls(path: Path, label: str) -> pd.DataFrame:
        import pandas as pd

        # Use the correct header row (row index 3)
        df = pd.read_excel(path, header=3)
        df.columns = [str(col).strip() for col in df.columns]

        # Detect and rename Accreditation Code
        acc_code_col = next(
            (
                col
                for col in df.columns
                if "accreditation" in col.lower() and "code" in col.lower()
            ),
            None,
        )
        if not acc_code_col:
            raise KeyError("Accreditation_Code column could not be located.")
        df = df.rename(columns={acc_code_col: "Accreditation_Code"})

        # Detect and rename Installed Capacity
        capacity_col = next(
            (col for col in df.columns if "capacity" in col.lower()), None
        )
        if not capacity_col:
            raise KeyError("Installed_Capacity_MW column could not be located.")
        df = df.rename(columns={capacity_col: "Installed_Capacity_MW"})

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
        valid_cols = [col for col in col_map if col in df.columns]
        df = df[["Accreditation_Code", "Installed_Capacity_MW"] + valid_cols]
        df = df.rename(
            columns={k: v for k, v in col_map.items() if k in df.columns})

        # Add derived and metadata columns
        df["Data_Source"] = label
        df["Installed_Capacity_kW"] = (
            pd.to_numeric(df["Installed_Capacity_MW"], errors="coerce") * 1000
        ).round(2)
        df["Postcode"] = df["Postcode"].astype(str).str.zfill(4)

        # Remove obviously invalid Accreditation Codes
        df = df[df["Accreditation_Code"].notnull()]
        df = df[df["Accreditation_Code"].astype(str).str.len() > 2]
        df = df[~df["Accreditation_Code"].astype(str).str.match(
            r"\d{4}-\d{2}-\d{2}")]

        # Clean whitespace
        if "Station_Name" in df.columns:
            df["Station_Name"] = df["Station_Name"].astype(str).str.strip()
        if "Fuel_Sources" in df.columns:
            df["Fuel_Sources"] = df["Fuel_Sources"].astype(str).str.strip()

        return df

    sources = [
        (
            config["downloads"]
            / "historical-accredited-power-stations-and-projects.xls",
            "CER Historical",
        ),
        (config["downloads"] / "power-stations-and-projects-status.xls",
         "CER Status"),
    ]
    for path, label in sources:
        if path.exists():
            try:
                summary_frames.append(parse_cer_xls(path, label))
            except Exception as e:
                logging.error(f"Failed parsing {path}: {e}")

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


def generate_metrics_table(config):
    demo = pd.read_csv(config["normalized"] / "sa2_demographics.csv", dtype=str)
    installs = pd.read_csv(
        config["normalized"] / "solar_installation_totals.csv", dtype=str
    )
    alloc = pd.read_csv(config["normalized"] / "sa2_allocations.csv", dtype=str)
    join_id = "SA2_CODE"
    alloc = alloc.rename(
        columns={c: join_id for c in alloc.columns if c.startswith(join_id)}
    )
    installs = installs.rename(
        columns={c: join_id for c in installs.columns if c.startswith(join_id)}
    )
    demo = demo.rename(
        columns={c: join_id for c in demo.columns if c.startswith(join_id)}
    )
    for label, df in [("alloc", alloc), ("installs", installs), ("demo", demo)]:
        dups = df[df.duplicated(subset=[join_id], keep=False)]
        if not dups.empty:
            logging.warning(
                f"⚠️ Duplicated {join_id} values found in {label}: {dups[join_id].tolist()}"
            )
            df.drop_duplicates(subset=[join_id], inplace=True)
    merged = alloc.merge(demo, on=join_id, how="left",
                         suffixes=("", "_demo")).merge(
        installs, on=join_id, how="left", suffixes=("", "_installs")
    )
    merged = coerce_numeric(
        merged, ["Population", "Dwelling_Count", "Small_Solar_Installations"]
    )
    merged["Small_Solar_Installations"] = (
        merged["Small_Solar_Installations"].fillna(0).astype(int)
    )
    merged["Population"] = merged["Population"].fillna(0).astype(int)
    merged["Dwelling_Count"] = merged["Dwelling_Count"].fillna(0).astype(int)

    merged["Per_Capita_Installations"] = np.where(
        merged["Population"] >= 1,
        (
            merged["Small_Solar_Installations"].astype(float)
            / merged["Population"].astype(float)
        ).round(4),
        np.nan,
    )

    # Installations per 1000 dwellings,
    # e.g. dwellings = 4599, installations = 1714
    # 1714 / (4599 / 1000) = 1714 / 4.599 = 372.69 installations per 1000 dwellings
    merged["Installations_Per_1000_Dwellings"] = np.where(
        merged["Dwelling_Count"] >= 1,
        (
            merged["Small_Solar_Installations"].astype(float)
            / (merged["Dwelling_Count"].astype(float) / 1000)
        ).round(2),
        np.nan,
    )

    # Installations per 1000 dwellings using 1:1000th scaling, to be scaled up in the UI later with a height map
    merged["Installations_Per_Dwelling_Scaled"] = np.where(
        merged["Dwelling_Count"] >= 1,
        (
            merged["Small_Solar_Installations"].astype(float)
            / merged["Dwelling_Count"].astype(float)
            / 1000
        ).round(6),
        np.nan,
    )

    for c in [
        "Per_Capita_Installations",
        "Installations_Per_1000_Dwellings",
        "Installations_Per_Dwelling_Scaled",
    ]:
        merged[c] = merged[c].replace([np.inf, -np.inf], np.nan)

    output_csv = config["normalized"] / "solar_installation_metrics.csv"
    write_table(output_csv, merged)
    logging.info(f"✅ SA2 metrics table saved: {output_csv.resolve()}")

    # --- Attach SA2 centroids ---
    geojson_path = config["geojson"] / "SA2_2021_AUST_GDA2020.geojson"
    if geojson_path.exists():
        centroids = load_sa2_centroids(geojson_path)
        metrics = pd.read_csv(output_csv, dtype=str)
        metrics = attach_sa2_coordinates(metrics, centroids)
        write_table(output_csv, metrics)
        logging.info("✅ Centroids added to SA2 metrics table.")


def generate_sres_sa2_installations_time_series(config):
    install_xlsx = (
        config[
            "downloads"] / "sres-postcode-data-installations-2011-to-present.xls"
    )
    poa_xlsx = config["downloads"] / "POA_2021_AUST.xlsx"
    mb_xlsx = config["downloads"] / "MB_2021_AUST.xlsx"
    output_csv = config["normalized"] / "solar_installation_time_series.csv"

    # --- Validate input Excel files before reading ---
    for path, label in [
        (install_xlsx, "SGU-Solar Installations XLS"),
        (poa_xlsx, "POA Alloc XLS"),
        (mb_xlsx, "MB Alloc XLS"),
    ]:
        validate_excel_file(
            path, context=f"generate_sres_sa2_installations_time_series:{label}"
        )

    # === Load and clean installation data ===
    solar_df = pd.read_excel(install_xlsx, sheet_name="SGU-Solar", dtype=str)
    solar_df.columns = solar_df.iloc[2].fillna("").str.strip()
    solar_data = (
        solar_df.iloc[3:].copy().rename(
            columns={solar_df.columns[0]: "Postcode"})
    )
    solar_data = solar_data[
        solar_data["Postcode"].str.match(r"^\d{1,4}$", na=False)]
    solar_data["Postcode"] = solar_data["Postcode"].astype(str).str.zfill(4)

    # === Pivot to long format and extract year ===
    solar_long = solar_data.melt(
        id_vars=["Postcode"], var_name="Month", value_name="Install_Count"
    )
    solar_long["Install_Count"] = (
        pd.to_numeric(solar_long["Install_Count"], errors="coerce")
        .fillna(0)
        .astype(int)
    )

    # Normalize months like 'Jan 2012' to extract the year
    solar_long["Year"] = solar_long["Month"].str.extract(r"(\d{4})").astype(
        float)
    solar_long = solar_long.dropna(subset=["Year"])
    solar_long["Year"] = solar_long["Year"].astype(int)

    # === Aggregate yearly install counts per Postcode ===
    yearly_postcode = solar_long.groupby(["Postcode", "Year"], as_index=False)[
        "Install_Count"
    ].sum()

    # === Prepare geographic lookup tables ===
    poa = pd.read_excel(poa_xlsx, dtype=str).rename(
        columns={"POA_CODE_2021": "Postcode", "MB_CODE_2021": "MB_CODE"}
    )
    poa["Postcode"] = poa["Postcode"].astype(str).str.zfill(4)
    mb = pd.read_excel(mb_xlsx, dtype=str).rename(
        columns={"MB_CODE_2021": "MB_CODE", "SA2_CODE_2021": "SA2_CODE"}
    )

    results = []

    for year in sorted(yearly_postcode["Year"].unique()):
        logging.info(f"📆 Mapping year {year}")
        year_df = yearly_postcode[yearly_postcode["Year"] == year]
        postcode_totals = year_df.set_index("Postcode")[
            "Install_Count"].to_dict()

        poa_year = poa[poa["Postcode"].isin(postcode_totals)].copy()
        poa_year["Install_Count"] = poa_year["Postcode"].map(postcode_totals)
        mb_counts = poa_year.groupby("Postcode")["MB_CODE"].transform("count")
        poa_year["Install_per_MB"] = poa_year["Install_Count"] / mb_counts
        poa_sa2 = (
            poa_year.merge(mb, on="MB_CODE", how="left")
            .dropna(subset=["SA2_CODE"])
            .drop_duplicates()
        )

        # === Weighted sum across SA2 ===
        sa2_installs = poa_sa2.groupby("SA2_CODE", as_index=False)[
            "Install_per_MB"
        ].sum()
        sa2_installs = sa2_installs.rename(
            columns={"Install_per_MB": "Installations_This_Year"}
        )
        sa2_installs["Year"] = year
        sa2_installs["Installations_This_Year"] = (
            sa2_installs["Installations_This_Year"].round().astype(int)
        )
        results.append(sa2_installs)

    if results:
        out = pd.concat(results, ignore_index=True).sort_values(
            ["SA2_CODE", "Year"])
        write_table(output_csv, out)
        logging.info(
            f"✅ Time series written: {output_csv.resolve()} ({len(out)})")

    else:
        logging.warning(
            "⚠️ No installation time series data could be generated.")


def generate_postcode_summary(config):
    install_xlsx = (
        config[
            "downloads"] / "sres-postcode-data-installations-2011-to-present.xls"
    )
    capacity_xlsx = (
        config["downloads"] / "sres-postcode-data-capacity-2011-to-present.xls"
    )
    output_csv = config["normalized"] / "postcode_summary.csv"
    inst = pd.read_excel(install_xlsx, sheet_name="SGU-Solar", dtype=str)
    cap = pd.read_excel(capacity_xlsx, sheet_name="SGU-Solar", dtype=str)
    for df in (inst, cap):
        df.columns = df.iloc[2].fillna("").str.strip()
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
        pd.to_numeric(long_inst["Install_Count"], errors="coerce").fillna(
            0).astype(int)
    )
    long_cap["Capacity_kW"] = (
        pd.to_numeric(long_cap["Capacity_kW"], errors="coerce").fillna(
            0).astype(float)
    )
    pc_installs = long_inst.groupby("Postcode", as_index=False)[
        "Install_Count"].sum()
    pc_capacity = long_cap.groupby("Postcode", as_index=False)[
        "Capacity_kW"].sum()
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


def get_independent_steps(step_list, completed):
    """Return steps that are ready to run (all dependencies met)."""
    ready = []
    for step in step_list:
        if step in completed:
            continue
        deps = DEPENDENCIES.get(step, [])
        if all(dep in completed for dep in deps):
            ready.append(step)
    return ready


def call_geographic_aggregation_check_with_best_col(
    path, check_fn, col_candidates=None
):
    """Call the given aggregation check with the best available region column."""
    df = pd.read_csv(path, nrows=100)  # Only sample for header
    if col_candidates is None:
        col_candidates = []
    found_col = None
    for col in col_candidates:
        if col in df.columns:
            found_col = col
            break
    if found_col is not None:
        logging.info(
            f"[QA] Using region column '{found_col}' for {os.path.basename(path)}"
        )
        check_fn(path, region_col=found_col)
    else:
        logging.warning(
            f"[QA] No suitable region column found for {os.path.basename(path)}. Columns: {df.columns.tolist()}"
        )  # Optionally, still call with default arguments or skip  # check_fn(path)  # Uncomment if safe


def run_enhanced_geographic_aggregation_checks():
    paths = [
        "normalized/robust_state_time_series.csv",
        "normalized/robust_gccsa_time_series.csv",
        "normalized/robust_sa4_time_series.csv",
        "normalized/robust_sa3_time_series.csv",
        "normalized/robust_lga_time_series.csv",
        "normalized/solar_installation_time_series.csv",
    ]
    col_priority = {
        "state": [
            "STATE_NAME_2021",
            "STATE_NAME21",
            "STATE_NAME",
            "STATE_CODE_2021",
            "STATE_CODE21",
        ],
        "gccsa": ["GCCSA_NAME_2021", "GCCSA_NAME21", "GCCSA_NAME"],
        "sa4": [
            "SA4_CODE_2021",
            "SA4_NAME_2021",
            "SA4_CODE21",
            "SA4_NAME21",
            "SA4_NAME",
        ],
        "sa3": [
            "SA3_CODE_2021",
            "SA3_NAME_2021",
            "SA3_CODE21",
            "SA3_NAME21",
            "SA3_NAME",
        ],
        "lga": [
            "LGA_CODE_2021",
            "LGA_NAME_2021",
            "LGA_CODE21",
            "LGA_NAME21",
            "LGA_NAME",
        ],
        "sa2": [
            "SA2_CODE_2021",
            "SA2_NAME_2021",
            "SA2_CODE21",
            "SA2_NAME21",
            "SA2_NAME",
        ],
    }
    for p in paths:
        if not os.path.exists(p):
            logging.warning(f"[QA] File does not exist: {p}")
            continue
        region = None
        for key in col_priority.keys():
            if key in p:
                region = key
                break
        if not region and "solar_installation_time_series" in p:
            region = "sa2"
        if not region:
            logging.warning(f"[QA] Could not determine region for {p}")
            continue
        call_geographic_aggregation_check_with_best_col(
            p, enhanced_geographic_aggregation_check, col_priority[region]
        )


def run_pipeline_parallel(
    sources: dict,
    processing_steps: list,
    config: dict,
    max_workers: int = 4,
):
    # --- 1. Download and pre-extract (always serial: I/O+disk) ---
    download_all_with_cache(sources, BASE_DIRS["downloads"], CACHE_FILE)
    if config.get("xls_extensions"):
        ensure_xls_extensions(BASE_DIRS["downloads"], config["xls_extensions"])
    if "zip_files" in config and config["zip_files"]:
        extract_shapefile_zips(
            BASE_DIRS["downloads"], BASE_DIRS["extracted"], config["zip_files"]
        )

    completed = set()
    pending = set(processing_steps)
    running_futures = {}
    exception_list = []
    results = {}

    # --- 2. Parallel execution of pipeline steps ---
    with concurrent.futures.ThreadPoolExecutor(
        max_workers=max_workers) as executor:
        while pending:
            ready = get_independent_steps(pending, completed)
            if not ready and running_futures:
                # Wait for at least one running future to complete
                done, _ = concurrent.futures.wait(
                    running_futures.keys(),
                    return_when=concurrent.futures.FIRST_COMPLETED,
                )
                for fut in done:
                    step_name = running_futures.pop(fut)
                    try:
                        results[step_name] = fut.result()
                        completed.add(step_name)
                        logging.info(f"✅ Step complete: {step_name}")
                    except Exception as exc:
                        logging.error(
                            f"❌ Step failed: {step_name}\n{traceback.format_exc()}"
                        )
                        exception_list.append((step_name, exc))
                continue
            elif not ready:
                # Deadlock - should not happen if DEPENDENCIES are correct
                logging.error(
                    "No ready steps, but pipeline not complete; check dependencies!"
                )
                break

            for step in ready:
                logging.info(f"▶️ Submitting step: {step}")
                fut = executor.submit(globals()[step], config)
                running_futures[fut] = step
                pending.remove(step)

        # Final draining of remaining futures
        for fut in concurrent.futures.as_completed(running_futures):
            step_name = running_futures[fut]
            try:
                results[step_name] = fut.result()
                completed.add(step_name)
                logging.info(f"✅ Step complete: {step_name}")
            except Exception as exc:
                logging.error(
                    f"❌ Step failed: {step_name}\n{traceback.format_exc()}")
                exception_list.append((step_name, exc))

    # --- 3. QA and post-processing (sequential, as depends on most outputs) ---

    # Time series QC
    main_ts_path = BASE_DIRS[
                       "normalized"] / "solar_installation_time_series.csv"
    enhanced_time_series_quality_control(main_ts_path)
    for region in ["state", "gccsa", "sa4", "sa3", "lga"]:
        path = BASE_DIRS["normalized"] / f"robust_{region}_time_series.csv"
        if path.exists():
            enhanced_time_series_quality_control(path)

    # Region-by-region aggregation checks (robust, with col_priority auto-selection)
    run_enhanced_geographic_aggregation_checks()

    # Enrichment (only if all prerequisites exist)
    metrics_path = BASE_DIRS["normalized"] / "solar_installation_metrics.csv"
    tenure_path = BASE_DIRS["normalized"] / "sa2_tenure.csv"
    roof_path = BASE_DIRS["normalized"] / "roof_suitability.csv"
    grid_path = BASE_DIRS["normalized"] / "grid_hosting_capacity.csv"
    out_path = BASE_DIRS[
                   "normalized"] / "solar_installation_metrics_enriched.csv"
    if all(Path(p).exists() for p in
           [metrics_path, tenure_path, roof_path, grid_path]):
        enrich_metrics_sector_commercial(
            metrics_path, tenure_path, roof_path, grid_path, out_path
        )

    # Forecasting and benchmarks (if outputs exist)
    run_forecast_for_geos(config)
    run_benchmark_vs_apvi(config, region="state")

    if exception_list:
        raise RuntimeError(f"Pipeline completed with errors: {exception_list}")
    logging.info(
        "✅ All pipeline steps and post-processing complete (parallelized).")


def post_pipeline_merge():
    merge_solar_metrics_with_geojson(
        csv_path="normalized/solar_installation_metrics_with_seifa.csv",
        geojson_path="geojson/SA2_2021_AUST_GDA2020.geojson",
        output_path="normalized/merged_kepler_ready.geojson",
    )


if __name__ == "__main__":
    run_pipeline_parallel(SOURCE_URLS, PIPELINE_STEPS, PIPELINE_CONFIG)
    post_pipeline_merge()
