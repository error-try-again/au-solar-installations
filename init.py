import argparse
import concurrent.futures
import functools
import hashlib
import json
import logging
import os
import tempfile
import time
import traceback
import zipfile
from asyncio import as_completed
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse
import openpyxl
import networkx as nx
import matplotlib.pyplot as plt
import geopandas as gpd
import numpy as np
import pandas as pd
import requests
from geopandas import GeoDataFrame
from requests.adapters import HTTPAdapter, Retry
from shapely.geometry import Point, shape
from tqdm import tqdm

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s",
                    handlers=[logging.FileHandler("pipeline.log", mode="w"), logging.StreamHandler()], )

BASE_DIRS = {"downloads": Path("downloads"), "extracted": Path("extracted"), "geojson": Path("geojson"),
             "normalized": Path("normalized"), }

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
    "ABS_Datapacks_2021": "https://www.abs.gov.au/census/find-census-data/datapacks/download/2021_GCP_all_for_AUS_short-header.zip",
    "SA2_2021_Alloc": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/SA2_2021_AUST.xlsx",
    "POA_2021_Alloc": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/POA_2021_AUST.xlsx",
    "MB_2021_Alloc": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/MB_2021_AUST.xlsx",
    "SA2_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/SA2_2021_AUST_SHP_GDA2020.zip",
    "POA_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/POA_2021_AUST_GDA2020_SHP.zip",
    "SAL_2021_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/SAL_2021_AUST_GDA2020_SHP.zip",
    "MB_2021_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/MB_2021_AUST_SHP_GDA2020.zip",
    "SA1_2021_Shapefile": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/digital-boundary-files/SA1_2021_AUST_SHP_GDA2020.zip",
    "CER_Postcode_Installations_2011_Present": "https://cer.gov.au/document/sres-postcode-data-installations-2011-to-present",
    "CER_Postcode_Capacity_2011_Present": "https://cer.gov.au/document/sres-postcode-data-capacity-2011-to-present",
    "LARGE_SOLAR_2021_HISTORICAL": "https://cer.gov.au/document/historical-accredited-power-stations-and-projects",
    "CER_Power_Stations_Status": "https://cer.gov.au/document/power-stations-and-projects-status",
    "Mesh_Block_Counts_2021": "https://www.abs.gov.au/census/guide-census-data/mesh-block-counts/2021/Mesh%20Block%20Counts%2C%202021.xlsx",
    "LGA_2021_AUST": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/LGA_2021_AUST.xlsx",
    "SA1_SEIFA": "https://www.abs.gov.au/statistics/people/people-and-communities/socio-economic-indexes-areas-seifa-australia/2021/Statistical%20Area%20Level%201%2C%20Indexes%2C%20SEIFA%202021.xlsx",
    "SA1_2021_ALLOC": "https://www.abs.gov.au/statistics/standards/australian-statistical-geography-standard-asgs-edition-3/jul2021-jun2026/access-and-downloads/allocation-files/SA1_2021_AUST.xlsx", }

CER_FILES = ["sres-postcode-data-capacity-2011-to-present", "sres-postcode-data-installations-2011-to-present",
             "historical-accredited-power-stations-and-projects", "power-stations-and-projects-status", ]

PIPELINE_CONFIG = {"downloads": BASE_DIRS["downloads"], "normalized": BASE_DIRS["normalized"],
                   "geojson": BASE_DIRS["geojson"], "extracted": BASE_DIRS["extracted"], "xls_extensions": CER_FILES,
                   "zip_files": ["MB_2021_AUST_SHP_GDA2020.zip", "SAL_2021_AUST_GDA2020_SHP.zip",
                                 "SA1_2021_AUST_SHP_GDA2020.zip"],
                   "convert_shapefiles": True, "attach_centroids": [
        {"geojson_path": BASE_DIRS["geojson"] / "SA1_2021_AUST_GDA2020.geojson",
         "target_path": BASE_DIRS["normalized"] / "solar_installation_metrics_sa1.csv", "geojson_id_col": "SA1_CODE21",
         "target_id_col": "SA1_CODE_2021", "lat_col": "Latitude", "lng_col": "Longitude", }], }

# Parse global --nocache argument
parser = argparse.ArgumentParser()
parser.add_argument("--nocache", action="store_true", help="Disable caching across the pipeline")
args, _ = parser.parse_known_args()
NO_CACHE = args.nocache


def purge_all_cached_outputs(config):
    cache_dirs = [config["normalized"], config["geojson"], config["extracted"]]
    for cache_dir in cache_dirs:
        for f in cache_dir.rglob("*.*"):
            try:
                f.unlink()
                logging.info(f"🧹 Deleted cached file: {f}")
            except Exception as e:
                logging.warning(f"⚠️ Failed deleting {f}: {e}")


if NO_CACHE:
    logging.info("🚫 Caching disabled; purging existing caches.")
    purge_all_cached_outputs(PIPELINE_CONFIG)


def tqdm_log(msg, level='info'):
    """
    Logs to tqdm.write if any tqdm bars are active, otherwise falls back to logging.
    """
    try:
        tqdm.write('\n' + msg)
    except Exception:
        getattr(logging, level)(msg)


def check_file_exists(fpath, error=True, context=""):
    if not Path(fpath).exists():
        msg = f"Required file missing: {fpath}"
        logging.error(f"{msg} | {context}")
        if error:
            raise FileNotFoundError(msg)


def file_exists_anywhere(fname):
    for k, base in BASE_DIRS.items():
        fpath = base / fname
        if fpath.exists():
            return True
    return False


def enhanced_geographic_aggregation_check(timeseries_path, region_col=None, agg_col="Installations_This_Year"):
    """
    Enhanced QA: Checks that aggregated time series by region sum to expected values.
    Handles dynamic selection of grouping columns.
    """
    timeseries_path = str(timeseries_path)
    logging.info(f"[QA] Checking time series aggregation: {timeseries_path}")

    df = pd.read_csv(timeseries_path)
    cols = set(df.columns)
    group_candidates = [region_col,  # User-supplied, preferred if present
                        "STATE_NAME_2021", "STATE_CODE_2021", "GCCSA_NAME_2021", "GCCSA_CODE_2021", "SA4_NAME_2021",
                        "SA4_CODE_2021", "SA3_NAME_2021", "SA3_CODE_2021", "LGA_NAME_2021", "LGA_CODE_2021",
                        "SA2_NAME_2021", "SA2_CODE_2021", "POA_CODE_2021", ]

    # Build group columns (remove Nones, use only those present)
    group_cols = [col for col in group_candidates if col and col in cols]

    # Fallback: pick any _NAME_2021 or _CODE_2021 col
    if not group_cols:
        group_cols = [c for c in cols if c.endswith("_NAME_2021") or c.endswith("_CODE_2021")]
        if group_cols:
            logging.warning(f"[QA] No explicit region column found; fallback to {group_cols}")

    # Add 'Year' for time series, if present
    if "Year" in cols and "Year" not in group_cols:
        group_cols.append("Year")

    if not group_cols:
        logging.warning(f"[QA] No grouping columns found for {timeseries_path}; skipping.")
        return

    if agg_col not in cols:
        logging.warning(f"[QA] Column {agg_col} not found in {timeseries_path}; skipping.")
        return

    # Perform groupby/aggregation
    try:
        grouped = df.groupby(group_cols)[agg_col].sum().reset_index()
        logging.info(f"[QA] Aggregated by {group_cols}:")
        logging.info(f"\n{grouped.head(10)}")
        if grouped[agg_col].isnull().any():
            logging.warning(f"[QA] Nulls found after aggregation in {timeseries_path}")
    except Exception as e:
        logging.error(f"[QA] Groupby/aggregation failed for {timeseries_path}: {e}")


def enhanced_time_series_quality_control(timeseries_path, year_col="Year", value_col="Installations_This_Year",
    region_col=None, ):
    """
    Enhanced QA: Time series checks for missing years, NaNs, negatives, duplicate rows, outliers.
    """
    timeseries_path = str(timeseries_path)
    logging.info(f"[QA] Running time series quality control: {timeseries_path}")
    df = pd.read_csv(timeseries_path)

    # Try to infer region column if not given
    if region_col is None:
        possible = [c for c in df.columns if c.endswith("_NAME_2021") or c.endswith("_CODE_2021")]
        region_col = possible[0] if possible else None

    if region_col is None or region_col not in df.columns:
        logging.warning(f"[QA] Could not detect region column in {timeseries_path}; skipping region checks.")
    else:
        # Check for missing regions
        missing_regions = df[region_col].isnull().sum()
        if missing_regions > 0:
            logging.warning(f"[QA] {missing_regions} rows missing region in {region_col}")

    # Check for missing years
    if year_col not in df.columns:
        logging.warning(f"[QA] No '{year_col}' column in {timeseries_path}; skipping year checks.")
    else:
        min_year, max_year = df[year_col].min(), df[year_col].max()
        all_years = set(range(int(min_year), int(max_year) + 1))
        actual_years = set(df[year_col].dropna().astype(int))
        missing_years = all_years - actual_years
        if missing_years:
            logging.warning(f"[QA] Missing years in {timeseries_path}: {sorted(missing_years)}")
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
                logging.warning(f"[QA] {n_outliers} extreme outliers in {value_col} (|z|>5)")
    else:
        logging.warning(f"[QA] Column {value_col} not found in {timeseries_path}")

    # Duplicates
    n_dupes = df.duplicated().sum()
    if n_dupes > 0:
        logging.warning(f"[QA] {n_dupes} duplicate rows found in {timeseries_path}")

    logging.info(f"[QA] Quality control finished for {timeseries_path}")


def attach_centroids_to_df(df, geojson_path, code_col, out_lat="Latitude", out_lng="Longitude"):
    gdf = gpd.read_file(geojson_path)

    # Attempt to find the matching code column in the GeoJSON file
    geojson_code_candidates = [code_col, "POA_CODE21", "POA_CODE_2021", "postcode", "Postcode", ]
    geojson_code_col = next((c for c in geojson_code_candidates if c in gdf.columns), None)

    if geojson_code_col is None:
        raise KeyError(f"No matching postcode field found in {geojson_path.name}. Columns: {gdf.columns}")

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
    merged = df.merge(gdf[[geojson_code_col, out_lat, out_lng]].rename(columns={geojson_code_col: code_col}),
                      on=code_col, how="left", )

    return merged


def fetch_sa1_seifa(seifa_xlsx_path, cache_path=Path("normalized/seifa_sa1_2021.csv"), force=False, ):
    """
    Loads SA1-level SEIFA (2021) Table 1, assigning unambiguous column names.
    """
    if Path(cache_path).exists() and not force:
        logging.info(f"✅ Using cached SA1 SEIFA at {cache_path}")
        return pd.read_csv(cache_path, dtype=str)

    # Assign correct column names
    seifa_columns = ["SA1_CODE_2021", "IRSD_SCORE", "IRSD_DECILE",  # Disadvantage
                     "IRSAD_SCORE", "IRSAD_DECILE",  # Advantage/Disadvantage
                     "IER_SCORE", "IER_DECILE",  # Economic Resources
                     "IEO_SCORE", "IEO_DECILE",  # Education/Occupation
                     "Population", ]
    df = pd.read_excel(seifa_xlsx_path, sheet_name="Table 1", header=5, nrows=99999, dtype=str)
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


def attach_centroids_to_table(geojson_path: Path, target_path: Path, geojson_id_col: str, target_id_col: str,
    lat_col: str = "Latitude", lng_col: str = "Longitude", ):
    gdf = gpd.read_file(geojson_path)
    # Project to Albers for centroid, then back to WGS84 for coordinates
    if gdf.crs is None or not gdf.crs.is_projected:
        gdf = gdf.to_crs(epsg=3577)
    centroids_proj = gdf.geometry.centroid
    centroids_wgs = centroids_proj.to_crs(epsg=4326)
    gdf["Latitude"] = centroids_wgs.y
    gdf["Longitude"] = centroids_wgs.x
    gdf["Centroid"] = gdf.apply(lambda row: f"{row.Latitude},{row.Longitude}", axis=1)
    centroids = gdf[[geojson_id_col, "Latitude", "Longitude", "Centroid"]].rename(
        columns={geojson_id_col: target_id_col})
    table = pd.read_csv(target_path, dtype=str)
    centroids[target_id_col] = centroids[target_id_col].astype(str)
    table[target_id_col] = table[target_id_col].astype(str)
    # Drop if columns exist
    for col in ["Latitude", "Longitude", "Centroid"]:
        if col in table.columns:
            table = table.drop(columns=[col])
    merged = table.merge(centroids, on=target_id_col, how="left")
    merged["Latitude"] = pd.to_numeric(merged["Latitude"], errors="coerce").round(6)
    merged["Longitude"] = pd.to_numeric(merged["Longitude"], errors="coerce").round(6)
    write_table(target_path, merged)
    logging.info(f"✅ Centroids added to {target_path.name} using {geojson_path.name}")


def fetch_sa1_to_sa2_allocation(crosswalk_path="SA1_2021_AUST.xlsx", cache_path=Path("normalized/sa1_to_sa2.csv"),
    force=False, ):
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
            "SA2_CODE_2021": "SA2_CODE", "sa2_code_2021": "SA2_CODE", "sa2_code": "SA2_CODE",
            "SA2 Maincode 2021": "SA2_CODE", "LGA_CODE_2021": "LGA_CODE", "lga_code": "LGA_CODE",
            "lga_code_2021": "LGA_CODE", "GCCSA_CODE_2021": "GCCSA_CODE", "gccsa_code_2021": "GCCSA_CODE",
            # add more as required
        }
    for src, tgt in mapping.items():
        if src in df.columns and tgt not in df.columns:
            df.rename(columns={src: tgt}, inplace=True)
    return df if not inplace else None


def join_seifa_metrics(main_df: pd.DataFrame, seifa_df: pd.DataFrame, seifa_value_cols: list = None,
    diagnostics: bool = True, ) -> pd.DataFrame:
    def get_sa2_code_column(df):
        for col in ("SA2_CODE_2021", "SA2_CODE"):
            if col in df.columns:
                return col
        raise KeyError(f"Neither 'SA2_CODE_2021' nor 'SA2_CODE' found in columns: {df.columns}")

    # --- Dynamically resolve join columns
    join_key_main = get_sa2_code_column(main_df)
    join_key_seifa = get_sa2_code_column(seifa_df)

    if seifa_value_cols is None:
        seifa_value_cols = [col for col in seifa_df.columns if col != join_key_seifa]

    enriched = pd.merge(main_df, seifa_df[[join_key_seifa] + seifa_value_cols], left_on=join_key_main,
                        right_on=join_key_seifa, how="left", )

    if diagnostics:
        missing = enriched[enriched[seifa_value_cols[0]].isna()]
        if not missing.empty:
            logging.warning(f"⚠️ SEIFA join failed for {len(missing)} rows on key {join_key_main}")
    return enriched


# TODO: pull cer dataset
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


# TODO: pull cer dataset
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


# TODO: pull cer dataset
def flatten_certificates(entries):
    records = []
    for entry in entries:
        action_type = entry.get("actionType")
        completed_time = entry.get("completedTime")
        for cert in entry.get("certificateRanges", []):
            record = {"actionType": action_type, "completedTime": completed_time,
                      "certificateType": cert.get("certificateType"), "generationYear": cert.get("generationYear"),
                      "generationState": cert.get("generationState"),
                      "generationMonth": cert.get("generationMonth", {}).get("displayName"),
                      "startSerialNumber": cert.get("startSerialNumber"),
                      "endSerialNumber": cert.get("endSerialNumber"),
                      "accreditationCode": cert.get("accreditationCode"), "ownerAccount": cert.get("ownerAccount"),
                      "status": cert.get("status"), "fuelSource": cert.get("fuelSource"),
                      "registeredPersonNumber": cert.get("registeredPersonNumber"),
                      "creationDate": cert.get("creationDate"), }
            try:
                record["certificateCount"] = (int(cert["endSerialNumber"]) - int(cert["startSerialNumber"]) + 1)
            except Exception:
                record["certificateCount"] = None
            records.append(record)
    return pd.DataFrame(records)


def generate_seifa_sa1_2021(config):
    seifa_xlsx = config["downloads"] / "Statistical%20Area%20Level%201%2C%20Indexes%2C%20SEIFA%202021.xlsx"
    output_csv = config["normalized"] / "seifa_sa1_2021.csv"
    fetch_sa1_seifa(seifa_xlsx, output_csv, force=True)
    logging.info(f"✅ SEIFA SA1 CSV generated: {output_csv.resolve()}")


# --- Meshblock crosswalk production sequence, robust to missing geographies ---
def meshblock_crosswalk(config, required_geos=["SA2_CODE_2021", "POA_CODE_2021", "LGA_CODE_2021", "SAL_CODE_2021"], ):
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
            df = df.merge(poa_df[["MB_CODE_2021", "POA_CODE_2021"]], on="MB_CODE_2021", how="left")
            patched = True
        else:
            logging.warning("POA_2021_AUST.xlsx missing expected columns.")
    if "LGA_CODE_2021" not in df.columns:
        lga_path = config["downloads"] / "LGA_2021_AUST.xlsx"
        check_file_exists(lga_path, context="meshblock_crosswalk-LGA")
        lga_df = pd.read_excel(lga_path, dtype=str)
        lga_df.columns = [c.strip().upper() for c in lga_df.columns]
        if {"MB_CODE_2021", "LGA_CODE_2021"}.issubset(lga_df.columns):
            df = df.merge(lga_df[["MB_CODE_2021", "LGA_CODE_2021"]], on="MB_CODE_2021", how="left")
            patched = True
        else:
            logging.warning("LGA_2021_AUST.xlsx missing expected columns.")
    if "SAL_CODE_2021" not in df.columns:
        mb_sal_lookup = config["normalized"] / "mb_sal_lookup.csv"
        check_file_exists(mb_sal_lookup, context="meshblock_crosswalk-SAL")
        sal_df = pd.read_csv(mb_sal_lookup, dtype=str)
        if {"MB_CODE_2021", "SAL_CODE_2021"}.issubset(sal_df.columns):
            df = df.merge(sal_df[["MB_CODE_2021", "SAL_CODE_2021", "SAL_NAME_2021"]], on="MB_CODE_2021", how="left", )
            patched = True
        else:
            logging.warning("mb_sal_lookup.csv missing expected columns.")
    # Final check
    missing = [geo for geo in required_geos if geo not in df.columns]
    if missing:
        raise KeyError(f"meshblock_crosswalk: Still missing required geographies: {missing}")
    out_csv = config["normalized"] / "mb_crosswalk_complete.csv"
    df[required_geos + ["MB_CODE_2021"]].to_csv(out_csv, index=False)
    logging.info(f"✅ Meshblock crosswalk written: {out_csv.resolve()} | Patched: {patched}")
    return df




def is_extracted(out_dir: Path, required_exts=None):
    """Returns True if out_dir exists and contains at least one file with required_exts."""
    if not out_dir.exists():
        return False
    if required_exts is None:
        # If no extensions required, any file means it's done
        return any(f.is_file() for f in out_dir.rglob("*"))
    files = [f for f in out_dir.rglob("*") if f.is_file() and f.suffix.lower() in required_exts]
    return bool(files)

def extract_zip_safe(zip_path: Path, out_dir: Path, required_exts=None, force=False):
    t0 = time.perf_counter()
    # Skip if already extracted unless force
    if not force and is_extracted(out_dir, required_exts):
        logging.info(f"✅ Already extracted: {out_dir}")
        return True, zip_path.name, 0.0
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(zip_path, 'r') as z:
            z.extractall(out_dir)
        if required_exts and not is_extracted(out_dir, required_exts):
            logging.warning(f"❌ Extraction may be incomplete: {zip_path}")
            return False, zip_path.name, time.perf_counter() - t0
        logging.info(f"🗜️ Extracted {zip_path.name} in {time.perf_counter()-t0:.2f} s")
        return True, zip_path.name, time.perf_counter() - t0
    except Exception as ex:
        logging.error(f"❌ Failed to extract {zip_path}: {ex}")
        return False, zip_path.name, time.perf_counter() - t0

def extract_all_zip_archives_parallel(downloads_dir: Path, extracted_dir: Path, required_exts=None, folder_mode: str = "by_name", max_workers=4, force=False):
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

    jobs = []
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        with tqdm(total=len(zip_files), desc="Extracting ZIPs", ncols=90, unit="zip") as pbar:
            future_to_zip = {}
            for zip_path in zip_files:
                folder_name = zip_path.stem if folder_mode == "by_name" else ""
                out_dir = extracted_dir / folder_name if folder_name else extracted_dir
                fut = executor.submit(extract_zip_safe, zip_path, out_dir, required_exts, force)
                future_to_zip[fut] = zip_path
            for fut in as_completed(future_to_zip):
                success, name, duration = fut.result()
                if success:
                    tqdm.write(f"✅ Extracted {name} in {duration:.2f}s")
                else:
                    tqdm.write(f"❌ Failed extraction for {name} ({duration:.2f}s)")
                pbar.update(1)


def extract_all_zip_archives_step(config):
    extract_all_zip_archives_parallel(
        downloads_dir=config["downloads"],
        extracted_dir=config["extracted"],
        required_exts=[".shp", ".csv", ".xlsx"],
        folder_mode="by_name",
        max_workers=5,
        force=False
    )



def convert_shapefiles_to_geojson_step(config):
    convert_shapefiles_to_geojson(search_dir=config["extracted"], geojson_dir=config["geojson"],
                                  expected_outputs={"SA1_2021_AUST_GDA2020", "MB_2021_AUST_GDA2020",
                                                    "SAL_2021_AUST_GDA2020"})


def convert_shapefile_to_geojson_batch(shp_file: Path, out_file: Path, chunk_size=100000):
    gdf = gpd.read_file(shp_file)

    with out_file.open("w", encoding="utf-8") as f:
        f.write('{"type": "FeatureCollection", "features": [\n')

        total_len = len(gdf)
        first_feature = True

        for chunk_start in range(0, total_len, chunk_size):
            chunk = gdf.iloc[chunk_start:chunk_start + chunk_size]
            features_dict = json.loads(chunk.to_json())
            features = features_dict["features"]

            for feature in features:
                if not first_feature:
                    f.write(",\n")
                f.write(json.dumps(feature))
                first_feature = False

        f.write("\n]}")


def convert_shapefiles_to_geojson(search_dir: Path, geojson_dir: Path, expected_outputs: set[str] = None,
    chunk_size=100000, max_workers=10, ):
    # Defensive: Ensure chunk_size is scalar int
    if isinstance(chunk_size, list):
        chunk_size = chunk_size[0]
    if not isinstance(chunk_size, (int, float)):
        raise TypeError(f"❌ Invalid chunk_size: expected int or float, got {type(chunk_size)}")
    chunk_size = int(chunk_size)

    geojson_dir.mkdir(parents=True, exist_ok=True)

    # Find all .shp files
    shp_files = list(search_dir.rglob("*.shp"))
    if expected_outputs:
        shp_files = [f for f in shp_files if f.stem in expected_outputs]
    if not shp_files:
        raise FileNotFoundError(f"No matching shapefiles found in {search_dir}")

    conversion_errors = []

    def convert(shp_file: Path):
        out_file = geojson_dir / f"{shp_file.stem}.geojson"
        if out_file.exists() and out_file.stat().st_size > 100:
            tqdm_log(f"⚡ Cached GeoJSON found, skipping conversion: {out_file.name}")
            return
        try:
            gdf = gpd.read_file(shp_file)
            if len(gdf) > chunk_size:
                convert_shapefile_to_geojson_batch(shp_file, out_file, chunk_size=chunk_size)
            else:
                gdf.to_file(out_file, driver="GeoJSON")
            tqdm_log(f"🗺️ Converted {shp_file.name} → {out_file.name} ({len(gdf)} features)")
        except Exception as e:
            tqdm_log(f"❌ Failed conversion: {shp_file} → {out_file}, Error: {e}", level="error")
            conversion_errors.append((shp_file, str(e)))

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        list(tqdm(executor.map(convert, shp_files), total=len(shp_files), desc="Converting to GeoJSON", ncols=90,
                  unit="file", ))

    if conversion_errors:
        logging.warning(f"⚠️ {len(conversion_errors)} shapefile(s) failed to convert.")


def download_all_sources(config):
    download_all_with_cache(sources=SOURCE_URLS, download_dir=config["downloads"], cache_file=CACHE_FILE,
                            force_redownload=False, )


def download_all_with_cache(sources: dict, download_dir: Path, cache_file: Path, force_redownload: bool = False,
    max_retries: int = 5, ):
    def is_valid_zip(path: Path) -> bool:
        try:
            with zipfile.ZipFile(path, "r") as z:
                return z.testzip() is None
        except Exception:
            return False

    def load_cache(cache_file: Path) -> pd.DataFrame:
        if cache_file.exists():
            try:
                return pd.read_csv(cache_file)
            except Exception as e:
                logging.warning(f"⚠️ Failed to load cache from {cache_file}: {e}")
        return pd.DataFrame(columns=["url", "file", "timestamp", "sha256"])

    def get_session() -> requests.Session:
        s = requests.Session()
        s.mount("https://",
                HTTPAdapter(max_retries=Retry(total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])), )
        return s

    session = get_session()
    cache_df = load_cache(cache_file)
    updated_cache_entries = []

    tasks = []
    for label, url in sources.items():
        parsed_url = urlparse(url)
        filename = download_dir / Path(parsed_url.path).name
        already_cached = (not force_redownload) and any(cache_df["url"] == url)
        if already_cached and filename.exists():
            if filename.suffix.lower() == ".zip" and not is_valid_zip(filename):
                logging.warning(f"⚠️ Cached ZIP is corrupt, will re-download: {filename.name}")
            else:
                logging.info(f"✅ Using cached: {filename.name}")
                continue
        tasks.append((label, url, filename))

    def compute_sha256(path: Path) -> str:
        hasher = hashlib.sha256()
        with path.open("rb") as f:
            for chunk in iter(lambda: f.read(8192), b""):
                hasher.update(chunk)
        return hasher.hexdigest()

    def save_cache(cache_df: pd.DataFrame, cache_file: Path):
        try:
            cache_df.to_csv(cache_file, index=False)
        except Exception as e:
            logging.warning(f"⚠️ Failed to write cache to {cache_file}: {e}")

    # Add progress bar here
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

                    sha256 = compute_sha256(filename)
                    updated_cache_entries.append(
                        {"url": url, "file": filename.name, "timestamp": datetime.utcnow().isoformat(),
                         "sha256": sha256, })
                    # Use tqdm_log for all status messages
                    tqdm_log(f"✅ Downloaded and validated: {filename.name}")
                    break
                except Exception as e:
                    tqdm_log(f"⚠️ Attempt {attempt} failed for {filename.name}: {e}", level="warning")
                    if filename.exists():
                        try:
                            filename.unlink()
                        except Exception as cleanup_err:
                            tqdm_log(f"⚠️ Could not remove failed file: {cleanup_err}", level="warning")
                    time.sleep(2 * attempt)
            else:
                tqdm_log(f"❌ Exhausted retries for: {filename.name}", level="error")
                raise RuntimeError(f"Failed to download valid file from: {url}")
            pbar.update(1)

    if updated_cache_entries:
        combined_df = pd.concat([cache_df, pd.DataFrame(updated_cache_entries)], ignore_index=True)
        save_cache(combined_df,
                   cache_file)  # logging.info(f"📦 Cache updated with {len(updated_cache_entries)} new file(s).")


def merge_solar_metrics_with_geojson(csv_path: str, geojson_path: str, output_path: str) -> None:
    """
    Merge solar installation metrics CSV with SA2 GeoJSON boundaries,
    harmonizing fields and exporting a clean GeoJSON (Kepler.gl-compatible).
    Irrelevant fields are pruned from the final output.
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
    geo_df["SA1_CODE_2021"] = (
        geo_df["SA1_CODE21"].astype(str).str.zfill(11) if "SA1_CODE21" in geo_df.columns else geo_df.iloc[:, 0].astype(
            str).str.zfill(11)  # Fallback: first column
    )
    solar_df["SA1_CODE_2021"] = solar_df["SA1_CODE_2021"].astype(str).str.zfill(11)

    # Merge datasets
    merged = geo_df.merge(solar_df, on="SA1_CODE_2021", how="left")

    # List fields to keep (add/remove as needed)
    keep_columns = ["SA1_CODE_2021", "SA2_CODE_2021", "SA2_NAME_2021", "SA3_CODE_2021", "SA3_NAME_2021",
                    "SA4_CODE_2021", "SA4_NAME_2021", "GCCSA_CODE_2021", "GCCSA_NAME_2021", "STATE_CODE_2021",
                    "STATE_NAME_2021", "LGA_CODE_2021", "LGA_NAME_2021", "Population", "Dwelling_Count",
                    "Small_Solar_Installations", "Installations_Per_1000_Dwellings", "Latitude", "Longitude",
                    "geometry"]
    # Keep only columns present in the merged dataframe
    final_columns = [col for col in keep_columns if col in merged.columns]
    merged_clean = merged[final_columns].copy()

    # Export as GeoJSON
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    merged_clean.to_file(output_path, driver="GeoJSON")
    print(f"✅ Merged and cleaned GeoJSON saved to: {output_path}")


def extract_mb_population_from_counts_xlsx(config, min_population=1):
    mb_counts_path = config["downloads"] / "Mesh%20Block%20Counts%2C%202021.xlsx"
    output_csv = config["normalized"] / "mb_population.csv"

    if not mb_counts_path.exists():
        raise FileNotFoundError(f"Required file not found: {mb_counts_path}. Download mesh block counts first.")

    xl = pd.ExcelFile(mb_counts_path)
    sheet_candidates = [s for s in xl.sheet_names if "Table" in s]
    sheet_name = sheet_candidates[0]
    df_counts = xl.parse(sheet_name, header=6)
    df_counts = df_counts.rename(
        columns={"MB_CODE_2021": "MB_CODE_2021", "Dwelling": "MB_DWELLINGS", "Person": "MB_POP", })
    df_counts["MB_POP"] = (pd.to_numeric(df_counts["MB_POP"], errors="coerce").fillna(0).astype(int))
    df_counts["MB_DWELLINGS"] = (pd.to_numeric(df_counts["MB_DWELLINGS"], errors="coerce").fillna(0).astype(int))
    df_counts = df_counts[df_counts["MB_POP"] >= min_population]
    df_counts.to_csv(output_csv, index=False)
    logging.info(f"✅ MB population written: {output_csv} ({len(df_counts)})")
    return df_counts


def add_mb_centroids_to_population(config):
    mb_geojson = config["geojson"] / "MB_2021_AUST_GDA2020.geojson"
    pop_path = config["normalized"] / "mb_population.csv"
    output_csv = config["normalized"] / "mb_population_with_centroids.csv"

    if not mb_geojson.exists() or not pop_path.exists():
        raise FileNotFoundError("Required input missing for centroid calculation.")

    mb_gdf = gpd.read_file(mb_geojson)
    mb_pop = pd.read_csv(pop_path, dtype={"MB_CODE_2021": str})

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
    centroids = mb_gdf[["MB_CODE21", "Longitude", "Latitude"]].rename(columns={"MB_CODE21": "MB_CODE_2021"})
    out = mb_pop.merge(centroids, on="MB_CODE_2021", how="left")
    out.to_csv(output_csv, index=False)
    logging.info(f"✅ MB centroids merged: {output_csv} ({len(out)})")
    return out


def spatial_point_in_polygon_join(mb_csv_path, sal_geojson_path, out_csv_path):
    TARGET_CRS = "EPSG:3577"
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
        mb_gdf = gpd.GeoDataFrame(mb_df, geometry=[Point(xy) for xy in zip(mb_df["Longitude"], mb_df["Latitude"])],
                                  crs="EPSG:4326", )
        mb_code_col = "MB_CODE_2021" if "MB_CODE_2021" in mb_df.columns else "MB_CODE21"
    else:
        mb_gdf = gpd.read_file(mb_csv_path)
        mb_code_col = "MB_CODE_2021" if "MB_CODE_2021" in mb_gdf.columns else "MB_CODE21"

    logging.info(f"📍 Loaded {len(mb_gdf)} meshblock points")

    # --- Load SAL polygons ---
    sal_gdf = gpd.read_file(sal_geojson_path)
    sal_code_col = next((col for col in sal_gdf.columns if "SAL_CODE" in col), None)
    sal_name_col = next((col for col in sal_gdf.columns if "SAL_NAME" in col), None)
    if not sal_code_col or not sal_name_col:
        raise Exception("❌ SAL code/name columns not found!")

    # Reproject to target CRS
    if mb_gdf.crs != TARGET_CRS:
        mb_gdf = mb_gdf.to_crs(TARGET_CRS)
    if sal_gdf.crs != TARGET_CRS:
        sal_gdf = sal_gdf.to_crs(TARGET_CRS)

    logging.info(f"🌐 CRS transformed to {TARGET_CRS}")

    # Ensure geometry is Points
    if not all(mb_gdf.geometry.type == "Point"):
        mb_gdf["geometry"] = mb_gdf.geometry.centroid

    logging.info("🔄 Executing spatial join (within)...")

    # Perform spatial join
    joined = gpd.sjoin(mb_gdf[[mb_code_col, "geometry"]], sal_gdf[[sal_code_col, sal_name_col, "geometry"]], how="left",
                       predicate="within", )

    matched = joined["index_right"].notna().sum()
    total = len(joined)
    unmatched = total - matched

    logging.info(f"✅ Spatial join complete: {matched:,} matched, {unmatched:,} unmatched")

    # Rename and export
    joined = joined.rename(columns={sal_code_col: "SAL_CODE_2021", sal_name_col: "SAL_NAME_2021"})
    joined[[mb_code_col, "SAL_CODE_2021", "SAL_NAME_2021"]].to_csv(out_csv_path, index=False)

    elapsed = time.time() - start_time
    logging.info(f"📦 MB–SAL join saved: {out_csv_path}")
    logging.info(f"⏱️ Spatial join duration: {elapsed:.2f} seconds")


def spatial_point_in_polygon_join_wrapper(config):
    mb_csv_path = config["normalized"] / "mb_population_with_centroids.csv"
    sal_geojson_path = config["geojson"] / "SAL_2021_AUST_GDA2020.geojson"
    out_csv_path = config["normalized"] / "mb_sal_lookup.csv"
    spatial_point_in_polygon_join(str(mb_csv_path), str(sal_geojson_path), str(out_csv_path))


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
            raise KeyError("POA_2021_AUST.xlsx is missing expected columns for POA join.")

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
            raise KeyError("LGA_2021_AUST.xlsx is missing expected columns for LGA join.")

    # --- Patch SAL_CODE_2021 if missing, using mb_sal_lookup.csv ---
    if "SAL_CODE_2021" not in mb_df.columns:
        mb_sal_lookup = config["normalized"] / "mb_sal_lookup.csv"
        if not mb_sal_lookup.exists():
            raise FileNotFoundError("mb_sal_lookup.csv not found; run spatial_point_in_polygon_join first.")
        sal_df = pd.read_csv(mb_sal_lookup, dtype=str)
        attach_cols = [col for col in ["SAL_CODE_2021", "SAL_NAME_2021"] if col in sal_df.columns]
        mb_df = mb_df.merge(sal_df[["MB_CODE_2021"] + attach_cols], on="MB_CODE_2021", how="left")

    # Write back (overwrite) the allocation file
    mb_df.to_excel(mb_path, index=False)
    logging.info(f"✅ MB allocation file patched with POA, LGA, and SAL codes: {mb_path}")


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


def write_table(filepath, df, filetype="csv"):
    try:
        dirpath = os.path.dirname(filepath)
        with tempfile.NamedTemporaryFile("w", delete=False, dir=dirpath, suffix=".tmp") as tf:
            tempname = tf.name
            if filetype == "csv":
                df.to_csv(tf, index=False)
            if filetype == "csv":
                df.to_csv(tf, index=False)
            elif filetype == "parquet":
                df.to_parquet(tf, index=False)
            elif filetype == "json":
                df.to_json(tf, orient="records")
            elif filetype == "xlsx":
                df.to_excel(tf, index=False)
            else:
                raise ValueError(f"Unsupported filetype: {filetype}")
            tf.flush()
            os.fsync(tf.fileno())
        os.replace(tempname, filepath)  # Atomic move
        logging.info(f"✅ Table written: {filepath}")
    except Exception as e:
        if tempname and os.path.exists(tempname):
            os.unlink(tempname)
        logging.error(f"❌ Failed to write {filepath}: {e}\n{traceback.format_exc()}")


def generate_demographic_profile_sa1(config):
    """
    Generates the SA1 demographic profile, ensuring no double-counting of dwellings.
    - Uses G36A for dwellings (Occupied, Unoccupied, Total).
    - Uses G01 for population.
    - Only includes canonical total dwelling field; avoids duplicate summation.
    - Provides both Occupied, Unoccupied, and Total for analytics, but uses Total for 'Dwelling_Count'.
    """
    extract_dir = config["extracted"] / "2021_GCP_all_for_AUS_short-header"
    output_csv = config["normalized"] / "sa1_demographics.csv"
    sa1_base = extract_dir / "2021 Census GCP All Geographies for AUS" / "SA1"
    if not sa1_base.exists() or not list(sa1_base.glob("*")):
        sa1_base = extract_dir / "2021 Census GCP All Geographies for AUS" / "SA1" / "AUS"

    def find_gxx_file(sa1_base, table_id):
        patterns = [f"2021Census_{table_id}_AUST_SA1.csv", f"2021Census_{table_id}*_AUST_SA1.csv"]
        for pattern in patterns:
            matches = list(sa1_base.rglob(pattern))
            if matches:
                return matches[0]
        candidates = list(sa1_base.rglob("2021Census_*_AUST_SA1.csv"))
        logging.error(f"Available SA1 census tables: {[f.name for f in candidates]}")
        raise FileNotFoundError(f"❌ {table_id} not found under {sa1_base} (searched recursively)")

    # Use G36A for dwellings, G01 for population
    g36_path = find_gxx_file(sa1_base, "G36")
    g01_path = find_gxx_file(sa1_base, "G01")

    g36_df = pd.read_csv(g36_path, dtype=str)
    g36_df["SA1_CODE_2021"] = g36_df["SA1_CODE_2021"].astype(str).str.zfill(11)

    # Canonical columns from G36A (2021 definition)
    dwelling_cols = {"OPDs_Tot_OPDs_Dwellings": "Occupied_Private_Dwellings",
        "Unoccupied_PDs_Dwgs": "Unoccupied_Private_Dwellings", "Total_PDs_Dwellings": "Total_Private_Dwellings", }
    for old_col, new_col in dwelling_cols.items():
        g36_df[new_col] = pd.to_numeric(g36_df[old_col], errors="coerce").fillna(0).astype(int)

    # Dataframe of canonical dwelling counts
    dwelling_df = g36_df[["SA1_CODE_2021"] + list(dwelling_cols.values())].copy()
    # Validate: ensure total = occupied + unoccupied
    check = dwelling_df["Occupied_Private_Dwellings"] + dwelling_df["Unoccupied_Private_Dwellings"]
    comparison = (check != dwelling_df["Total_Private_Dwellings"])
    mismatch = int(np.sum(comparison))
    if mismatch > 0:
        logging.warning(f"⚠️ {mismatch} SA1s where occupied + unoccupied != total private dwellings.")
    # Use only the canonical total for main metric
    dwelling_df["Dwelling_Count"] = dwelling_df["Total_Private_Dwellings"]

    # Get G01 population
    g01_df = pd.read_csv(g01_path, dtype=str)
    g01_df["SA1_CODE_2021"] = g01_df["SA1_CODE_2021"].astype(str).str.zfill(11)
    g01_df["Population"] = pd.to_numeric(g01_df["Tot_P_P"], errors="coerce").fillna(0).astype(int)
    pop_df = g01_df[["SA1_CODE_2021", "Population"]]

    # Merge population with dwellings
    merged = pd.merge(pop_df, dwelling_df, on="SA1_CODE_2021", how="outer").fillna(0)

    # Clean datatypes
    merged["Population"] = merged["Population"].astype(int)
    merged["Occupied_Private_Dwellings"] = merged["Occupied_Private_Dwellings"].astype(int)
    merged["Unoccupied_Private_Dwellings"] = merged["Unoccupied_Private_Dwellings"].astype(int)
    merged["Total_Private_Dwellings"] = merged["Total_Private_Dwellings"].astype(int)
    merged["Dwelling_Count"] = merged["Dwelling_Count"].astype(int)

    # Only export canonical fields
    export_cols = ["SA1_CODE_2021", "Population", "Occupied_Private_Dwellings", "Unoccupied_Private_Dwellings",
        "Total_Private_Dwellings", "Dwelling_Count",  # always equals Total_Private_Dwellings
    ]
    merged = merged[export_cols]

    write_table(output_csv, merged)
    logging.info(f"✅ SA1 demographic profile written: {output_csv.resolve()}")


def generate_sres_sa1_installations(config):
    install_xlsx = config["downloads"] / "sres-postcode-data-installations-2011-to-present.xls"
    poa_xlsx = config["downloads"] / "POA_2021_AUST.xlsx"
    mb_alloc_xlsx = config["downloads"] / "MB_2021_AUST.xlsx"
    output_csv = config["normalized"] / "solar_installation_totals_sa1.csv"

    # 1. Load only the relevant columns
    df = pd.read_excel(install_xlsx, sheet_name="SGU-Solar", dtype=str)
    df.columns = df.iloc[2].fillna("").str.strip()
    df = df.iloc[3:].copy()
    df = df.rename(columns={df.columns[0]: "Postcode"})
    df = df[df["Postcode"].str.match(r"^\d{1,4}$", na=False)]
    df["Postcode"] = df["Postcode"].str.zfill(4)

    # 2. Convert Postcode to category
    df["Postcode"] = df["Postcode"].astype("category")

    # 3. Sum installations per postcode
    long_df = df.melt(id_vars=["Postcode"], var_name="Month", value_name="Install_Count")
    long_df["Install_Count"] = pd.to_numeric(long_df["Install_Count"], errors="coerce").fillna(0).astype(int)
    postcode_installs = long_df.groupby("Postcode", observed=True)["Install_Count"].sum().reset_index()

    # 4. Build MB-to-SA1 and MB-to-Postcode crosswalk (load only once, left join)
    poa = pd.read_excel(poa_xlsx, dtype=str, usecols=["MB_CODE_2021", "POA_CODE_2021"])
    poa["POA_CODE_2021"] = poa["POA_CODE_2021"].str.zfill(4).astype("category")
    mb_alloc = pd.read_excel(mb_alloc_xlsx, dtype=str, usecols=["MB_CODE_2021", "SA1_CODE_2021"])
    mb_alloc["SA1_CODE_2021"] = mb_alloc["SA1_CODE_2021"].str.zfill(11).astype("category")

    # Crosswalk from Postcode→MB→SA1 using merge_asof (if sorted), otherwise merge
    poa = poa.rename(columns={"POA_CODE_2021": "Postcode"})
    mb_cross = poa.merge(mb_alloc, on="MB_CODE_2021", how="left")

    # Merge installations with crosswalk
    merged = mb_cross.merge(postcode_installs, on="Postcode", how="left")
    merged = merged.dropna(subset=["SA1_CODE_2021", "Install_Count"])

    # Distribute installations equally per MB, then sum to SA1
    mb_counts = merged.groupby("Postcode", observed=True)["MB_CODE_2021"].transform("count")
    merged["Install_per_MB"] = merged["Install_Count"] / mb_counts

    sa1_installs = merged.groupby("SA1_CODE_2021", observed=True)["Install_per_MB"].sum().reset_index()
    sa1_installs["Small_Solar_Installations"] = sa1_installs["Install_per_MB"].round().astype(int)

    # Write final output
    output = sa1_installs[["SA1_CODE_2021", "Small_Solar_Installations"]]
    write_table(output_csv, output)
    logging.info(f"✅ SA1-level solar installations saved: {output_csv.resolve()}")


def generate_normalized_demographic_allocation(config):
    sa2_file = config["downloads"] / "SA2_2021_AUST.xlsx"
    output_csv = config["normalized"] / "sa2_allocations.csv"
    df = pd.read_excel(sa2_file, dtype=str)
    write_table(output_csv, df)
    logging.info(f"✅ Allocation table written: {output_csv.resolve()}")


def add_lga_crosswalk_to_allocations(config):
    sa2_alloc_path = config["normalized"] / "sa2_allocations.csv"
    mb_sa2_path = config["downloads"] / "MB_2021_AUST.xlsx"
    lga_alloc_path = config["downloads"] / "LGA_2021_AUST.xlsx"
    output_path = config["normalized"] / "sa2_allocations.csv"

    def validate_excel_file(path, context="", min_bytes=1024, must_have_sheets=None):
        """Check file exists, is a valid Excel, and optionally has required sheets."""
        path = Path(path)
        if not path.exists():
            raise FileNotFoundError(f"[{context}] File not found: {path}")
        if path.stat().st_size < min_bytes:
            raise IOError(f"[{context}] File too small or likely incomplete: {path}")
        try:
            xl = pd.ExcelFile(path)
            if must_have_sheets:
                missing = [s for s in must_have_sheets if s not in xl.sheet_names]
                if missing:
                    raise ValueError(f"[{context}] Missing required sheets: {missing}")
            xl.close()
        except Exception as e:
            raise IOError(f"[{context}] Cannot read Excel: {path}\n{e}")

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

    cross = mb_sa2[["MB_CODE_2021", "SA2_CODE_2021"]].merge(mb_lga[["MB_CODE_2021", "LGA_CODE_2021", "LGA_NAME_2021"]],
                                                            on="MB_CODE_2021", how="left", )

    # Output all MB crosswalks for transparency
    cross_count = (
        cross.groupby(["SA2_CODE_2021", "LGA_CODE_2021", "LGA_NAME_2021"]).size().reset_index(name="MB_Count"))
    cross_count.to_csv(config["normalized"] / "sa2_lga_meshblock_overlap.csv", index=False)

    # Dominant LGA per SA2 (mode)
    lga_mode = (cross.groupby("SA2_CODE_2021")["LGA_CODE_2021"].agg(
        lambda x: x.mode().iloc[0] if not x.mode().empty else pd.NA).reset_index())
    lga_name = (cross.groupby("SA2_CODE_2021")["LGA_NAME_2021"].agg(
        lambda x: x.mode().iloc[0] if not x.mode().empty else pd.NA).reset_index())
    lga_cross = lga_mode.merge(lga_name, on="SA2_CODE_2021", how="left")

    sa2_alloc = pd.read_csv(sa2_alloc_path, dtype=str)
    sa2_alloc = sa2_alloc.merge(lga_cross, on="SA2_CODE_2021", how="left")
    n_missing = sa2_alloc["LGA_CODE_2021"].isna().sum()

    if n_missing > 0:
        logging.warning(f"⚠️ {n_missing} SA2s in allocations have no dominant LGA mapping.")

    sa2_alloc.to_csv(output_path, index=False)
    logging.info(f"✅ LGA columns integrated to {output_path.resolve()} ({len(sa2_alloc)})")
    return output_path


def extract_abs_gxx_stats(census_dir: Path, gxx_pattern: str = "G01", geo_levels: list = None,
    field_patterns: list = None, ) -> dict:
    if geo_levels is None:
        geo_levels = ["SA2", "SAL", "LGA", "POA", "STE", "AUS"]
    if field_patterns is None:
        field_patterns = ["CODE", "Tot_P_P", "Dwell", "Tot_F", "Tot_M", "Income", "Inc"]

    files = list(census_dir.glob(f"2021Census_{gxx_pattern}_AUST_*.csv"))
    out = {}
    for file in files:
        geo_level = next((gl for gl in geo_levels if f"_{gl}." in str(file)), "UNKNOWN")
        # Identify header row by searching for CODE
        preview = pd.read_csv(file, nrows=20, dtype=str)
        header_row = next((i for i, row in enumerate(preview.values) if any("CODE" in str(x) for x in row)), 0, )
        df = pd.read_csv(file, skiprows=header_row, dtype=str)
        df.columns = [c.strip() for c in df.columns]
        extract_cols = [c for c in df.columns if any(pat.lower() in c.lower() for pat in field_patterns)]
        if not extract_cols:
            logging.warning(f"No extraction columns found in {file}")
            continue
        code_col = next((c for c in extract_cols if "CODE" in c), extract_cols[0])
        result = df[extract_cols].copy()
        result = result[result[code_col].notnull()]
        for col in extract_cols:
            if col != code_col:
                result[col] = pd.to_numeric(result[col], errors="coerce")
        out[(geo_level, gxx_pattern)] = result
    return out


def join_census_overlay_to_mb_alloc(mb_alloc_path: Path, overlay_df: pd.DataFrame,
    overlay_code_col: str = "SAL_CODE_2021", overlay_value_fields: list = None, ):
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
    return mb.merge(overlay[[code_col] + overlay_value_fields], left_on=code_col, right_on=code_col, how="left", )


def join_seifa_to_mb_alloc(mb_df: pd.DataFrame, seifa_df: pd.DataFrame):
    # Defensive normalization
    mb_df = mb_df.copy()
    seifa_df = seifa_df.copy()
    mb_df.columns = [c.upper() for c in mb_df.columns]
    seifa_df.columns = [c.upper() for c in seifa_df.columns]
    if "SAL_CODE_2021" not in mb_df.columns or "SAL_CODE_2021" not in seifa_df.columns:
        raise KeyError("SAL_CODE_2021 required in both MB allocation and SEIFA tables.")
    merged = mb_df.merge(seifa_df, on="SAL_CODE_2021", how="left", suffixes=("", "_SEIFA"))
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


def resolve_code_suffixes(df, codes=("SA2_CODE_2021", "POA_CODE_2021", "LGA_CODE_2021")):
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
        df[col] = df[col].astype(str).str.replace(r"\.0$", "", regex=True).str.zfill(5)
    return df


def generate_sa1_crosswalk(config):
    """
    Builds a robust SA1 crosswalk with all upper geographies attached.
    Output columns: SA1_CODE_2021, SA2_CODE_2021, SA3_CODE_2021, SA4_CODE_2021,
                    GCCSA_CODE_2021, STATE_CODE_2021, LGA_CODE_2021, plus name fields.
    """
    # Load primary allocation (SA1->SA2,3,4,GCCSA,STATE)
    alloc_path = config["downloads"] / "SA1_2021_AUST.xlsx"
    alloc = pd.read_excel(alloc_path, dtype=str)
    key_cols = ["SA1_CODE_2021", "SA2_CODE_2021", "SA2_NAME_2021", "SA3_CODE_2021", "SA3_NAME_2021", "SA4_CODE_2021",
                "SA4_NAME_2021", "GCCSA_CODE_2021", "GCCSA_NAME_2021", "STATE_CODE_2021", "STATE_NAME_2021"]
    missing = [c for c in key_cols if c not in alloc.columns]
    if missing:
        raise Exception(f"SA1 allocation file missing required columns: {missing}")

    # Try to get LGA from MB crosswalk, via MB→SA1→LGA
    mb_path = config["downloads"] / "MB_2021_AUST.xlsx"
    lga_path = config["downloads"] / "LGA_2021_AUST.xlsx"
    mb = pd.read_excel(mb_path, dtype=str)
    lga = pd.read_excel(lga_path, dtype=str)
    for df in (mb, lga):
        for c in df.columns:
            df[c] = df[c].str.strip()

    mb_sa1 = mb[["MB_CODE_2021", "SA1_CODE_2021"]].drop_duplicates()
    mb_lga = lga[["MB_CODE_2021", "LGA_CODE_2021", "LGA_NAME_2021"]].drop_duplicates()
    mb_cross = mb_sa1.merge(mb_lga, on="MB_CODE_2021", how="left")
    # Mode LGA per SA1
    lga_mode = mb_cross.groupby("SA1_CODE_2021")["LGA_CODE_2021"].agg(
        lambda x: x.mode().iloc[0] if not x.mode().empty else pd.NA).reset_index()
    lga_name = mb_cross.groupby("SA1_CODE_2021")["LGA_NAME_2021"].agg(
        lambda x: x.mode().iloc[0] if not x.mode().empty else pd.NA).reset_index()
    lga_cross = lga_mode.merge(lga_name, on="SA1_CODE_2021", how="left")

    # Merge onto allocation table
    out = alloc.merge(lga_cross, on="SA1_CODE_2021", how="left")
    out.to_csv(config["normalized"] / "sa1_crosswalk.csv", index=False)
    logging.info(f"✅ SA1 crosswalk written: {config['normalized'] / 'sa1_crosswalk.csv'} ({len(out)})")
    return out


def aggregate_and_export_geographic_levels_from_sa1(config):
    # === Load inputs ===
    time_series = pd.read_csv(config["normalized"] / "solar_installation_time_series_sa1.csv", dtype=str)
    metrics = pd.read_csv(config["normalized"] / "solar_installation_metrics_sa1.csv", dtype=str)

    # === Standardize IDs ===
    time_series["SA1_CODE_2021"] = time_series["SA1_CODE_2021"].astype(str).str.zfill(11)
    metrics["SA1_CODE_2021"] = metrics["SA1_CODE_2021"].astype(str).str.zfill(11)

    # ---- List of all possible columns by level ---
    all_region_cols = {"SA2": "SA2_CODE_2021", "SA3": "SA3_CODE_2021", "SA4": "SA4_CODE_2021", "LGA": "LGA_CODE_2021",
                       "GCCSA": "GCCSA_CODE_2021", "State": "STATE_CODE_2021", "National": None, }
    # Which region columns actually exist in metrics?
    available_region_cols = {k: v for k, v in all_region_cols.items() if v is None or v in metrics.columns}

    # === Enrich with allocation hierarchy ===
    enrich_cols = ["SA1_CODE_2021"] + [v for v in available_region_cols.values() if v]
    # Only select columns that are present
    enrich_cols = [c for c in enrich_cols if c in metrics.columns]

    enriched = time_series.merge(metrics[enrich_cols], on="SA1_CODE_2021", how="left")

    enriched["Installations_This_Year"] = pd.to_numeric(enriched["Installations_This_Year"], errors="coerce").fillna(
        0).astype(int)
    enriched["Year"] = pd.to_numeric(enriched["Year"], errors="coerce").fillna(0).astype(int)

    # === Aggregate and Export time series ===
    for label, group_col in available_region_cols.items():
        if group_col:
            grouped = (enriched.groupby([group_col, "Year"], as_index=False)["Installations_This_Year"].sum().rename(
                columns={group_col: f"{label}_CODE_2021"}))
        else:
            grouped = (enriched.groupby("Year", as_index=False)["Installations_This_Year"].sum())
        output_file = config["normalized"] / f"robust_{label.lower()}_time_series.csv"
        write_table(output_file, grouped)
        logging.info(f"✅ Aggregated time series written: {output_file.resolve()}")

    # === Snapshot metrics (optional) ===
    # Clean numeric columns
    for col in ["Small_Solar_Installations", "Dwelling_Count", "Population"]:
        if col in metrics.columns:
            metrics[col] = pd.to_numeric(metrics[col], errors="coerce").fillna(0).astype(int)

    for label, group_col in available_region_cols.items():
        if not group_col:
            continue
        if group_col not in metrics.columns:
            logging.warning(f"⚠️ Column {group_col} not found in metrics for {label} snapshot. Skipping.")
            continue
        snapshot = (metrics.groupby(group_col, as_index=False)[
                        ["Small_Solar_Installations", "Dwelling_Count", "Population"]].sum())
        snapshot["Installations_Per_1000_Dwellings"] = np.where(snapshot["Dwelling_Count"] > 0, (
            snapshot["Small_Solar_Installations"] / (snapshot["Dwelling_Count"] / 1000)).round(2), np.nan)
        output_file = config["normalized"] / f"robust_{label.lower()}_snapshot.csv"
        write_table(output_file, snapshot)
        logging.info(f"✅ Aggregated snapshot written: {output_file.resolve()}")


def generate_unified_large_scale_solar_summary(config):
    summary_frames = []

    def parse_cer_xls(path: Path, label: str) -> pd.DataFrame:

        # Use the correct header row (row index 3)
        df = pd.read_excel(path, header=3)
        df.columns = [str(col).strip() for col in df.columns]

        # Detect and rename Accreditation Code
        acc_code_col = next((col for col in df.columns if "accreditation" in col.lower() and "code" in col.lower()),
                            None, )
        if not acc_code_col:
            raise KeyError("Accreditation_Code column could not be located.")
        df = df.rename(columns={acc_code_col: "Accreditation_Code"})

        # Detect and rename Installed Capacity
        capacity_col = next((col for col in df.columns if "capacity" in col.lower()), None)
        if not capacity_col:
            raise KeyError("Installed_Capacity_MW column could not be located.")
        df = df.rename(columns={capacity_col: "Installed_Capacity_MW"})

        # Defensive column remapping
        col_map = {"Power station name": "Station_Name", "State": "State", "Postcode": "Postcode",
                   "Fuel source(s)": "Fuel_Sources", "Accreditation start date": "Start_Date",
                   "Suspension status": "Suspension_Status", "Baseline (MWh)": "Baseline_MWh", "Comment": "Comment", }

        # Only keep known/valid columns
        valid_cols = [col for col in col_map if col in df.columns]
        df = df[["Accreditation_Code", "Installed_Capacity_MW"] + valid_cols]
        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

        # Add derived and metadata columns
        df["Data_Source"] = label
        df["Installed_Capacity_kW"] = (pd.to_numeric(df["Installed_Capacity_MW"], errors="coerce") * 1000).round(2)
        df["Postcode"] = df["Postcode"].astype(str).str.zfill(4)

        # Remove obviously invalid Accreditation Codes
        df = df[df["Accreditation_Code"].notnull()]
        df = df[df["Accreditation_Code"].astype(str).str.len() > 2]
        df = df[~df["Accreditation_Code"].astype(str).str.match(r"\d{4}-\d{2}-\d{2}")]

        # Clean whitespace
        if "Station_Name" in df.columns:
            df["Station_Name"] = df["Station_Name"].astype(str).str.strip()
        if "Fuel_Sources" in df.columns:
            df["Fuel_Sources"] = df["Fuel_Sources"].astype(str).str.strip()

        return df

    sources = [(config["downloads"] / "historical-accredited-power-stations-and-projects.xls", "CER Historical",),
               (config["downloads"] / "power-stations-and-projects-status.xls", "CER Status"), ]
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
    logging.info(f"✅ Unified large-scale solar summary written: {output_csv.resolve()}")


def generate_metrics_table_sa1(config):
    demo = pd.read_csv(config["normalized"] / "sa1_demographics.csv", dtype=str)
    installs = pd.read_csv(config["normalized"] / "solar_installation_totals_sa1.csv", dtype=str)
    alloc = pd.read_excel(config["downloads"] / "SA1_2021_AUST.xlsx", dtype=str)

    join_id = "SA1_CODE_2021"

    # === Harmonize IDs ===
    for df in [demo, installs, alloc]:
        df[join_id] = df[join_id].astype(str).str.zfill(11)

    # === Deduplicate ===
    demo.drop_duplicates(subset=[join_id], inplace=True)
    installs.drop_duplicates(subset=[join_id], inplace=True)
    alloc.drop_duplicates(subset=[join_id], inplace=True)

    # === Merge ===
    merged = alloc.merge(demo, on=join_id, how="left").merge(installs, on=join_id, how="left")
    merged["Small_Solar_Installations"] = pd.to_numeric(merged["Small_Solar_Installations"], errors="coerce").fillna(
        0).astype(int)
    merged["Population"] = pd.to_numeric(merged["Population"], errors="coerce").fillna(0).astype(int)
    merged["Dwelling_Count"] = pd.to_numeric(merged["Dwelling_Count"], errors="coerce").fillna(0).astype(int)

    # === Metrics ===
    merged["Installations_Per_1000_Dwellings"] = np.where(merged["Dwelling_Count"] > 0, (
        merged["Small_Solar_Installations"] / (merged["Dwelling_Count"] / 1000)).round(2), np.nan)
    merged["Installations_Per_Dwelling_Scaled"] = np.where(merged["Dwelling_Count"] > 0, (
        merged["Small_Solar_Installations"] / merged["Dwelling_Count"] / 1000).round(6), np.nan)

    # === Output ===
    output_csv = config["normalized"] / "solar_installation_metrics_sa1.csv"
    write_table(output_csv, merged)
    logging.info(f"✅ SA1 metrics table saved: {output_csv.resolve()}")


def generate_sres_sa1_installations_time_series(config):
    import time
    t0 = time.perf_counter()

    install_xlsx = config["downloads"] / "sres-postcode-data-installations-2011-to-present.xls"
    poa_xlsx = config["downloads"] / "POA_2021_AUST.xlsx"
    mb_xlsx = config["downloads"] / "MB_2021_AUST.xlsx"
    output_csv = config["normalized"] / "solar_installation_time_series_sa1.csv"

    # --- 1. Load and clean installations table ---
    df = pd.read_excel(install_xlsx, sheet_name="SGU-Solar", dtype=str)
    df.columns = df.iloc[2].fillna("").str.strip()
    df = df.iloc[3:].copy()
    df = df.rename(columns={df.columns[0]: "Postcode"})
    df = df[df["Postcode"].str.match(r"^\d{1,4}$", na=False)]
    df["Postcode"] = df["Postcode"].str.zfill(4).astype("category")

    # --- 2. Unpivot to long format ---
    long_df = df.melt(id_vars=["Postcode"], var_name="Month", value_name="Install_Count")
    long_df["Install_Count"] = pd.to_numeric(long_df["Install_Count"], errors="coerce").fillna(0).astype(int)
    long_df["Year"] = long_df["Month"].str.extract(r"(\d{4})").astype(float).dropna().astype(int)
    long_df = long_df.dropna(subset=["Year"])

    # --- 3. Load POA and MB crosswalks ---
    poa = pd.read_excel(poa_xlsx, dtype=str, usecols=["MB_CODE_2021", "POA_CODE_2021"])
    poa["POA_CODE_2021"] = poa["POA_CODE_2021"].str.zfill(4).astype("category")
    poa["MB_CODE_2021"] = poa["MB_CODE_2021"].astype(str)
    poa = poa.rename(columns={"POA_CODE_2021": "Postcode"})

    mb_alloc = pd.read_excel(mb_xlsx, dtype=str, usecols=["MB_CODE_2021", "SA1_CODE_2021"])
    mb_alloc["SA1_CODE_2021"] = mb_alloc["SA1_CODE_2021"].str.zfill(11).astype("category")
    mb_alloc["MB_CODE_2021"] = mb_alloc["MB_CODE_2021"].astype(str)

    # --- 4. Merge POA→MB→SA1 crosswalk ---
    mb_cross = poa.merge(mb_alloc, on="MB_CODE_2021", how="left")
    mb_cross = mb_cross[["Postcode", "MB_CODE_2021", "SA1_CODE_2021"]].dropna(subset=["SA1_CODE_2021"])
    mb_cross["Postcode"] = mb_cross["Postcode"].astype("category")
    mb_cross["SA1_CODE_2021"] = mb_cross["SA1_CODE_2021"].astype("category")

    # --- 5. Merge installations with crosswalk ---
    merged = mb_cross.merge(long_df[["Postcode", "Year", "Install_Count"]], on="Postcode", how="inner")

    # --- 6. Distribute installations equally across MBs within Postcode-Year ---
    mb_counts = merged.groupby(["Postcode", "Year"], observed=True)["MB_CODE_2021"].transform("count")
    merged["Install_per_MB"] = merged["Install_Count"] / mb_counts

    # --- 7. Aggregate to SA1/year ---
    sa1_yearly = (merged.groupby(["SA1_CODE_2021", "Year"], observed=True)["Install_per_MB"].sum().reset_index())
    sa1_yearly["Installations_This_Year"] = sa1_yearly["Install_per_MB"].round().astype(int)
    output = sa1_yearly[["SA1_CODE_2021", "Year", "Installations_This_Year"]]

    write_table(output_csv, output)
    t1 = time.perf_counter()
    logging.info(f"✅ SA1-level installation time series saved: {output_csv.resolve()} | Duration: {t1 - t0:.2f}s")


def integrate_sa1_seifa_to_sa1(config):
    seifa_path = config["normalized"] / "seifa_sa1_2021.csv"
    metrics_path = config["normalized"] / "solar_installation_metrics_sa1.csv"
    output_path = config["normalized"] / "solar_installation_metrics_with_seifa.csv"

    seifa = pd.read_csv(seifa_path, dtype=str)
    metrics = pd.read_csv(metrics_path, dtype=str)

    # Harmonize codes
    seifa["SA1_CODE_2021"] = seifa["SA1_CODE_2021"].astype(str).str.zfill(11)
    metrics["SA1_CODE_2021"] = metrics["SA1_CODE_2021"].astype(str).str.zfill(11)

    # Convert numeric SEIFA fields
    decile_cols = ["IRSD_DECILE", "IRSAD_DECILE", "IER_DECILE", "IEO_DECILE"]
    for col in decile_cols:
        seifa[col] = pd.to_numeric(seifa[col], errors="coerce")

    merged = metrics.merge(seifa, on="SA1_CODE_2021", how="left")

    missing = merged["IRSD_DECILE"].isna().sum()
    if missing > 0:
        logging.warning(f"⚠️ {missing} SA1s missing SEIFA decile scores")

    write_table(output_path, merged)
    logging.info(f"✅ SEIFA-integrated metrics written: {output_path.resolve()}")


def generate_postcode_summary(config):
    install_xlsx = (config["downloads"] / "sres-postcode-data-installations-2011-to-present.xls")
    capacity_xlsx = (config["downloads"] / "sres-postcode-data-capacity-2011-to-present.xls")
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
    long_inst = inst.melt(id_vars=["Postcode"], var_name="Month", value_name="Install_Count")
    long_cap = cap.melt(id_vars=["Postcode"], var_name="Month", value_name="Capacity_kW")
    long_inst["Install_Count"] = (pd.to_numeric(long_inst["Install_Count"], errors="coerce").fillna(0).astype(int))
    long_cap["Capacity_kW"] = (pd.to_numeric(long_cap["Capacity_kW"], errors="coerce").fillna(0).astype(float))
    pc_installs = long_inst.groupby("Postcode", as_index=False)["Install_Count"].sum()
    pc_capacity = long_cap.groupby("Postcode", as_index=False)["Capacity_kW"].sum()
    all_postcodes = pd.DataFrame({"Postcode": sorted(set(pc_installs["Postcode"]) | set(pc_capacity["Postcode"]))})
    summary = all_postcodes.merge(pc_installs, on="Postcode", how="left").merge(pc_capacity, on="Postcode", how="left")
    summary["Install_Count"] = summary["Install_Count"].fillna(0).astype(int)
    summary["Capacity_kW"] = summary["Capacity_kW"].fillna(0).astype(float)
    summary = summary.drop_duplicates(subset=["Postcode"])
    write_table(output_csv, summary)
    logging.info(f"✅ Postcode summary created: {output_csv.resolve()}")

    # --- Attach postcode centroids ---
    geojson_path = config["geojson"] / "POA_2021_AUST_GDA2020.geojson"
    if geojson_path.exists():
        summary = pd.read_csv(output_csv, dtype=str)
        summary = attach_centroids_to_df(summary, geojson_path, code_col="Postcode", out_lat="Latitude",
                                         out_lng="Longitude", )
        write_table(output_csv, summary)
        logging.info("✅ Centroids added to postcode summary table.")


def post_pipeline_merge(config):
    merge_solar_metrics_with_geojson(csv_path=str(config["normalized"] / "solar_installation_metrics_with_seifa.csv"),
                                     geojson_path=str(config["geojson"] / "SA1_2021_AUST_GDA2020.geojson"),
                                     output_path=str(config["normalized"] / "merged_kepler_ready.geojson"), )


PIPELINE_REGISTRY = {  # 1. Download phase: ALL inputs (external only)
    "download_all_sources": {"func": download_all_sources,
                             "outputs": [os.path.basename(urlparse(url).path) for url in SOURCE_URLS.values()],
                             "depends_on": []},
    "ensure_xls_extensions": {"func": ensure_xls_extensions, "outputs": [f"{f}.xls" for f in CER_FILES],
                              "depends_on": ["download_all_sources"]},

    # 2. Extraction/unpacking
    "extract_all_zip_archives_step": {"func": extract_all_zip_archives_step,
                                      "outputs": ["extracted/SA1_2021_AUST_SHP_GDA2020",
                                                  "extracted/MB_2021_AUST_SHP_GDA2020",
                                                  "extracted/SAL_2021_AUST_GDA2020_SHP",
                                                  "extracted/2021_GCP_all_for_AUS_short-header", ],
                                      "depends_on": ["download_all_sources"]},

    # 3. Shapefile → GeoJSON conversion
    "convert_shapefiles_to_geojson_step": {"func": convert_shapefiles_to_geojson_step,
                                           "outputs": ["geojson/SA1_2021_AUST_GDA2020.geojson",
                                                       "geojson/MB_2021_AUST_GDA2020.geojson",
                                                       "geojson/SAL_2021_AUST_GDA2020.geojson"],
                                           "depends_on": ["extract_all_zip_archives_step"]},

    # 4. Demographic allocation and crosswalks
    "generate_normalized_demographic_allocation": {"func": generate_normalized_demographic_allocation,
                                                   "outputs": ["sa2_allocations.csv"],
                                                   "depends_on": ["download_all_sources"]},
    "patch_mb_allocations_with_sal": {"func": patch_mb_allocations_with_sal, "outputs": ["MB_2021_AUST.xlsx"],
                                      "depends_on": ["spatial_point_in_polygon_join_wrapper", "download_all_sources"]},
    "meshblock_crosswalk": {"func": meshblock_crosswalk, "outputs": ["mb_crosswalk_complete.csv"],
                            "depends_on": ["patch_mb_allocations_with_sal", "download_all_sources"]},

    # 5. Meshblock population extraction & centroids
    "extract_mb_population_from_counts_xlsx": {"func": extract_mb_population_from_counts_xlsx,
                                               "outputs": ["mb_population.csv"],
                                               "depends_on": ["download_all_sources"]},
    "add_mb_centroids_to_population": {"func": add_mb_centroids_to_population,
                                       "outputs": ["mb_population_with_centroids.csv"],
                                       "depends_on": ["extract_mb_population_from_counts_xlsx",
                                                      "convert_shapefiles_to_geojson_step"]},

    # 6. Spatial join (MB → SAL polygons)
    "spatial_point_in_polygon_join_wrapper": {"func": spatial_point_in_polygon_join_wrapper,
                                              "outputs": ["mb_sal_lookup.csv"],
                                              "depends_on": ["add_mb_centroids_to_population",
                                                             "convert_shapefiles_to_geojson_step"]},

    # 7. LGA crosswalk integration
    "add_lga_crosswalk_to_allocations": {"func": add_lga_crosswalk_to_allocations,
                                         "outputs": ["sa2_allocations.csv", "sa2_lga_meshblock_overlap.csv"],
                                         "depends_on": ["generate_normalized_demographic_allocation"]},

    # 8. SA1 crosswalk (full allocation with all upper geographies)
    "generate_sa1_crosswalk": {"func": generate_sa1_crosswalk, "outputs": ["sa1_crosswalk.csv"],
                               "depends_on": ["generate_normalized_demographic_allocation",
                                              "patch_mb_allocations_with_sal"]},

    # 9. Demographic profile generation (SA1)
    "generate_demographic_profile_sa1": {"func": generate_demographic_profile_sa1, "outputs": ["sa1_demographics.csv"],
                                         "depends_on": ["convert_shapefiles_to_geojson_step"]},

    # 10. Solar installation parsing/aggregation
    "generate_sres_sa1_installations": {"func": generate_sres_sa1_installations,
                                        "outputs": ["solar_installation_totals_sa1.csv"],
                                        "depends_on": ["ensure_xls_extensions", "generate_sa1_crosswalk"]},
    "generate_sres_sa1_installations_time_series": {"func": generate_sres_sa1_installations_time_series,
                                                    "outputs": ["solar_installation_time_series_sa1.csv"],
                                                    "depends_on": ["ensure_xls_extensions", "generate_sa1_crosswalk"]},

    # 11. Metrics table production
    "generate_metrics_table_sa1": {"func": generate_metrics_table_sa1,
                                   "outputs": ["solar_installation_metrics_sa1.csv"],
                                   "depends_on": ["generate_demographic_profile_sa1", "generate_sres_sa1_installations",
                                                  "generate_sa1_crosswalk"]},

    # 12. SEIFA enrichment
    "generate_seifa_sa1_2021": {"func": generate_seifa_sa1_2021, "outputs": ["seifa_sa1_2021.csv"],
                                "depends_on": ["download_all_sources"]},
    "integrate_sa1_seifa_to_sa1": {"func": integrate_sa1_seifa_to_sa1,
                                   "outputs": ["solar_installation_metrics_with_seifa.csv"],
                                   "depends_on": ["generate_seifa_sa1_2021", "generate_metrics_table_sa1"]},

    # 13. Aggregation/export at higher geographic levels
    "aggregate_and_export_geographic_levels_from_sa1": {"func": aggregate_and_export_geographic_levels_from_sa1,
                                                        "outputs": ["robust_sa2_snapshot.csv",
                                                                    "robust_sa3_snapshot.csv",
                                                                    "robust_sa4_snapshot.csv",
                                                                    "robust_lga_snapshot.csv",
                                                                    "robust_gccsa_snapshot.csv",
                                                                    "robust_state_snapshot.csv"],
                                                        "depends_on": ["generate_sres_sa1_installations_time_series",
                                                                       "generate_metrics_table_sa1",
                                                                       "generate_sa1_crosswalk"]},

    # 14. Large-scale solar summary (utility-scale)
    "generate_unified_large_scale_solar_summary": {"func": generate_unified_large_scale_solar_summary,
                                                   "outputs": ["large_scale_solar_summary.csv"],
                                                   "depends_on": ["ensure_xls_extensions"]},

    # 15. Postcode summary
    "generate_postcode_summary": {"func": generate_postcode_summary, "outputs": ["postcode_summary.csv"],
                                  "depends_on": ["generate_sres_sa1_installations_time_series"]},

    # 16. Merge and export for geospatial analysis
    "post_pipeline_merge": {"func": post_pipeline_merge, "outputs": ["normalized/merged_kepler_ready.geojson"],
                            "depends_on": ["integrate_sa1_seifa_to_sa1", "convert_shapefiles_to_geojson_step"]}}


def get_ready_steps(completed):
    ready = []
    for step, meta in PIPELINE_REGISTRY.items():
        if step in completed:
            continue
        unmet = []
        for dep in meta["depends_on"]:
            # If dependency is another pipeline step
            if dep in PIPELINE_REGISTRY:
                if dep not in completed:
                    unmet.append(dep)
            else:
                # Otherwise, treat as file and check existence
                if not file_exists_anywhere(dep):
                    unmet.append(dep)
        if not unmet:
            ready.append(step)
    return ready


def print_pipeline_call_graph():
    G = nx.DiGraph()
    for step, meta in PIPELINE_REGISTRY.items():
        G.add_node(step)
        for dep in meta["depends_on"]:
            # Only draw edges for dependencies that are also registered steps
            if dep in PIPELINE_REGISTRY:
                G.add_edge(dep, step)
            else:
                G.add_edge(dep, step)  # Also show file dependencies

    pos = nx.spring_layout(G, k=0.5, iterations=100)
    plt.figure(figsize=(16, 9))
    nx.draw(G, pos, with_labels=True, node_size=4000, node_color="lightblue", font_size=9, font_weight="bold",
            arrowsize=18)
    plt.title("Pipeline Call Graph / Dependency Tree")
    plt.savefig("pipeline_call_graph.png", dpi=300, bbox_inches='tight')


def pipeline_step(outputs=None, depends_on=None):
    outputs = outputs or []
    depends_on = depends_on or []

    def decorator(func):
        step_name = func.__name__
        PIPELINE_REGISTRY[step_name] = {"func": func, "outputs": outputs, "depends_on": depends_on, }

        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            return func(*args, **kwargs)

        return wrapper

    return decorator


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
                logging.error("No ready steps, but pipeline not complete; check dependencies!")
                break
            for step in ready:
                if step not in pending:
                    if step not in already_warned:
                        logging.warning(f"Step {step} already launched; skipping.")
                        already_warned.add(step)
                    continue
                if step in running_futures.values():
                    if step not in already_warned:
                        logging.warning(f"Step {step} is already running; skipping.")
                        already_warned.add(step)
                    continue
                fut = executor.submit(PIPELINE_REGISTRY[step]["func"], config)
                running_futures[fut] = step
                pending.remove(step)
            done, _ = concurrent.futures.wait(list(running_futures.keys()),
                                              return_when=concurrent.futures.FIRST_COMPLETED)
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
                    logging.error(f"❌ Step failed: {step}\n{exc}\n{traceback.format_exc()}")
                running_futures.pop(fut)
    logging.info("✅ All pipeline steps complete.")


if __name__ == "__main__":
    run_pipeline(PIPELINE_CONFIG)
    print_pipeline_call_graph()