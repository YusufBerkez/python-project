"""Boundary CSV readers, file path validation, and optional NYC 311 Open Data fetcher."""

import os
import urllib.parse

import pandas as pd
import requests

DEFAULT_RAW_CSV = os.path.join("data", "raw", "nyc_311_raw.csv")
DEFAULT_POP_CSV = os.path.join("data", "raw", "nyc_borough_population.csv")
SOCRATA_311_CSV_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.csv"

DEFAULT_NA_VALUES = [
    "",
    "N/A",
    "n/a",
    "NA",
    "NULL",
    "null",
    "None",
    "-",
    "\u2014",
]

REQUIRED_RAW_COLUMNS = [
    "unique_key",
    "created_date",
    "closed_date",
    "agency",
    "agency_name",
    "complaint_type",
    "descriptor",
    "location_type",
    "incident_zip",
    "city",
    "borough",
    "status",
    "open_data_channel_type",
    "latitude",
    "longitude",
]

REQUIRED_POP_COLUMNS = [
    "borough_norm",
    "borough_name",
    "population_2020",
    "land_area_sq_mi",
]


def clean_path_text(value, label):
    """Validate that a path argument is non-empty text."""
    if not isinstance(value, str):
        raise ValueError(f"{label} must be a string.")
    stripped = value.strip()
    if stripped == "":
        raise ValueError(f"{label} cannot be empty.")
    return stripped


def is_protected_system_path(path_text):
    """Reject paths pointing inside operating system directories."""
    raw_norm = path_text.strip().lower().replace("\\", "/")
    if raw_norm.startswith("/etc/") or raw_norm.startswith("/usr/") or raw_norm.startswith("/bin/"):
        return True
    if raw_norm.startswith("/sbin/") or raw_norm.startswith("/system/") or raw_norm.startswith("/windows/"):
        return True

    normalized = os.path.abspath(path_text).lower().replace("\\", "/")
    if normalized.startswith("c:/windows") or normalized.startswith("c:/program files"):
        return True
    if normalized.startswith("c:/programdata"):
        return True
    if normalized.startswith("/etc/") or normalized.startswith("/usr/") or normalized.startswith("/bin/"):
        return True
    if normalized.startswith("/sbin/") or normalized.startswith("/system/") or normalized.startswith("/windows/"):
        return True
    return False


def validate_file_path(file_path, expected_extension, must_exist, allow_memory=False):
    """Check path scope, extension, and file existence."""
    cleaned = clean_path_text(file_path, "file path")
    if allow_memory and cleaned == ":memory:":
        return cleaned
    if is_protected_system_path(cleaned):
        raise ValueError(f"Refused protected system path: {cleaned}")
    if os.path.isdir(cleaned):
        raise ValueError(f"Expected a file path, got a directory: {cleaned}")
    if expected_extension != "":
        ext = os.path.splitext(cleaned)[1].lower()
        if ext != expected_extension.lower():
            raise ValueError(f"Path '{cleaned}' must end with '{expected_extension}'.")
    if must_exist and not os.path.isfile(cleaned):
        raise FileNotFoundError(f"File was not found: {cleaned}")
    return cleaned


def ensure_not_same_file(output_path, protected_source_path, label):
    """Prevent an output step from overwriting a read-only raw input file."""
    if output_path == ":memory:":
        return
    if os.path.abspath(output_path) == os.path.abspath(protected_source_path):
        raise ValueError(f"Output path cannot overwrite {label}: {protected_source_path}")


def load_raw_requests(csv_path=DEFAULT_RAW_CSV):
    """Read raw NYC 311 CSV while preserving string IDs, leading-zero ZIPs, and NA tokens."""
    checked = validate_file_path(csv_path, ".csv", must_exist=True)
    dtype_map = {
        "unique_key": "string",
        "created_date": "string",
        "closed_date": "string",
        "agency": "string",
        "agency_name": "string",
        "complaint_type": "string",
        "descriptor": "string",
        "location_type": "string",
        "incident_zip": "string",
        "city": "string",
        "borough": "string",
        "status": "string",
        "open_data_channel_type": "string",
    }
    try:
        raw_df = pd.read_csv(
            checked,
            dtype=dtype_map,
            na_values=DEFAULT_NA_VALUES,
            keep_default_na=True,
            low_memory=False,
        )
    except Exception as error:
        raise ValueError(f"Could not parse CSV file '{checked}': {error}")

    missing_cols = []
    existing_cols = set(raw_df.columns)
    for col_name in REQUIRED_RAW_COLUMNS:
        if col_name not in existing_cols:
            missing_cols.append(col_name)
    if len(missing_cols) > 0:
        joined = ", ".join(missing_cols)
        raise ValueError(f"Raw 311 CSV is missing required columns: {joined}")
    if len(raw_df) == 0:
        raise ValueError(f"Raw 311 CSV '{checked}' contains zero rows.")
    return raw_df


def load_borough_population(csv_path=DEFAULT_POP_CSV):
    """Load the official 5-borough NYC Census lookup table."""
    checked = validate_file_path(csv_path, ".csv", must_exist=True)
    try:
        pop_df = pd.read_csv(
            checked,
            dtype={"borough_norm": "string", "borough_name": "string"},
        )
    except Exception as error:
        raise ValueError(f"Could not parse borough lookup CSV '{checked}': {error}")

    missing_cols = []
    existing_cols = set(pop_df.columns)
    for col_name in REQUIRED_POP_COLUMNS:
        if col_name not in existing_cols:
            missing_cols.append(col_name)
    if len(missing_cols) > 0:
        joined = ", ".join(missing_cols)
        raise ValueError(f"Borough population CSV is missing required columns: {joined}")

    cleaned = pop_df.copy()
    cleaned["borough_norm"] = cleaned["borough_norm"].str.strip().str.casefold()
    cleaned["borough_name"] = cleaned["borough_name"].str.strip()
    cleaned["population_2020"] = pd.to_numeric(cleaned["population_2020"], errors="coerce")
    cleaned["land_area_sq_mi"] = pd.to_numeric(cleaned["land_area_sq_mi"], errors="coerce")
    if cleaned["population_2020"].isna().any() or (cleaned["population_2020"] <= 0).any():
        raise ValueError("Borough population values must be positive numbers.")
    return cleaned


def fetch_nyc311_slice(output_csv_path, start_iso, end_iso, limit=30000):
    """Download a date-bounded NYC 311 CSV slice from the NYC Open Data Socrata endpoint."""
    checked_out = validate_file_path(output_csv_path, ".csv", must_exist=False)
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0 or limit > 100000:
        raise ValueError("limit must be an integer between 1 and 100000.")
    start_clean = clean_path_text(start_iso, "start_iso")
    end_clean = clean_path_text(end_iso, "end_iso")

    select_cols = ",".join(REQUIRED_RAW_COLUMNS)
    where_clause = f"created_date >= '{start_clean}' AND created_date <= '{end_clean}'"
    query_text = urllib.parse.urlencode(
        {
            "$select": select_cols,
            "$where": where_clause,
            "$order": "created_date ASC, unique_key ASC",
            "$limit": str(limit),
        }
    )
    url = f"{SOCRATA_311_CSV_URL}?{query_text}"
    try:
        response = requests.get(
            url,
            headers={"User-Agent": "COE203-NYC311-SLA-Analyzer/1.0"},
            timeout=60,
        )
        response.raise_for_status()
    except requests.exceptions.RequestException as error:
        raise RuntimeError(f"Failed to download NYC 311 data from Socrata API: {error}")

    parent = os.path.dirname(checked_out)
    if parent != "" and not os.path.isdir(parent):
        os.makedirs(parent, exist_ok=True)
    with open(checked_out, "wb") as handle:
        handle.write(response.content)
    return len(response.content)
