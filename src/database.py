"""SQLite STRICT storage (isolation_level=None, vectorized bulk insert) and PyArrow Parquet I/O."""

import os
import sqlite3
import time

import numpy as np
import pandas as pd

from src.data_loading import ensure_not_same_file, validate_file_path
from src.notices import utc_now_iso

DEFAULT_DB_PATH = os.path.join("data", "nyc_311.db")
DEFAULT_CLEAN_CSV = os.path.join("data", "processed", "nyc_311_cleaned.csv")
DEFAULT_QUARANTINE_CSV = os.path.join("data", "processed", "nyc_311_quarantine.csv")
DEFAULT_PARQUET_PATH = os.path.join("data", "final", "nyc_311_cleaned.parquet")

DASHBOARD_PARQUET_COLUMNS = [
    "unique_key",
    "borough_norm",
    "agency_norm",
    "status_norm",
    "resolution_hours",
    "sla_breached",
]

REQUIRED_TABLES = [
    "borough_demographics",
    "service_requests",
    "quarantine_records",
    "pipeline_runs",
    "sla_alerts",
]

SCHEMA_SQL = [
    """
    CREATE TABLE IF NOT EXISTS borough_demographics (
        borough_norm TEXT PRIMARY KEY,
        borough_name TEXT NOT NULL,
        population_2020 INTEGER NOT NULL CHECK (population_2020 > 0),
        land_area_sq_mi REAL NOT NULL CHECK (land_area_sq_mi > 0)
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS service_requests (
        unique_key TEXT PRIMARY KEY,
        created_date TEXT NOT NULL,
        closed_date TEXT,
        created_date_iso TEXT NOT NULL,
        created_hour INTEGER NOT NULL,
        agency TEXT NOT NULL,
        agency_norm TEXT NOT NULL,
        complaint_type TEXT NOT NULL,
        complaint_norm TEXT NOT NULL,
        descriptor_norm TEXT NOT NULL,
        incident_zip TEXT,
        zip5 TEXT,
        zip_valid_nyc INTEGER NOT NULL CHECK (zip_valid_nyc = 0 OR zip_valid_nyc = 1),
        community_board_code TEXT,
        bbl_clean TEXT,
        bbl_valid INTEGER NOT NULL CHECK (bbl_valid = 0 OR bbl_valid = 1),
        coord_valid_nyc INTEGER NOT NULL CHECK (coord_valid_nyc = 0 OR coord_valid_nyc = 1),
        borough_raw TEXT NOT NULL,
        borough_norm TEXT NOT NULL,
        borough_ref TEXT,
        status_raw TEXT NOT NULL,
        status_norm TEXT NOT NULL,
        channel_norm TEXT NOT NULL,
        status_date_conflict INTEGER NOT NULL CHECK (
            status_date_conflict = 0 OR status_date_conflict = 1
        ),
        resolution_hours REAL,
        sla_breached INTEGER CHECK (
            sla_breached IS NULL OR sla_breached = 0 OR sla_breached = 1
        ),
        FOREIGN KEY (borough_ref) REFERENCES borough_demographics(borough_norm)
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS quarantine_records (
        id INTEGER PRIMARY KEY,
        unique_key TEXT,
        created_date TEXT,
        closed_date TEXT,
        agency TEXT,
        complaint_type TEXT,
        borough TEXT,
        incident_zip TEXT,
        status TEXT,
        quarantine_reason TEXT NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS pipeline_runs (
        id INTEGER PRIMARY KEY,
        ran_at TEXT NOT NULL,
        raw_rows INTEGER NOT NULL,
        replay_rows INTEGER NOT NULL,
        quarantine_rows INTEGER NOT NULL,
        clean_rows INTEGER NOT NULL,
        measured_rows INTEGER NOT NULL,
        missing_duration_rows INTEGER NOT NULL,
        sla_hours REAL NOT NULL,
        csv_bytes INTEGER NOT NULL,
        parquet_bytes INTEGER NOT NULL,
        csv_read_ms REAL NOT NULL,
        parquet_read_ms REAL NOT NULL
    ) STRICT
    """,
    """
    CREATE TABLE IF NOT EXISTS sla_alerts (
        id INTEGER PRIMARY KEY,
        run_id INTEGER,
        scope_name TEXT NOT NULL,
        alert_level TEXT NOT NULL CHECK (
            alert_level = 'WARNING' OR alert_level = 'CRITICAL'
        ),
        metric_value REAL NOT NULL,
        threshold_value REAL NOT NULL,
        channel TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status = 'SENT' OR status = 'FAILED'),
        response_text TEXT NOT NULL,
        sent_at TEXT NOT NULL,
        FOREIGN KEY (run_id) REFERENCES pipeline_runs(id)
    ) STRICT
    """,
    "CREATE INDEX IF NOT EXISTS idx_sr_borough ON service_requests(borough_norm)",
    "CREATE INDEX IF NOT EXISTS idx_sr_agency ON service_requests(agency_norm)",
    "CREATE INDEX IF NOT EXISTS idx_sr_date ON service_requests(created_date_iso)",
]


def open_database(db_path=DEFAULT_DB_PATH):
    """Open SQLite with isolation_level=None (Python 3.10-3.13 compatible) and foreign keys enabled."""
    checked = validate_file_path(db_path, ".db", must_exist=False, allow_memory=True)
    if checked != ":memory:":
        parent = os.path.dirname(checked)
        if parent != "" and not os.path.isdir(parent):
            os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(checked, isolation_level=None)
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def initialize_schema(conn):
    """Create all STRICT tables and indexes idempotently (upgrading old schema if needed)."""
    conn.execute("PRAGMA foreign_keys = ON")
    info_rows = conn.execute("PRAGMA table_info(service_requests)").fetchall()
    if len(info_rows) > 0 and len(info_rows) != 26:
        conn.execute("DROP TABLE IF EXISTS service_requests")
    for statement in SCHEMA_SQL:
        conn.execute(statement)


def verify_database_ready(conn):
    """Confirm that every required table exists in the connected SQLite database."""
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
    existing = set()
    for row in rows:
        existing.add(row[0])
    missing = []
    for table_name in REQUIRED_TABLES:
        if table_name not in existing:
            missing.append(table_name)
    if len(missing) > 0:
        joined = ", ".join(missing)
        raise ValueError(
            f"Database is not initialized (missing tables: {joined}). Run 'python main.py pipeline' first."
        )


def open_existing_database(db_path=DEFAULT_DB_PATH):
    """Open an initialized SQLite file and verify its schema."""
    checked = validate_file_path(db_path, ".db", must_exist=True, allow_memory=False)
    conn = open_database(checked)
    try:
        verify_database_ready(conn)
    except Exception:
        conn.close()
        raise
    return conn


def export_csv_and_parquet(
    clean_df,
    quarantine_df,
    raw_source_path,
    cleaned_csv_path=DEFAULT_CLEAN_CSV,
    quarantine_csv_path=DEFAULT_QUARANTINE_CSV,
    parquet_path=DEFAULT_PARQUET_PATH,
):
    """Write cleaned CSV, quarantine CSV, and Parquet, then benchmark selective column reading."""
    checked_clean = validate_file_path(cleaned_csv_path, ".csv", must_exist=False)
    checked_quar = validate_file_path(quarantine_csv_path, ".csv", must_exist=False)
    checked_parq = validate_file_path(parquet_path, ".parquet", must_exist=False)

    if raw_source_path != "":
        ensure_not_same_file(checked_clean, raw_source_path, "raw input CSV")
        ensure_not_same_file(checked_quar, raw_source_path, "raw input CSV")

    for target in (checked_clean, checked_quar, checked_parq):
        parent = os.path.dirname(target)
        if parent != "" and not os.path.isdir(parent):
            os.makedirs(parent, exist_ok=True)

    export_df = clean_df.drop(columns=["created_dt", "closed_dt"], errors="ignore").copy()
    export_df.to_csv(checked_clean, index=False)
    quarantine_df.to_csv(checked_quar, index=False)
    export_df.to_parquet(checked_parq, index=False)

    csv_bytes = int(os.path.getsize(checked_clean))
    parquet_bytes = int(os.path.getsize(checked_parq))

    _ = pd.read_parquet(checked_parq, columns=["unique_key"])

    t0 = time.perf_counter()
    _ = pd.read_csv(checked_clean, low_memory=False)
    csv_read_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    _ = pd.read_parquet(checked_parq, columns=DASHBOARD_PARQUET_COLUMNS)
    parquet_read_ms = (time.perf_counter() - t1) * 1000.0

    reduction_pct = 0.0
    if csv_bytes > 0:
        reduction_pct = 100.0 * (1.0 - (parquet_bytes / csv_bytes))

    return {
        "cleaned_csv_path": checked_clean,
        "quarantine_csv_path": checked_quar,
        "parquet_path": checked_parq,
        "csv_bytes": csv_bytes,
        "parquet_bytes": parquet_bytes,
        "size_reduction_pct": reduction_pct,
        "csv_read_ms": csv_read_ms,
        "parquet_read_ms": parquet_read_ms,
    }


def read_dashboard_parquet(parquet_path=DEFAULT_PARQUET_PATH, columns=None, filters=None):
    """Read only requested columns and optional predicate-filtered rows from Parquet."""
    checked = validate_file_path(parquet_path, ".parquet", must_exist=True)
    selected = columns
    if selected is None:
        selected = list(DASHBOARD_PARQUET_COLUMNS)
    return pd.read_parquet(checked, columns=selected, filters=filters)


def _prepare_vectorized_sql_requests(clean_df, known_borough_set):
    """Prepare the 25-column service_requests DataFrame using vectorized Pandas Series methods."""
    sql_df = pd.DataFrame(index=clean_df.index)
    sql_df["unique_key"] = clean_df["unique_key"].astype("string")
    sql_df["created_date"] = clean_df["created_date"].fillna("").astype("string")
    sql_df["closed_date"] = clean_df["closed_date"].where(clean_df["closed_date"].notna(), None)
    sql_df["created_date_iso"] = clean_df["created_date_iso"].fillna("").astype("string")
    sql_df["created_hour"] = clean_df["created_hour"].astype("int64")
    sql_df["agency"] = clean_df["agency"].fillna("UNKNOWN").astype("string")
    sql_df["agency_norm"] = clean_df["agency_norm"].fillna("unknown").astype("string")
    sql_df["complaint_type"] = clean_df["complaint_type"].fillna("Unspecified").astype("string")
    sql_df["complaint_norm"] = clean_df["complaint_norm"].fillna("unspecified").astype("string")
    sql_df["descriptor_norm"] = clean_df["descriptor_norm"].fillna("unspecified").astype("string")
    sql_df["incident_zip"] = clean_df["incident_zip"].where(clean_df["incident_zip"].notna(), None)
    sql_df["zip5"] = clean_df["zip5"].where(clean_df["zip5"].notna(), None)
    sql_df["zip_valid_nyc"] = clean_df["zip_valid_nyc"].fillna(False).astype("int64")
    sql_df["community_board_code"] = clean_df["community_board_code"].where(
        clean_df["community_board_code"].notna(), None
    )
    sql_df["bbl_clean"] = clean_df["bbl_clean"].where(clean_df["bbl_clean"].notna(), None)
    sql_df["bbl_valid"] = clean_df["bbl_valid"].fillna(False).astype("int64")
    sql_df["coord_valid_nyc"] = clean_df["coord_valid_nyc"].fillna(False).astype("int64")
    sql_df["borough_raw"] = clean_df["borough"].fillna("Unspecified").astype("string")
    sql_df["borough_norm"] = clean_df["borough_norm"].fillna("unspecified").astype("string")
    in_known = sql_df["borough_norm"].isin(known_borough_set)
    sql_df["borough_ref"] = sql_df["borough_norm"].where(in_known, None)
    sql_df["status_raw"] = clean_df["status"].fillna("Unspecified").astype("string")
    sql_df["status_norm"] = clean_df["status_norm"].fillna("unspecified").astype("string")
    sql_df["channel_norm"] = clean_df["channel_norm"].fillna("unknown").astype("string")
    sql_df["status_date_conflict"] = clean_df["status_date_conflict"].fillna(False).astype("int64")
    sql_df["resolution_hours"] = clean_df["resolution_hours"].astype("float64")

    sla_int = pd.Series(np.nan, index=clean_df.index, dtype="float64")
    has_sla = clean_df["sla_breached"].notna()
    sla_int.loc[has_sla] = clean_df.loc[has_sla, "sla_breached"].astype("int64").astype("float64")
    sql_df["sla_breached"] = sla_int.astype("Int64")
    return sql_df


def _dataframe_to_sql_rows(frame):
    """Convert a DataFrame into SQLite-ready rows in vectorized C/NumPy without Python row loops."""
    obj_df = frame.astype(object)
    cleaned_obj = obj_df.where(frame.notna(), None)
    return cleaned_obj.to_numpy().tolist()


def persist_cleaned_dataset(conn, pop_df, clean_df, quarantine_df, audit, storage_stats):
    """Persist lookup rows, cleaned requests, quarantine records, and run metadata atomically."""
    initialize_schema(conn)

    pop_clean = pop_df[["borough_norm", "borough_name", "population_2020", "land_area_sq_mi"]].copy()
    pop_clean["population_2020"] = pop_clean["population_2020"].astype("int64")
    pop_clean["land_area_sq_mi"] = pop_clean["land_area_sq_mi"].astype("float64")
    known_norms = set(pop_clean["borough_norm"].tolist())

    sql_requests_df = _prepare_vectorized_sql_requests(clean_df, known_norms)
    pop_rows = _dataframe_to_sql_rows(pop_clean)
    request_rows = _dataframe_to_sql_rows(sql_requests_df)

    quarantine_rows = []
    if len(quarantine_df) > 0:
        quar_sql = quarantine_df[
            [
                "unique_key",
                "created_date",
                "closed_date",
                "agency",
                "complaint_type",
                "borough",
                "incident_zip",
                "status",
                "quarantine_reason",
            ]
        ].copy()
        quarantine_rows = _dataframe_to_sql_rows(quar_sql)

    ran_at = utc_now_iso()
    conn.execute("BEGIN")
    try:
        conn.executemany(
            "INSERT INTO borough_demographics "
            "(borough_norm, borough_name, population_2020, land_area_sq_mi) "
            "VALUES (?, ?, ?, ?) "
            "ON CONFLICT(borough_norm) DO UPDATE SET "
            "borough_name = excluded.borough_name, "
            "population_2020 = excluded.population_2020, "
            "land_area_sq_mi = excluded.land_area_sq_mi",
            pop_rows,
        )
        conn.execute("DELETE FROM service_requests")
        conn.execute("DELETE FROM quarantine_records")

        conn.executemany(
            "INSERT INTO service_requests ("
            "unique_key, created_date, closed_date, created_date_iso, created_hour, "
            "agency, agency_norm, complaint_type, complaint_norm, descriptor_norm, "
            "incident_zip, zip5, zip_valid_nyc, community_board_code, bbl_clean, "
            "bbl_valid, coord_valid_nyc, borough_raw, borough_norm, borough_ref, "
            "status_raw, status_norm, channel_norm, status_date_conflict, "
            "resolution_hours, sla_breached"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            request_rows,
        )

        if len(quarantine_rows) > 0:
            conn.executemany(
                "INSERT INTO quarantine_records ("
                "unique_key, created_date, closed_date, agency, complaint_type, "
                "borough, incident_zip, status, quarantine_reason"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                quarantine_rows,
            )

        cursor = conn.execute(
            "INSERT INTO pipeline_runs ("
            "ran_at, raw_rows, replay_rows, quarantine_rows, clean_rows, "
            "measured_rows, missing_duration_rows, sla_hours, "
            "csv_bytes, parquet_bytes, csv_read_ms, parquet_read_ms"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                ran_at,
                int(audit["raw_rows"]),
                int(audit["replay_duplicate_rows"]),
                int(audit["quarantine_rows"]),
                int(audit["clean_rows"]),
                int(audit["measured_duration_rows"]),
                int(audit["missing_duration_rows"]),
                float(audit["sla_hours_threshold"]),
                int(storage_stats["csv_bytes"]),
                int(storage_stats["parquet_bytes"]),
                float(storage_stats["csv_read_ms"]),
                float(storage_stats["parquet_read_ms"]),
            ),
        )
        run_id = int(cursor.lastrowid)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise

    return run_id


def save_sla_alert_logs(conn, run_id, alert_entries):
    """Save delivered or failed Notice outcomes inside an explicit SQLite transaction."""
    if len(alert_entries) == 0:
        return 0
    rows = []
    for entry in alert_entries:
        rows.append(
            (
                run_id,
                str(entry["scope_name"]),
                str(entry["alert_level"]),
                float(entry["metric_value"]),
                float(entry["threshold_value"]),
                str(entry["channel"]),
                str(entry["status"]),
                str(entry["response_text"]),
                str(entry["sent_at"]),
            )
        )
    conn.execute("BEGIN")
    try:
        conn.executemany(
            "INSERT INTO sla_alerts ("
            "run_id, scope_name, alert_level, metric_value, threshold_value, "
            "channel, status, response_text, sent_at"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            rows,
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return len(rows)


TABLE_COUNT_QUERIES = {
    "borough_demographics": "SELECT COUNT(*) FROM borough_demographics",
    "service_requests": "SELECT COUNT(*) FROM service_requests",
    "quarantine_records": "SELECT COUNT(*) FROM quarantine_records",
    "pipeline_runs": "SELECT COUNT(*) FROM pipeline_runs",
    "sla_alerts": "SELECT COUNT(*) FROM sla_alerts",
}


def get_database_table_counts(conn):
    """Return live row counts for all 5 STRICT SQLite tables using static SQL."""
    counts = {}
    for table_name, sql_query in TABLE_COUNT_QUERIES.items():
        row = conn.execute(sql_query).fetchone()
        counts[table_name] = int(row[0])
    return counts


def query_service_requests(
    conn,
    borough_norm=None,
    agency_norm=None,
    status_norm=None,
    date_from=None,
    date_to=None,
    limit=50,
):
    """Query cleaned service requests with static parameterized SQL filters."""
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0 or limit > 500:
        raise ValueError("limit must be an integer between 1 and 500.")

    b_val = None
    if borough_norm is not None and borough_norm.strip() != "":
        b_val = borough_norm.strip().casefold()
    a_val = None
    if agency_norm is not None and agency_norm.strip() != "":
        a_val = agency_norm.strip().casefold()
    s_val = None
    if status_norm is not None and status_norm.strip() != "":
        s_val = status_norm.strip().casefold()
    df_val = None
    if date_from is not None and date_from.strip() != "":
        df_val = date_from.strip()
    dt_val = None
    if date_to is not None and date_to.strip() != "":
        dt_val = date_to.strip()

    sql = (
        "SELECT sr.unique_key, sr.created_date_iso, sr.agency, sr.complaint_type, "
        "COALESCE(bd.borough_name, 'Unspecified') AS borough_display, "
        "sr.zip5, sr.status_raw, sr.resolution_hours, sr.sla_breached "
        "FROM service_requests AS sr "
        "LEFT JOIN borough_demographics AS bd ON bd.borough_norm = sr.borough_ref "
        "WHERE (? IS NULL OR sr.borough_norm = ?) "
        "AND (? IS NULL OR sr.agency_norm = ?) "
        "AND (? IS NULL OR sr.status_norm = ?) "
        "AND (? IS NULL OR sr.created_date_iso >= ?) "
        "AND (? IS NULL OR sr.created_date_iso <= ?) "
        "ORDER BY sr.created_date DESC, sr.unique_key DESC LIMIT ?"
    )
    params = (b_val, b_val, a_val, a_val, s_val, s_val, df_val, df_val, dt_val, dt_val, limit)
    cursor = conn.execute(sql, params)
    cols = []
    for desc in cursor.description:
        cols.append(desc[0])
    records = []
    for row in cursor.fetchall():
        records.append(dict(zip(cols, row)))
    return records


def count_filtered_requests(
    conn,
    borough_norm=None,
    agency_norm=None,
    status_norm=None,
    date_from=None,
    date_to=None,
):
    """Count total matching service requests for the active filter parameters."""
    b_val = None
    if borough_norm is not None and borough_norm.strip() != "":
        b_val = borough_norm.strip().casefold()
    a_val = None
    if agency_norm is not None and agency_norm.strip() != "":
        a_val = agency_norm.strip().casefold()
    s_val = None
    if status_norm is not None and status_norm.strip() != "":
        s_val = status_norm.strip().casefold()
    df_val = None
    if date_from is not None and date_from.strip() != "":
        df_val = date_from.strip()
    dt_val = None
    if date_to is not None and date_to.strip() != "":
        dt_val = date_to.strip()

    sql = (
        "SELECT COUNT(*) FROM service_requests AS sr "
        "WHERE (? IS NULL OR sr.borough_norm = ?) "
        "AND (? IS NULL OR sr.agency_norm = ?) "
        "AND (? IS NULL OR sr.status_norm = ?) "
        "AND (? IS NULL OR sr.created_date_iso >= ?) "
        "AND (? IS NULL OR sr.created_date_iso <= ?)"
    )
    params = (b_val, b_val, a_val, a_val, s_val, s_val, df_val, df_val, dt_val, dt_val)
    return int(conn.execute(sql, params).fetchone()[0])


def get_service_request_by_key(conn, unique_key):
    """Fetch one service request joined with its borough Census metadata."""
    cleaned_key = str(unique_key).strip()
    if cleaned_key == "":
        raise ValueError("unique_key cannot be empty.")
    sql = (
        "SELECT sr.unique_key, sr.created_date, sr.closed_date, sr.created_date_iso, "
        "sr.created_hour, sr.agency, sr.complaint_type, sr.descriptor_norm, "
        "sr.incident_zip, sr.zip5, sr.zip_valid_nyc, sr.community_board_code, "
        "sr.bbl_clean, sr.bbl_valid, sr.coord_valid_nyc, sr.borough_raw, sr.borough_norm, "
        "COALESCE(bd.borough_name, 'Unspecified') AS borough_display, "
        "bd.population_2020, sr.status_raw, sr.channel_norm, sr.status_date_conflict, "
        "sr.resolution_hours, sr.sla_breached "
        "FROM service_requests AS sr "
        "LEFT JOIN borough_demographics AS bd ON bd.borough_norm = sr.borough_ref "
        "WHERE sr.unique_key = ?"
    )
    cursor = conn.execute(sql, (cleaned_key,))
    row = cursor.fetchone()
    if row is None:
        return None
    cols = []
    for desc in cursor.description:
        cols.append(desc[0])
    return dict(zip(cols, row))


def query_quarantine_records(conn, limit=30):
    """Return quarantined records stored in SQLite."""
    sql = (
        "SELECT id, unique_key, created_date, closed_date, agency, complaint_type, "
        "borough, incident_zip, status, quarantine_reason "
        "FROM quarantine_records ORDER BY id ASC LIMIT ?"
    )
    cursor = conn.execute(sql, (int(limit),))
    cols = []
    for desc in cursor.description:
        cols.append(desc[0])
    items = []
    for row in cursor.fetchall():
        items.append(dict(zip(cols, row)))
    return items


def get_latest_pipeline_run(conn):
    """Return metadata for the most recent pipeline run, or None if none exist."""
    sql = (
        "SELECT id, ran_at, raw_rows, replay_rows, quarantine_rows, clean_rows, "
        "measured_rows, missing_duration_rows, sla_hours, csv_bytes, parquet_bytes, "
        "csv_read_ms, parquet_read_ms "
        "FROM pipeline_runs ORDER BY id DESC LIMIT 1"
    )
    cursor = conn.execute(sql)
    row = cursor.fetchone()
    if row is None:
        return None
    cols = []
    for desc in cursor.description:
        cols.append(desc[0])
    return dict(zip(cols, row))


def list_sla_alerts(conn, limit=30):
    """Return recent SLA alert delivery logs ordered newest first."""
    sql = (
        "SELECT id, run_id, scope_name, alert_level, metric_value, threshold_value, "
        "channel, status, response_text, sent_at "
        "FROM sla_alerts ORDER BY id DESC LIMIT ?"
    )
    cursor = conn.execute(sql, (int(limit),))
    cols = []
    for desc in cursor.description:
        cols.append(desc[0])
    items = []
    for row in cursor.fetchall():
        items.append(dict(zip(cols, row)))
    return items


def list_filter_choices(conn):
    """Return sorted distinct boroughs, agencies, and statuses stored in SQLite."""
    boroughs = []
    for row in conn.execute("SELECT DISTINCT borough_norm FROM service_requests ORDER BY borough_norm ASC"):
        boroughs.append(row[0])
    agencies = []
    for row in conn.execute("SELECT DISTINCT agency_norm FROM service_requests ORDER BY agency_norm ASC"):
        agencies.append(row[0])
    statuses = []
    for row in conn.execute("SELECT DISTINCT status_norm FROM service_requests ORDER BY status_norm ASC"):
        statuses.append(row[0])
    return {
        "boroughs": boroughs,
        "agencies": agencies,
        "statuses": statuses,
    }


def load_dataframe_from_sqlite(conn):
    """Reconstruct the cleaned analysis DataFrame directly from SQLite tables."""
    sql = (
        "SELECT sr.unique_key, sr.created_date, sr.closed_date, sr.created_date_iso, "
        "sr.created_hour, sr.agency, sr.agency_norm, sr.complaint_type, sr.complaint_norm, "
        "sr.descriptor_norm, sr.incident_zip, sr.zip5, sr.zip_valid_nyc, "
        "sr.community_board_code, sr.bbl_clean, sr.bbl_valid, sr.coord_valid_nyc, "
        "sr.borough_raw AS borough, sr.borough_norm, "
        "bd.borough_name, bd.population_2020, bd.land_area_sq_mi, "
        "sr.status_raw AS status, sr.status_norm, sr.channel_norm, "
        "sr.status_date_conflict, sr.resolution_hours, sr.sla_breached "
        "FROM service_requests AS sr "
        "LEFT JOIN borough_demographics AS bd ON bd.borough_norm = sr.borough_ref"
    )
    df = pd.read_sql_query(sql, conn)
    df["created_dt"] = pd.to_datetime(df["created_date"], errors="coerce")
    df["closed_dt"] = pd.to_datetime(df["closed_date"], errors="coerce")
    return df
