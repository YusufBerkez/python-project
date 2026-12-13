"""Standalone Parquet reader loading only selected columns and filtered rows via PyArrow."""

import argparse
import os
import sys
import time

import pandas as pd

from src.data_loading import validate_file_path

DEFAULT_PARQUET_PATH = os.path.join("data", "final", "nyc_311_cleaned.parquet")
DEFAULT_CLEAN_CSV_PATH = os.path.join("data", "processed", "nyc_311_cleaned.csv")

DEFAULT_SELECTED_COLUMNS = [
    "unique_key",
    "created_date_iso",
    "borough_norm",
    "agency_norm",
    "status_norm",
    "resolution_hours",
    "sla_breached",
]


def build_pyarrow_row_filters(borough="", agency="", status="", min_hours=None, only_breached=False):
    """Build PyArrow predicate-pushdown row filter tuples for pd.read_parquet."""
    filters = []
    if borough is not None and borough.strip() != "":
        filters.append(("borough_norm", "==", borough.strip().casefold()))
    if agency is not None and agency.strip() != "":
        filters.append(("agency_norm", "==", agency.strip().casefold()))
    if status is not None and status.strip() != "":
        filters.append(("status_norm", "==", status.strip().casefold()))
    if min_hours is not None:
        if isinstance(min_hours, bool) or not isinstance(min_hours, (int, float)) or min_hours < 0:
            raise ValueError("min_hours must be zero or a positive number.")
        filters.append(("resolution_hours", ">=", float(min_hours)))
    if only_breached:
        filters.append(("sla_breached", "==", True))
    return filters


def query_parquet_subset(
    parquet_path=DEFAULT_PARQUET_PATH,
    columns=None,
    borough="",
    agency="",
    status="",
    min_hours=None,
    only_breached=False,
):
    """Load only requested columns and matching rows from Parquet without full-table CSV parsing."""
    checked_parquet = validate_file_path(parquet_path, ".parquet", must_exist=True)
    selected_cols = columns
    if selected_cols is None or len(selected_cols) == 0:
        selected_cols = list(DEFAULT_SELECTED_COLUMNS)

    row_filters = build_pyarrow_row_filters(
        borough=borough,
        agency=agency,
        status=status,
        min_hours=min_hours,
        only_breached=only_breached,
    )

    filter_arg = None
    if len(row_filters) > 0:
        filter_arg = row_filters

    # Warm the PyArrow reader once on metadata before measuring selective I/O time.
    _ = pd.read_parquet(checked_parquet, columns=["unique_key"])

    t0 = time.perf_counter()
    subset_df = pd.read_parquet(checked_parquet, columns=selected_cols, filters=filter_arg)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0

    mem_bytes = int(subset_df.memory_usage(deep=True).sum())
    disk_bytes = int(os.path.getsize(checked_parquet))

    return {
        "dataframe": subset_df,
        "parquet_path": checked_parquet,
        "selected_columns": list(selected_cols),
        "applied_filters": row_filters,
        "matched_rows": int(len(subset_df)),
        "loaded_columns": int(len(subset_df.columns)),
        "parquet_read_ms": elapsed_ms,
        "subset_memory_bytes": mem_bytes,
        "parquet_disk_bytes": disk_bytes,
    }


def compare_with_full_csv(csv_path, borough="", agency="", status="", min_hours=None, only_breached=False):
    """Measure full CSV load + in-memory row filtering for direct comparison with Parquet pushdown."""
    checked_csv = validate_file_path(csv_path, ".csv", must_exist=True)
    t0 = time.perf_counter()
    full_df = pd.read_csv(checked_csv, low_memory=False)
    mask = pd.Series(True, index=full_df.index)
    if borough is not None and borough.strip() != "":
        mask = mask & (full_df["borough_norm"] == borough.strip().casefold())
    if agency is not None and agency.strip() != "":
        mask = mask & (full_df["agency_norm"] == agency.strip().casefold())
    if status is not None and status.strip() != "":
        mask = mask & (full_df["status_norm"] == status.strip().casefold())
    if min_hours is not None:
        mask = mask & (full_df["resolution_hours"] >= float(min_hours))
    if only_breached:
        mask = mask & (full_df["sla_breached"] == True)
    filtered = full_df.loc[mask]
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return {
        "csv_disk_bytes": int(os.path.getsize(checked_csv)),
        "csv_full_memory_bytes": int(full_df.memory_usage(deep=True).sum()),
        "csv_read_and_filter_ms": elapsed_ms,
        "csv_matched_rows": int(len(filtered)),
    }


def build_parser():
    parser = argparse.ArgumentParser(
        prog="parquet_query.py",
        description="Read only selected columns and predicate-filtered rows from NYC 311 Parquet storage.",
    )
    parser.add_argument("--parquet", default=DEFAULT_PARQUET_PATH, help="Path to cleaned Parquet file")
    parser.add_argument("--csv", default=DEFAULT_CLEAN_CSV_PATH, help="Optional cleaned CSV for benchmark comparison")
    parser.add_argument("--borough", default="", help="Filter by normalized borough name (e.g. bronx, manhattan)")
    parser.add_argument("--agency", default="", help="Filter by agency code (e.g. hpd, nypd, dsny)")
    parser.add_argument("--status", default="", help="Filter by ticket status (e.g. closed, open)")
    parser.add_argument("--min-hours", type=float, default=None, help="Minimum resolution_hours filter")
    parser.add_argument("--only-breached", action="store_true", help="Load only 48h SLA breached rows")
    parser.add_argument(
        "--columns",
        nargs="+",
        default=None,
        help="Specific columns to load from Parquet (default: 7 core SLA columns)",
    )
    parser.add_argument("--head", type=int, default=8, help="Number of sample rows to print")
    return parser


def main(argv=None):
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
        if args.head <= 0 or args.head > 100:
            raise ValueError("head must be between 1 and 100.")

        res = query_parquet_subset(
            parquet_path=args.parquet,
            columns=args.columns,
            borough=args.borough,
            agency=args.agency,
            status=args.status,
            min_hours=args.min_hours,
            only_breached=args.only_breached,
        )
        df = res["dataframe"]
        print("Parquet Selective Column + Row Pushdown Query")
        print(f"  Parquet file      : {res['parquet_path']} ({res['parquet_disk_bytes']:,} bytes)")
        print(f"  Selected columns  : {', '.join(res['selected_columns'])} ({res['loaded_columns']} cols)")
        print(f"  Row pushdown      : {res['applied_filters'] if len(res['applied_filters']) > 0 else 'None (all rows)'}")
        print(f"  Matched shape     : {res['matched_rows']:,} rows x {res['loaded_columns']} cols")
        print(f"  Parquet read time : {res['parquet_read_ms']:.2f} ms")
        print(f"  Subset RAM usage  : {res['subset_memory_bytes']:,} bytes ({res['subset_memory_bytes'] / 1024.0:.1f} KB)")

        if args.csv != "" and os.path.isfile(args.csv):
            comp = compare_with_full_csv(
                csv_path=args.csv,
                borough=args.borough,
                agency=args.agency,
                status=args.status,
                min_hours=args.min_hours,
                only_breached=args.only_breached,
            )
            speedup = 1.0
            if res["parquet_read_ms"] > 0:
                speedup = comp["csv_read_and_filter_ms"] / res["parquet_read_ms"]
            mem_saved_pct = 0.0
            if comp["csv_full_memory_bytes"] > 0:
                mem_saved_pct = 100.0 * (1.0 - (res["subset_memory_bytes"] / comp["csv_full_memory_bytes"]))
            print("\nComparison vs Full CSV Load + In-Memory Filter")
            print(f"  Full CSV size     : {comp['csv_disk_bytes']:,} bytes")
            print(f"  CSV load+filter   : {comp['csv_read_and_filter_ms']:.2f} ms ({speedup:.1f}x slower than Parquet)")
            print(f"  Full CSV RAM      : {comp['csv_full_memory_bytes']:,} bytes (-{mem_saved_pct:.1f}% RAM with Parquet subset)")

        if len(df) > 0:
            print(f"\nFirst {min(args.head, len(df))} matched rows:")
            print(df.head(args.head).to_string(index=False))
        return 0
    except ValueError as error:
        print(f"Error: {error}")
        return 1
    except FileNotFoundError as error:
        print(f"Error: {error}")
        return 1
    except OSError as error:
        print(f"File error: {error}")
        return 1
    except KeyboardInterrupt:
        print("\nOperation cancelled by user.")
        return 130


if __name__ == "__main__":
    sys.exit(main())
