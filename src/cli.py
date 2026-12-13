"""Command-line interface using argparse subcommands with clean error trapping."""

import argparse
import os
import sqlite3

from src.data_analysis import (
    build_sla_alert_message,
    compute_borough_sla_table,
    compute_equity_ranking_comparison,
    compute_trap_comparisons,
    evaluate_sla_alerts,
    format_istanbul_time,
)
from src.data_inspection import format_inspection_summary, inspect_raw_dataset
from src.data_loading import (
    DEFAULT_POP_CSV,
    DEFAULT_RAW_CSV,
    fetch_nyc311_slice,
    load_raw_requests,
)
from src.database import (
    DASHBOARD_PARQUET_COLUMNS,
    DEFAULT_CLEAN_CSV,
    DEFAULT_DB_PATH,
    DEFAULT_PARQUET_PATH,
    DEFAULT_QUARANTINE_CSV,
    get_latest_pipeline_run,
    list_sla_alerts,
    load_dataframe_from_sqlite,
    open_existing_database,
    read_dashboard_parquet,
    save_sla_alert_logs,
)
from src.notices import build_notice_channels, dispatch_notices, utc_now_iso
from src.pipeline import run_full_pipeline
from src.visualization import DEFAULT_CHARTS_DIR
from src.web import create_app


def cmd_pipeline(args):
    result = run_full_pipeline(
        raw_csv_path=args.raw_csv,
        pop_csv_path=args.pop_csv,
        db_path=args.db,
        cleaned_csv_path=DEFAULT_CLEAN_CSV,
        quarantine_csv_path=DEFAULT_QUARANTINE_CSV,
        parquet_path=args.parquet,
        charts_dir=args.charts_dir,
        sla_hours=args.sla_hours,
        breach_warning_pct=args.breach_threshold,
        ntfy_topic=args.ntfy_topic,
        log_path=args.log_file,
        skip_alerts=args.skip_alerts,
        verbose=True,
    )
    traps = result["traps"]
    equity = result["equity"]
    print("\nPipeline Completed Successfully")
    print(f"  SQLite Run ID          : #{result['run_id']} ({args.db})")
    print(f"  Parquet File           : {result['storage']['parquet_path']} ({result['storage']['parquet_bytes']:,} bytes)")
    print(f"  Charts Generated       : {len(result['charts'])} PNG files in {args.charts_dir}")
    print(
        f"  Duration Summary       : median={traps.median_hours:.2f}h, "
        f"true_mean={traps.true_mean_hours:.2f}h, "
        f"fillna(0)_mean={traps.naive_fillna_zero_mean_hours:.2f}h"
    )
    print(
        f"  Pooling Check          : pooled={traps.true_pooled_borough_mean_hours:.2f}h vs "
        f"unweighted_group_mean={traps.unweighted_borough_mean_hours:.2f}h"
    )
    print(
        f"  Equity Leader Shift    : raw={equity['raw_breach_leader']} -> "
        f"per_10k_residents={equity['per_10k_breach_leader']}"
    )
    print(f"  SLA Alert Findings     : {len(result['findings'])} (logged deliveries: {result['saved_alert_rows']})")


def cmd_inspect(args):
    raw_df = load_raw_requests(args.raw_csv)
    report = inspect_raw_dataset(raw_df)
    print(format_inspection_summary(report))


def cmd_status(args):
    conn = open_existing_database(args.db)
    try:
        latest = get_latest_pipeline_run(conn)
        clean_df = load_dataframe_from_sqlite(conn)
        alerts = list_sla_alerts(conn, limit=5)
    finally:
        conn.close()

    if latest is not None:
        print(
            f"Latest Pipeline Run #{latest['id']} at {format_istanbul_time(latest['ran_at'])}: "
            f"raw={latest['raw_rows']:,}, replay={latest['replay_rows']:,}, "
            f"quarantine={latest['quarantine_rows']:,}, clean={latest['clean_rows']:,}"
        )
        print(
            f"Storage Benchmark: CSV={latest['csv_bytes']:,} B ({latest['csv_read_ms']:.1f} ms) | "
            f"Parquet={latest['parquet_bytes']:,} B ({latest['parquet_read_ms']:.1f} ms)"
        )

    if os.path.isfile(args.parquet):
        proj = read_dashboard_parquet(args.parquet, columns=DASHBOARD_PARQUET_COLUMNS)
        print(f"Parquet Projection Check: {proj.shape[0]:,} rows x {proj.shape[1]} columns")

    traps = compute_trap_comparisons(clean_df)
    borough_rows = compute_borough_sla_table(clean_df, sla_hours=args.sla_hours)
    equity = compute_equity_ranking_comparison(borough_rows)

    print(
        f"Traps: median={traps.median_hours:.2f}h | true_mean={traps.true_mean_hours:.2f}h | "
        f"fillna(0)={traps.naive_fillna_zero_mean_hours:.2f}h | "
        f"pooled={traps.true_pooled_borough_mean_hours:.2f}h vs unweighted={traps.unweighted_borough_mean_hours:.2f}h"
    )
    print(f"Equity: raw breach leader={equity['raw_breach_leader']} | per-10k leader={equity['per_10k_breach_leader']}")
    print("\nBOROUGH        | SIZE / COUNT  | MEDIAN / MEAN   | 48H BREACH (k/n)     | BOUNDS          | PER 10K")
    print("-" * 98)
    for row in borough_rows:
        print(
            f"{row.borough_name:14s} | {row.total_size:5d} / {row.measured_count:5d} | "
            f"{row.median_hours:6.2f}h / {row.mean_hours:5.2f}h | "
            f"{row.fraction_label:20s} | "
            f"[{row.low_bound_pct:4.1f}%-{row.high_bound_pct:4.1f}%] | "
            f"{row.breaches_per_10k:6.2f}"
        )

    if len(alerts) > 0:
        print(f"\nRecent Alert Deliveries ({len(alerts)} shown):")
        for item in alerts:
            print(
                f"  #{item['id']} [{item['status']}] {item['channel']} | "
                f"{item['scope_name']} ({item['metric_value']:.1f}%) | {item['response_text']}"
            )


def cmd_alerts(args):
    conn = open_existing_database(args.db)
    try:
        latest = get_latest_pipeline_run(conn)
        clean_df = load_dataframe_from_sqlite(conn)
        borough_rows = compute_borough_sla_table(clean_df, sla_hours=args.sla_hours)
        raw_total = int(latest["raw_rows"]) if latest is not None else len(clean_df)
        quar_total = int(latest["quarantine_rows"]) if latest is not None else 0
        run_id = int(latest["id"]) if latest is not None else None

        findings = evaluate_sla_alerts(
            borough_rows=borough_rows,
            raw_rows_total=raw_total,
            quarantine_rows_total=quar_total,
            breach_warning_pct=args.breach_threshold,
        )
        if len(findings) == 0:
            print("No borough exceeded the SLA alert threshold.")
            return

        evaluated_at = utc_now_iso()
        message = build_sla_alert_message(findings, evaluated_at)
        if args.dry_run:
            print(message)
            print("\nDry-run enabled: alert logs were not written and external channels were skipped.")
            return

        channels = build_notice_channels(ntfy_topic=args.ntfy_topic, log_path=args.log_file)
        deliveries = dispatch_notices(channels, message)
        entries = []
        top = findings[0]
        for ch_name, status_txt, ack_txt, sent_iso in deliveries:
            entries.append(
                {
                    "scope_name": f"{len(findings)} boroughs (top: {top.scope_name})",
                    "alert_level": top.alert_level,
                    "metric_value": top.metric_value,
                    "threshold_value": top.threshold_value,
                    "channel": ch_name,
                    "status": status_txt,
                    "response_text": ack_txt,
                    "sent_at": sent_iso,
                }
            )
            print(f"Delivery [{status_txt}] via {ch_name}: {ack_txt}")
        save_sla_alert_logs(conn, run_id, entries)
    finally:
        conn.close()


def cmd_web(args):
    if args.port <= 0 or args.port > 65535:
        raise ValueError("port must be between 1 and 65535.")
    conn = open_existing_database(args.db)
    conn.close()
    app = create_app(
        db_path=args.db,
        parquet_path=args.parquet,
        charts_dir=args.charts_dir,
        raw_csv_path=args.raw_csv,
        pop_csv_path=args.pop_csv,
        sla_hours=args.sla_hours,
        breach_warning_pct=args.breach_threshold,
        ntfy_topic=args.ntfy_topic,
        log_path=args.log_file,
    )
    print(f"Starting NYC 311 SLA Web Dashboard at http://{args.host}:{args.port} (Pipeline page: /pipeline)")
    app.run(host=args.host, port=args.port, debug=False)


def cmd_fetch_data(args):
    written = fetch_nyc311_slice(
        output_csv_path=args.out,
        start_iso=args.start,
        end_iso=args.end,
        limit=args.limit,
    )
    print(f"Downloaded {written:,} bytes from NYC Open Data 311 into '{args.out}'.")


ACTIONS = {
    "pipeline": cmd_pipeline,
    "inspect": cmd_inspect,
    "status": cmd_status,
    "alerts": cmd_alerts,
    "web": cmd_web,
    "fetch-data": cmd_fetch_data,
}


def build_parser():
    parser = argparse.ArgumentParser(
        prog="nyc311-sla",
        description=(
            "NYC 311 Municipal Service Requests & Borough SLA Equity Analyzer: "
            "programmatic data cleaning, SQLite STRICT + Parquet storage, Matplotlib charts, "
            "Notice alerts, and Flask Web Dashboard."
        ),
    )
    parser.add_argument("--raw-csv", default=DEFAULT_RAW_CSV, help="Path to raw NYC 311 CSV")
    parser.add_argument("--pop-csv", default=DEFAULT_POP_CSV, help="Path to NYC borough Census CSV")
    parser.add_argument("--db", default=DEFAULT_DB_PATH, help="Path to working SQLite database")
    parser.add_argument("--parquet", default=DEFAULT_PARQUET_PATH, help="Path to cleaned Parquet file")
    parser.add_argument("--charts-dir", default=DEFAULT_CHARTS_DIR, help="Directory for 300 DPI PNG charts")
    parser.add_argument("--sla-hours", type=float, default=48.0, help="Target SLA window in hours (default: 48.0)")
    parser.add_argument(
        "--breach-threshold",
        type=float,
        default=35.0,
        help="Borough SLA breach alert threshold percentage (default: 35.0)",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    p_pipe = subparsers.add_parser(
        "pipeline",
        help="Run end-to-end inspection, cleaning, SQLite + Parquet export, 5 charts, and SLA alerts",
    )
    p_pipe.add_argument("--ntfy-topic", default="", help="Optional ntfy.sh topic for push notifications")
    p_pipe.add_argument("--log-file", default="", help="Optional .log file path for alert audit lines")
    p_pipe.add_argument("--skip-alerts", action="store_true", help="Skip Notice alert dispatch during pipeline")

    subparsers.add_parser("inspect", help="Scan raw NYC 311 CSV and report data quality anomalies")
    subparsers.add_parser("status", help="Show latest SQLite run metrics, statistical checks, and borough SLA table")

    p_alerts = subparsers.add_parser("alerts", help="Evaluate borough SLA thresholds and send Notice alerts")
    p_alerts.add_argument("--ntfy-topic", default="", help="Optional ntfy.sh topic for push notifications")
    p_alerts.add_argument("--log-file", default="", help="Optional .log file path for alert audit lines")
    p_alerts.add_argument("--dry-run", action="store_true", help="Preview alert message without saving or sending")

    p_web = subparsers.add_parser("web", help="Launch the Flask Web Dashboard")
    p_web.add_argument("--host", default="127.0.0.1", help="Host address (default: 127.0.0.1)")
    p_web.add_argument("--port", type=int, default=5000, help="Port number (default: 5000)")
    p_web.add_argument("--ntfy-topic", default="", help="Optional ntfy.sh topic for dashboard alert triggers")
    p_web.add_argument("--log-file", default="", help="Optional .log file path for dashboard alert triggers")

    p_fetch = subparsers.add_parser("fetch-data", help="Download a date-bounded NYC 311 slice from Socrata API")
    p_fetch.add_argument("--start", required=True, help="Start ISO timestamp, e.g. 2026-11-12T00:00:00")
    p_fetch.add_argument("--end", required=True, help="End ISO timestamp, e.g. 2026-11-26T23:59:59")
    p_fetch.add_argument("--limit", type=int, default=50000, help="Maximum rows (1..100000)")
    p_fetch.add_argument("--out", default=DEFAULT_RAW_CSV, help="Target CSV output path")

    return parser


def main(argv=None):
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
        handler = ACTIONS[args.command]
        handler(args)
        return 0
    except ValueError as error:
        print(f"Error: {error}")
        return 1
    except FileNotFoundError as error:
        print(f"Error: {error}")
        return 1
    except PermissionError as error:
        print(f"Error: Permission denied ({error})")
        return 1
    except sqlite3.Error as error:
        print(f"Database error: {error}")
        return 1
    except OSError as error:
        print(f"File error: {error}")
        return 1
    except RuntimeError as error:
        print(f"Error: {error}")
        return 1
    except AssertionError as error:
        print(f"Integrity error: {error}")
        return 1
    except KeyboardInterrupt:
        print("\nOperation cancelled by user.")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
