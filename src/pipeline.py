"""Automated end-to-end NYC 311 data cleaning, storage, chart, and SLA alert pipeline."""

from src.data_analysis import (
    build_sla_alert_message,
    compute_agency_sla_summary,
    compute_borough_sla_table,
    compute_daily_borough_tables,
    compute_daily_resampled_counts,
    compute_equity_ranking_comparison,
    compute_trap_comparisons,
    evaluate_sla_alerts,
)
from src.data_cleaning import clean_service_requests
from src.data_inspection import inspect_raw_dataset
from src.data_loading import (
    DEFAULT_POP_CSV,
    DEFAULT_RAW_CSV,
    load_borough_population,
    load_raw_requests,
)
from src.database import (
    DEFAULT_CLEAN_CSV,
    DEFAULT_DB_PATH,
    DEFAULT_PARQUET_PATH,
    DEFAULT_QUARANTINE_CSV,
    export_csv_and_parquet,
    open_database,
    persist_cleaned_dataset,
    save_sla_alert_logs,
)
from src.notices import build_notice_channels, dispatch_notices, utc_now_iso
from src.visualization import DEFAULT_CHARTS_DIR, generate_all_charts


def run_full_pipeline(
    raw_csv_path=DEFAULT_RAW_CSV,
    pop_csv_path=DEFAULT_POP_CSV,
    db_path=DEFAULT_DB_PATH,
    cleaned_csv_path=DEFAULT_CLEAN_CSV,
    quarantine_csv_path=DEFAULT_QUARANTINE_CSV,
    parquet_path=DEFAULT_PARQUET_PATH,
    charts_dir=DEFAULT_CHARTS_DIR,
    sla_hours=48.0,
    breach_warning_pct=35.0,
    ntfy_topic="",
    log_path="",
    skip_alerts=False,
    alert_stream=None,
    verbose=True,
):
    """Execute every stage from raw CSV loading through SQLite/Parquet storage, charts, and alerts."""
    if verbose:
        print(f"[1/7] Loading raw NYC 311 CSV '{raw_csv_path}' and borough Census lookup '{pop_csv_path}'...")
    raw_df = load_raw_requests(raw_csv_path)
    pop_df = load_borough_population(pop_csv_path)

    if verbose:
        print("[2/7] Running vectorized raw data anomaly inspection...")
    inspection = inspect_raw_dataset(raw_df)

    if verbose:
        print("[3/7] Applying 15 vectorized Pandas cleaning steps, quarantine split, and reconciliation...")
    cleaned_bundle = clean_service_requests(raw_df, pop_df, sla_hours=sla_hours)
    clean_df = cleaned_bundle["clean_df"]
    quarantine_df = cleaned_bundle["quarantine_df"]
    audit = cleaned_bundle["audit"]
    cleaning_steps = cleaned_bundle["cleaning_steps"]
    if verbose:
        print(
            f"      Reconciled {audit['raw_rows']:,} raw = "
            f"{audit['replay_duplicate_rows']:,} replay + "
            f"{audit['quarantine_rows']:,} quarantine + "
            f"{audit['clean_rows']:,} clean ({audit['cleaning_steps_count']} steps, unique_key unique={audit['unique_key_is_unique']})."
        )

    if verbose:
        print("[4/7] Exporting cleaned CSV, quarantine CSV, and PyArrow Parquet + benchmarking column projection...")
    storage_stats = export_csv_and_parquet(
        clean_df=clean_df,
        quarantine_df=quarantine_df,
        raw_source_path=raw_csv_path,
        cleaned_csv_path=cleaned_csv_path,
        quarantine_csv_path=quarantine_csv_path,
        parquet_path=parquet_path,
    )
    if verbose:
        print(
            f"      CSV={storage_stats['csv_bytes']:,} B ({storage_stats['csv_read_ms']:.1f} ms) vs "
            f"Parquet={storage_stats['parquet_bytes']:,} B ({storage_stats['parquet_read_ms']:.1f} ms, "
            f"-{storage_stats['size_reduction_pct']:.1f}% size)."
        )

    if verbose:
        print(f"[5/7] Persisting cleaned dataset and audit snapshot into SQLite '{db_path}'...")
    conn = open_database(db_path)
    try:
        run_id = persist_cleaned_dataset(
            conn=conn,
            pop_df=pop_df,
            clean_df=clean_df,
            quarantine_df=quarantine_df,
            audit=audit,
            storage_stats=storage_stats,
        )

        if verbose:
            print(f"[6/7] Computing vectorized SLA metrics and rendering 5 HiDPI charts in '{charts_dir}'...")
        traps = compute_trap_comparisons(clean_df)
        borough_rows = compute_borough_sla_table(clean_df, sla_hours=sla_hours)
        equity_info = compute_equity_ranking_comparison(borough_rows)
        wide_daily, _ = compute_daily_borough_tables(clean_df)
        daily_series = compute_daily_resampled_counts(clean_df)
        agency_rows = compute_agency_sla_summary(clean_df, sla_hours=sla_hours)
        charts = generate_all_charts(
            clean_df=clean_df,
            borough_rows=borough_rows,
            daily_series=daily_series,
            equity_info=equity_info,
            traps=traps,
            output_dir=charts_dir,
            threshold_pct=breach_warning_pct,
        )

        if verbose:
            print("[7/7] Evaluating borough SLA thresholds and dispatching Notice channels...")
        findings = evaluate_sla_alerts(
            borough_rows=borough_rows,
            raw_rows_total=audit["raw_rows"],
            quarantine_rows_total=audit["quarantine_rows"],
            breach_warning_pct=breach_warning_pct,
        )
        saved_alert_rows = 0
        deliveries = []
        if len(findings) > 0 and not skip_alerts:
            evaluated_at = utc_now_iso()
            message = build_sla_alert_message(findings, evaluated_at)
            channels = build_notice_channels(
                ntfy_topic=ntfy_topic,
                log_path=log_path,
                stream=alert_stream,
            )
            deliveries = dispatch_notices(channels, message)
            alert_entries = []
            primary = findings[0]
            for ch_name, status_txt, ack_txt, sent_iso in deliveries:
                alert_entries.append(
                    {
                        "scope_name": f"{len(findings)} boroughs (top: {primary.scope_name})",
                        "alert_level": primary.alert_level,
                        "metric_value": primary.metric_value,
                        "threshold_value": primary.threshold_value,
                        "channel": ch_name,
                        "status": status_txt,
                        "response_text": ack_txt,
                        "sent_at": sent_iso,
                    }
                )
            saved_alert_rows = save_sla_alert_logs(conn, run_id, alert_entries)
    finally:
        conn.close()

    return {
        "run_id": run_id,
        "inspection": inspection,
        "audit": audit,
        "cleaning_steps": cleaning_steps,
        "storage": storage_stats,
        "traps": traps,
        "borough_rows": borough_rows,
        "equity": equity_info,
        "agency_rows": agency_rows,
        "daily_wide_rows": int(len(wide_daily)),
        "charts": charts,
        "findings": findings,
        "deliveries": deliveries,
        "saved_alert_rows": saved_alert_rows,
    }
