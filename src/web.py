"""Flask Web Dashboard (GET /) and End-to-End Pipeline Web Page (GET /pipeline) for NYC 311 SLA."""

from datetime import date
import html
import io
import os

from flask import Flask, request, send_file

from src.data_analysis import (
    build_sla_alert_message,
    compute_agency_sla_summary,
    compute_borough_sla_table,
    compute_daily_resampled_counts,
    compute_equity_ranking_comparison,
    compute_trap_comparisons,
    evaluate_sla_alerts,
    format_istanbul_time,
)
from src.data_cleaning import clean_service_requests
from src.data_inspection import inspect_raw_dataset
from src.data_loading import (
    DEFAULT_POP_CSV,
    DEFAULT_RAW_CSV,
    load_borough_population,
    load_raw_preview_rows,
    load_raw_requests,
)
from src.database import (
    DASHBOARD_PARQUET_COLUMNS,
    DEFAULT_CLEAN_CSV,
    DEFAULT_DB_PATH,
    DEFAULT_PARQUET_PATH,
    DEFAULT_QUARANTINE_CSV,
    count_filtered_requests,
    get_database_table_counts,
    get_latest_pipeline_run,
    get_service_request_by_key,
    list_filter_choices,
    list_sla_alerts,
    load_dataframe_from_sqlite,
    open_existing_database,
    query_quarantine_records,
    query_service_requests,
    read_dashboard_parquet,
    save_sla_alert_logs,
)
from src.notices import build_notice_channels, dispatch_notices, utc_now_iso
from src.pipeline import run_full_pipeline
from src.visualization import (
    DEFAULT_CHARTS_DIR as CHARTS_DIR_DEFAULT,
    build_interactive_plotly_html,
    generate_all_charts,
)

ALLOWED_CHART_FILES = {
    "01_borough_sla_breach_rates.png": (
        "48-Hour SLA Breach Rate by Borough (% and k/n Denominator)",
        "Horizontal Bar Chart (ax.barh)",
        "Horizontal bars start at zero, keep borough labels readable, and display exact (k/n) denominators alongside missing-data bounds.",
    ),
    "02_daily_request_trend.png": (
        "Daily 311 Intake Volume via Calendar-Day Resampling",
        "Time-Series Line Chart (resample('D').size())",
        "Calendar-day resampling preserves the complete daily axis so any zero-event date is shown as 0 rather than skipped.",
    ),
    "03_hour_vs_duration_hexbin.png": (
        "Intake Hour vs Resolution Duration Density",
        "2D Hexbin Density Plot (ax.hexbin + colorbar)",
        "With tens of thousands of resolved points, scatter plots overplot heavily; hexbin aggregates overlapping points into readable density cells.",
    ),
    "04_raw_vs_per10k_borough_map.png": (
        "Raw SLA Breach Workload vs Per-10,000 Residents Burden",
        "Two-Panel District Tile Comparison (subplots(2, 1) + imshow)",
        "Comparing raw counts above population-normalized rates exposes how populous boroughs lead raw workload while smaller boroughs carry higher per-resident burden.",
    ),
    "05_mean_vs_median_duration.png": (
        "Median vs Mean Resolution Time by Borough",
        "Grouped Horizontal Bar Chart",
        "Contrasting median and mean on the same hour axis reveals how multi-week backlog outliers pull the arithmetic mean far above the typical ticket.",
    ),
}

PAGE_CSS = """
body { font-family: "Segoe UI", Calibri, Arial, sans-serif; background: #FFFFFF; color: #141B18; margin: 0; padding: 0; }
.wrap { max-width: 1240px; margin: 0 auto; padding: 20px 24px 44px 24px; }
.topbar { border-top: 4px solid #141B18; border-bottom: 1px solid #CBD5D0; padding: 12px 0; margin-bottom: 16px; display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px; }
.topbar h1 { margin: 0; font-size: 23px; letter-spacing: -0.3px; }
.sub { color: #4A5852; font-size: 13.5px; margin-top: 3px; }
.nav { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
.nav a { font-family: Consolas, monospace; font-size: 12.5px; font-weight: 700; padding: 6px 12px; border: 1px solid #141B18; color: #141B18; background: #FFFFFF; text-decoration: none; }
.nav a.active { background: #1B5E42; color: #FFFFFF; border-color: #1B5E42; }
.badge { font-family: Consolas, monospace; font-size: 12px; font-weight: 700; padding: 3px 8px; border: 1px solid #141B18; }
.badge-ok { background: #ECF6F1; color: #1B5E42; border-color: #9CCBB5; }
.badge-warn { background: #FFF6E5; color: #9A5B00; border-color: #E6C17A; }
.badge-crit { background: #FDF0EF; color: #B42318; border-color: #E5A9A4; }
.sec-title { font-family: Consolas, monospace; font-size: 13px; font-weight: 700; text-transform: uppercase; background: #EEF3F0; border-left: 4px solid #1B5E42; padding: 7px 10px; margin: 22px 0 12px 0; }
.cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 10px; }
.card { border: 1px solid #CBD5D0; padding: 11px 13px; background: #F8FAF9; }
.card .num { font-family: Consolas, monospace; font-size: 20px; font-weight: 700; color: #1B5E42; }
.card.red .num { color: #B42318; }
.card.blue .num { color: #184E77; }
.card .lbl { font-size: 12px; color: #4A5852; margin-top: 3px; }
.stage-flow { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 10px; margin-bottom: 14px; }
.stage-box { border: 1px solid #CBD5D0; border-top: 3px solid #184E77; padding: 10px 12px; background: #F8FAF9; font-size: 12.8px; }
table { width: 100%; border-collapse: collapse; font-size: 12.8px; margin-bottom: 14px; }
th, td { border: 1px solid #CBD5D0; padding: 6.5px 8.5px; text-align: left; vertical-align: top; }
th { background: #F2F6F4; font-weight: 700; font-size: 12px; }
.mono { font-family: Consolas, monospace; font-size: 12px; }
.charts-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(520px, 1fr)); gap: 16px; }
.chart-box { border: 1px solid #CBD5D0; padding: 12px; background: #FFFFFF; }
.chart-box img { width: 100%; height: auto; display: block; border-bottom: 1px solid #E3E9E6; padding-bottom: 8px; margin-bottom: 8px; }
.chart-meta { font-size: 12.5px; color: #26312C; line-height: 1.42; }
.plotly-box { border: 1px solid #CBD5D0; padding: 10px; background: #FFFFFF; margin-bottom: 14px; }
form.filters { border: 1px solid #CBD5D0; background: #F8FAF9; padding: 11px 13px; margin-bottom: 12px; display: flex; flex-wrap: wrap; gap: 10px; align-items: end; }
form.filters label { font-size: 12px; font-weight: 700; display: flex; flex-direction: column; gap: 3px; }
select, input, button { font-family: inherit; font-size: 13px; padding: 5px 8px; border: 1px solid #8A9991; background: #FFFFFF; }
button { background: #1B5E42; color: #FFFFFF; border-color: #1B5E42; font-weight: 700; cursor: pointer; }
button.warn-btn { background: #184E77; border-color: #184E77; }
a { color: #184E77; text-decoration: none; font-weight: 600; }
a:hover { text-decoration: underline; }
"""


def _render_nav(active_route):
    dash_cls = " class='active'" if active_route == "dashboard" else ""
    pipe_cls = " class='active'" if active_route == "pipeline" else ""
    return (
        "<nav class='nav'>"
        f"<a href='/'{dash_cls}>Interactive Dashboard (/)</a>"
        f"<a href='/pipeline'{pipe_cls}>Pipeline Web Page (/pipeline)</a>"
        "</nav>"
    )


def _validate_optional_iso_date(text, field_name):
    if text is None or text.strip() == "":
        return None
    cleaned = text.strip()
    if len(cleaned) != 10 or cleaned[4] != "-" or cleaned[7] != "-":
        raise ValueError(f"{field_name} must use YYYY-MM-DD format.")
    try:
        parsed = date.fromisoformat(cleaned)
    except ValueError:
        raise ValueError(f"{field_name} is not a valid calendar date.")
    return parsed.isoformat()


def _parse_limit_param(raw_value, default_val=30):
    if raw_value is None or raw_value.strip() == "":
        return default_val
    try:
        num = int(raw_value.strip())
    except ValueError:
        raise ValueError("limit must be a whole number between 1 and 500.")
    if num <= 0 or num > 500:
        raise ValueError("limit must be between 1 and 500.")
    return num


def _ensure_charts_on_disk(clean_df, borough_rows, equity_info, traps, charts_dir, threshold_pct):
    missing_any = False
    for fname in ALLOWED_CHART_FILES:
        if not os.path.isfile(os.path.join(charts_dir, fname)):
            missing_any = True
    if missing_any:
        daily_series = compute_daily_resampled_counts(clean_df)
        generate_all_charts(
            clean_df=clean_df,
            borough_rows=borough_rows,
            daily_series=daily_series,
            equity_info=equity_info,
            traps=traps,
            output_dir=charts_dir,
            threshold_pct=threshold_pct,
        )


def create_app(
    db_path=DEFAULT_DB_PATH,
    parquet_path=DEFAULT_PARQUET_PATH,
    charts_dir=CHARTS_DIR_DEFAULT,
    raw_csv_path=DEFAULT_RAW_CSV,
    pop_csv_path=DEFAULT_POP_CSV,
    sla_hours=48.0,
    breach_warning_pct=35.0,
    ntfy_topic="",
    log_path="",
):
    """Create the Flask web application serving both Dashboard (/) and Pipeline Web Page (/pipeline)."""
    app = Flask(__name__)
    abs_charts_dir = os.path.abspath(charts_dir)

    @app.get("/charts/<path:filename>")
    def serve_chart(filename):
        if filename not in ALLOWED_CHART_FILES:
            return "Requested chart was not found.", 404
        full_path = os.path.join(abs_charts_dir, filename)
        if not os.path.isfile(full_path):
            return "Chart image has not been generated yet.", 404
        return send_file(full_path, mimetype="image/png")

    @app.get("/request/<unique_key>")
    def request_detail(unique_key):
        conn = open_existing_database(db_path)
        try:
            record = get_service_request_by_key(conn, unique_key)
        except ValueError as error:
            return str(error), 400
        finally:
            conn.close()

        if record is None:
            return f"Service request '{unique_key}' was not found.", 404

        dur_txt = "Open / Unfinalized (NaN)"
        if record["resolution_hours"] is not None:
            dur_txt = f"{record['resolution_hours']:.2f} hours"

        sla_txt = "Pending closure (excluded from measured denominator)"
        if record["sla_breached"] == 1:
            sla_txt = "BREACHED (>= 48.0 hours)"
        elif record["sla_breached"] == 0:
            sla_txt = "WITHIN SLA (< 48.0 hours)"

        rows_html = []
        detail_pairs = [
            ("Unique Key", record["unique_key"]),
            ("Created Timestamp", record["created_date"]),
            ("Closed Timestamp", record["closed_date"] or "None (NaN)"),
            ("Agency", record["agency"]),
            ("Complaint Type", record["complaint_type"]),
            ("Normalized Descriptor", record["descriptor_norm"]),
            ("Borough (Census Lookup)", record["borough_display"]),
            ("2020 Borough Population", str(record["population_2020"] or "Unmatched (left_only)")),
            ("Incident ZIP (5-digit string)", str(record["zip5"] or "Missing")),
            ("Valid NYC Postal Range", "Yes" if record["zip_valid_nyc"] == 1 else "No"),
            ("Community Board Code", str(record["community_board_code"] or "Unspecified (NaN)")),
            ("Cleaned 10-Digit BBL Parcel", str(record["bbl_clean"] or "Missing")),
            ("Valid NYC Coordinates", "Yes" if record["coord_valid_nyc"] == 1 else "Missing / Out of Bounds"),
            ("Raw Status", record["status_raw"]),
            ("Status vs Closed-Date Conflict", "Flagged (held from finalized duration)" if record["status_date_conflict"] == 1 else "No"),
            ("Intake Channel (normalized)", record["channel_norm"]),
            ("Resolution Duration", dur_txt),
            ("48-Hour SLA Outcome", sla_txt),
        ]
        for label_txt, val_txt in detail_pairs:
            rows_html.append(
                f"<tr><th>{html.escape(str(label_txt))}</th>"
                f"<td class='mono'>{html.escape(str(val_txt))}</td></tr>"
            )

        page = (
            "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
            f"<title>311 Request #{html.escape(record['unique_key'])}</title>"
            f"<style>{PAGE_CSS}</style></head><body><div class='wrap'>"
            "<div class='topbar'><div>"
            f"<h1>311 Service Request #{html.escape(record['unique_key'])}</h1>"
            "<div class='sub'>Cleaned SQLite Record &amp; Borough Census Join View</div>"
            f"</div>{_render_nav('')}</div>"
            f"<table>{''.join(rows_html)}</table>"
            "</div></body></html>"
        )
        return page, 200

    @app.get("/pipeline")
    def pipeline_page():
        conn = open_existing_database(db_path)
        try:
            latest_run = get_latest_pipeline_run(conn)
            table_counts = get_database_table_counts(conn)
            quarantine_rows = query_quarantine_records(conn, limit=10)
            alert_rows = list_sla_alerts(conn, limit=6)
        finally:
            conn.close()

        raw_preview_html = "<p class='sub'>Raw CSV path not configured for live preview.</p>"
        steps_html = ""
        insp_cards = ""

        if os.path.isfile(raw_csv_path) and os.path.isfile(pop_csv_path):
            raw_df = load_raw_requests(raw_csv_path)
            pop_df = load_borough_population(pop_csv_path)
            insp = inspect_raw_dataset(raw_df)
            bundle = clean_service_requests(raw_df, pop_df, sla_hours=sla_hours)
            steps = bundle["cleaning_steps"]
            audit = bundle["audit"]
            sample_raw = load_raw_preview_rows(raw_csv_path, max_rows=10)

            insp_cards = (
                "<div class='cards'>"
                f"<div class='card'><div class='num'>{insp['raw_rows']:,} x {insp['column_count']}</div><div class='lbl'>Raw Messy CSV Shape</div></div>"
                f"<div class='card red'><div class='num'>{insp['missing_closed_date']:,}</div><div class='lbl'>Missing closed_date (Open)</div></div>"
                f"<div class='card red'><div class='num'>{insp['inverted_timestamps']:,}</div><div class='lbl'>Inverted Timestamps (closed&lt;open)</div></div>"
                f"<div class='card red'><div class='num'>{insp['status_date_conflicts']:,}</div><div class='lbl'>Active Status + Closed Date Conflict</div></div>"
                f"<div class='card blue'><div class='num'>{insp['complaint_collapsed_variants'] + insp['descriptor_collapsed_variants'] + insp['location_collapsed_variants']}</div><div class='lbl'>Case-Split Categories Collapsed</div></div>"
                f"<div class='card blue'><div class='num'>{insp['unparseable_community_board_rows']:,} / {insp['missing_bbl_rows']:,}</div><div class='lbl'>Unspecified Board / Missing BBL</div></div>"
                "</div>"
            )

            p_rows = []
            for rec in sample_raw.to_dict("records"):
                p_rows.append(
                    "<tr>"
                    f"<td class='mono'>{html.escape(str(rec['unique_key']))}</td>"
                    f"<td class='mono'>{html.escape(str(rec['created_date']))}</td>"
                    f"<td class='mono'>{html.escape(str(rec['closed_date'] or '(EMPTY)'))}</td>"
                    f"<td class='mono'>{html.escape(str(rec['agency']))}</td>"
                    f"<td>{html.escape(str(rec['complaint_type']))}</td>"
                    f"<td>{html.escape(str(rec['descriptor'] or '(EMPTY)'))}</td>"
                    f"<td class='mono'>{html.escape(str(rec['incident_zip'] or '(EMPTY)'))}</td>"
                    f"<td>{html.escape(str(rec['community_board']))}</td>"
                    f"<td>{html.escape(str(rec['status']))}</td>"
                    "</tr>"
                )
            raw_preview_html = (
                "<table><thead><tr><th>unique_key</th><th>created_date</th><th>closed_date</th>"
                "<th>agency</th><th>complaint_type</th><th>descriptor</th><th>incident_zip</th>"
                "<th>community_board</th><th>status</th></tr></thead>"
                f"<tbody>{''.join(p_rows)}</tbody></table>"
            )

            s_rows = []
            for st in steps:
                s_rows.append(
                    "<tr>"
                    f"<td class='mono'><b>Step {st['step']:02d}</b></td>"
                    f"<td><b>{html.escape(st['name'])}</b></td>"
                    f"<td>{html.escape(st['problem'])}</td>"
                    f"<td class='mono'>{html.escape(st['function'])}</td>"
                    f"<td>{html.escape(st['impact'])}</td>"
                    "</tr>"
                )
            steps_html = (
                f"<p class='sub'>Physical Row Reconciliation: <b>{audit['raw_rows']:,} raw = "
                f"{audit['replay_duplicate_rows']:,} replay + {audit['quarantine_rows']:,} quarantine + "
                f"{audit['clean_rows']:,} clean</b> (<code>unique_key.is_unique = {audit['unique_key_is_unique']}</code>).</p>"
                "<table><thead><tr><th>Step</th><th>Cleaning Operation</th><th>Raw Data Defect</th>"
                "<th>Vectorized Pandas Function</th><th>Verified Before -&gt; After Impact</th></tr></thead>"
                f"<tbody>{''.join(s_rows)}</tbody></table>"
            )

        db_rows = []
        for tbl_name, row_cnt in table_counts.items():
            db_rows.append(
                f"<tr><td class='mono'><b>{html.escape(tbl_name)}</b></td>"
                f"<td class='mono'>{row_cnt:,} rows</td>"
                "<td>SQLite STRICT table (isolation_level=None, PRAGMA foreign_keys = ON)</td></tr>"
            )
        db_table_html = (
            "<table><thead><tr><th>SQLite STRICT Table</th><th>Persisted Row Count</th><th>Engine Contract</th></tr></thead>"
            f"<tbody>{''.join(db_rows)}</tbody></table>"
        )

        parquet_info = "<p class='sub'>Run pipeline to generate Parquet storage stats.</p>"
        if latest_run is not None:
            c_bytes = int(latest_run["csv_bytes"])
            p_bytes = int(latest_run["parquet_bytes"])
            saved_pct = 100.0 * (1.0 - (p_bytes / c_bytes)) if c_bytes > 0 else 0.0
            parquet_info = (
                "<div class='cards' style='margin-bottom:12px'>"
                f"<div class='card blue'><div class='num'>{p_bytes / (1024*1024):.2f} MB vs {c_bytes / (1024*1024):.2f} MB</div>"
                f"<div class='lbl'>PyArrow Parquet vs Enriched CSV (-{saved_pct:.1f}% disk size)</div></div>"
                f"<div class='card'><div class='num'>{float(latest_run['parquet_read_ms']):.1f} ms vs {float(latest_run['csv_read_ms']):.1f} ms</div>"
                "<div class='lbl'>Selective Column Read vs Full CSV Parse</div></div>"
                "<div class='card'><div class='num'>parquet_query.py</div>"
                "<div class='lbl'>Standalone Column + Row Filter Script (columns= &amp; filters=)</div></div>"
                "</div>"
            )

        q_preview = []
        for q in quarantine_rows:
            q_preview.append(
                "<tr>"
                f"<td class='mono'>{html.escape(str(q['unique_key'] or 'MISSING'))}</td>"
                f"<td class='mono'>{html.escape(str(q['created_date'] or ''))}</td>"
                f"<td class='mono'>{html.escape(str(q['closed_date'] or ''))}</td>"
                f"<td class='mono'>{html.escape(str(q['agency'] or ''))}</td>"
                f"<td class='mono'><b>{html.escape(str(q['quarantine_reason']))}</b></td>"
                "</tr>"
            )
        quar_box = (
            "<table><thead><tr><th>unique_key</th><th>created_date</th><th>closed_date</th>"
            "<th>agency</th><th>quarantine_reason</th></tr></thead>"
            f"<tbody>{''.join(q_preview)}</tbody></table>"
        )

        flow_banner = (
            "<div class='stage-flow'>"
            "<div class='stage-box'><b>Stage 1: Raw Messy Source</b><br>NYC Open Data 311 CSV + 2020 US Census Borough Lookup</div>"
            "<div class='stage-box'><b>Stage 2: 15 Vectorized Fixes</b><br>Pandas string/date/regex/merge cleaning + row reconciliation</div>"
            "<div class='stage-box'><b>Stage 3: SQLite &amp; Parquet</b><br>5 STRICT relational tables + PyArrow column/row pushdown</div>"
            "<div class='stage-box'><b>Stage 4: Dashboard &amp; Alerts</b><br>Plotly + 300 DPI Matplotlib charts + Notice(ABC) / ntfy.sh</div>"
            "</div>"
        )

        page_html = (
            "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
            "<title>End-to-End Data Pipeline - NYC 311 SLA Analyzer</title>"
            f"<style>{PAGE_CSS}</style></head><body><div class='wrap'>"
            "<div class='topbar'><div>"
            "<h1>End-to-End Data Pipeline Web Page</h1>"
            "<div class='sub'>Messy Raw NYC 311 Data -&gt; 15 Vectorized Pandas Cleaning Steps -&gt; SQLite &amp; Parquet -&gt; Visual Dashboard</div>"
            f"</div>{_render_nav('pipeline')}</div>"
            f"{flow_banner}"
            "<form method='post' action='/pipeline/run' style='margin-bottom:14px'>"
            "<button type='submit'>Re-Run Full Pipeline Now</button> "
            "<a href='/' style='margin-left:12px'>Open Visual SLA Dashboard -&gt;</a>"
            "</form>"
            "<div class='sec-title'>Stage 1. Messy Raw Data Inspection &amp; Representative Dirty Rows</div>"
            f"{insp_cards}{raw_preview_html}"
            "<div class='sec-title'>Stage 2. All 15 Vectorized Pandas Data Cleaning Steps (Zero Row Loops)</div>"
            f"{steps_html}"
            "<div class='sec-title'>Stage 2B. Quarantined Records Sample (Preserved Audit Trail)</div>"
            f"{quar_box}"
            "<div class='sec-title'>Stage 3. SQLite STRICT Database Tables &amp; PyArrow Parquet Storage</div>"
            f"{parquet_info}{db_table_html}"
            "<div class='sec-title'>Stage 4. Visual Dashboard &amp; Notice Alert Handoff</div>"
            f"<p class='sub'>Recorded SLA alert deliveries in SQLite: <b>{len(alert_rows)}</b>. "
            "Proceed to the <a href='/'>Interactive Visual Dashboard (/)</a> to filter cleaned records, "
            "inspect Plotly + 300 DPI Matplotlib charts, and trigger live Notice notifications.</p>"
            "</div></body></html>"
        )
        return page_html, 200

    @app.post("/pipeline/run")
    def rerun_pipeline_from_web():
        buf = io.StringIO()
        result = run_full_pipeline(
            raw_csv_path=raw_csv_path,
            pop_csv_path=pop_csv_path,
            db_path=db_path,
            cleaned_csv_path=DEFAULT_CLEAN_CSV,
            quarantine_csv_path=DEFAULT_QUARANTINE_CSV,
            parquet_path=parquet_path,
            charts_dir=abs_charts_dir,
            sla_hours=sla_hours,
            breach_warning_pct=breach_warning_pct,
            ntfy_topic=ntfy_topic,
            log_path=log_path,
            alert_stream=buf,
            verbose=False,
        )
        audit = result["audit"]
        body = (
            "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
            f"<title>Pipeline Executed</title><style>{PAGE_CSS}</style></head>"
            "<body><div class='wrap'><div class='topbar'><div>"
            f"<h1>Pipeline Run #{result['run_id']} Completed</h1>"
            f"</div>{_render_nav('pipeline')}</div>"
            f"<p>Reconciled <b>{audit['raw_rows']:,}</b> raw rows into <b>{audit['clean_rows']:,}</b> cleaned rows "
            f"and <b>{audit['quarantine_rows']:,}</b> quarantined rows across <b>{audit['cleaning_steps_count']}</b> vectorized steps.</p>"
            "<p><a href='/pipeline'>Back to Pipeline Web Page</a> | <a href='/'>Open Interactive Dashboard</a></p>"
            "</div></body></html>"
        )
        return body, 200

    @app.post("/alerts/trigger")
    def trigger_alerts():
        conn = open_existing_database(db_path)
        try:
            latest_run = get_latest_pipeline_run(conn)
            clean_df = load_dataframe_from_sqlite(conn)
            borough_rows = compute_borough_sla_table(clean_df, sla_hours=sla_hours)
            raw_total = int(latest_run["raw_rows"]) if latest_run is not None else len(clean_df)
            quar_total = int(latest_run["quarantine_rows"]) if latest_run is not None else 0
            run_id = int(latest_run["id"]) if latest_run is not None else None

            findings = evaluate_sla_alerts(
                borough_rows=borough_rows,
                raw_rows_total=raw_total,
                quarantine_rows_total=quar_total,
                breach_warning_pct=breach_warning_pct,
            )
            deliveries = []
            if len(findings) > 0:
                evaluated_at = utc_now_iso()
                msg = build_sla_alert_message(findings, evaluated_at)
                channels = build_notice_channels(ntfy_topic=ntfy_topic, log_path=log_path)
                deliveries = dispatch_notices(channels, msg)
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
                save_sla_alert_logs(conn, run_id, entries)
        finally:
            conn.close()

        items_html = []
        for ch_name, status_txt, ack_txt, sent_iso in deliveries:
            items_html.append(
                f"<li><b>{html.escape(ch_name)}</b> [{html.escape(status_txt)}]: "
                f"{html.escape(ack_txt)} ({html.escape(format_istanbul_time(sent_iso))})</li>"
            )
        list_block = "<p>No borough exceeded the SLA threshold.</p>"
        if len(items_html) > 0:
            list_block = "<ul>" + "".join(items_html) + "</ul>"

        body = (
            "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
            f"<title>SLA Alert Evaluation</title><style>{PAGE_CSS}</style></head>"
            "<body><div class='wrap'><div class='topbar'><div>"
            f"<h1>SLA Alert Evaluation ({len(findings)} finding(s))</h1>"
            f"</div>{_render_nav('dashboard')}</div>"
            f"{list_block}</div></body></html>"
        )
        return body, 200

    @app.get("/")
    def dashboard_home():
        try:
            b_filter = request.args.get("borough", "").strip()
            a_filter = request.args.get("agency", "").strip()
            s_filter = request.args.get("status", "").strip()
            d_from = _validate_optional_iso_date(request.args.get("date_from", ""), "date_from")
            d_to = _validate_optional_iso_date(request.args.get("date_to", ""), "date_to")
            row_limit = _parse_limit_param(request.args.get("limit", ""), default_val=25)
        except ValueError as error:
            return str(error), 400

        conn = open_existing_database(db_path)
        try:
            latest_run = get_latest_pipeline_run(conn)
            choices = list_filter_choices(conn)
            clean_df = load_dataframe_from_sqlite(conn)
            filtered_rows = query_service_requests(
                conn,
                borough_norm=b_filter,
                agency_norm=a_filter,
                status_norm=s_filter,
                date_from=d_from,
                date_to=d_to,
                limit=row_limit,
            )
            matched_total = count_filtered_requests(
                conn,
                borough_norm=b_filter,
                agency_norm=a_filter,
                status_norm=s_filter,
                date_from=d_from,
                date_to=d_to,
            )
            quarantine_rows = query_quarantine_records(conn, limit=15)
            alert_rows = list_sla_alerts(conn, limit=12)
        finally:
            conn.close()

        traps = compute_trap_comparisons(clean_df)
        borough_rows = compute_borough_sla_table(clean_df, sla_hours=sla_hours)
        equity_info = compute_equity_ranking_comparison(borough_rows)
        agency_rows = compute_agency_sla_summary(clean_df, sla_hours=sla_hours, top_n=6)
        _ensure_charts_on_disk(clean_df, borough_rows, equity_info, traps, abs_charts_dir, breach_warning_pct)
        plotly_html = build_interactive_plotly_html(borough_rows, agency_rows, threshold_pct=breach_warning_pct)

        parquet_note = "Parquet file not present on disk."
        if parquet_path != "" and os.path.isfile(parquet_path):
            row_filters = None
            if b_filter != "":
                row_filters = [("borough_norm", "==", b_filter.casefold())]
            brief_df = read_dashboard_parquet(
                parquet_path,
                columns=DASHBOARD_PARQUET_COLUMNS,
                filters=row_filters,
            )
            parquet_note = (
                f"Selective PyArrow read loaded {len(brief_df):,} rows x "
                f"{len(brief_df.columns)} columns (filters={row_filters or 'all'})."
            )

        raw_cnt = int(latest_run["raw_rows"]) if latest_run is not None else len(clean_df)
        rep_cnt = int(latest_run["replay_rows"]) if latest_run is not None else 0
        quar_cnt = int(latest_run["quarantine_rows"]) if latest_run is not None else 0
        clean_cnt = int(latest_run["clean_rows"]) if latest_run is not None else len(clean_df)
        csv_kb = (int(latest_run["csv_bytes"]) / 1024.0) if latest_run is not None else 0.0
        parq_kb = (int(latest_run["parquet_bytes"]) / 1024.0) if latest_run is not None else 0.0
        csv_ms = float(latest_run["csv_read_ms"]) if latest_run is not None else 0.0
        parq_ms = float(latest_run["parquet_read_ms"]) if latest_run is not None else 0.0

        cards_html = (
            "<div class='cards'>"
            f"<div class='card'><div class='num'>{raw_cnt:,}</div><div class='lbl'>Raw NYC 311 Rows</div></div>"
            f"<div class='card'><div class='num'>{clean_cnt:,}</div><div class='lbl'>Cleaned &amp; Reconciled ({rep_cnt} replay, {quar_cnt} quarantine)</div></div>"
            f"<div class='card blue'><div class='num'>{traps.measured_rows:,} / {traps.total_clean_rows:,}</div><div class='lbl'>Measured Duration Coverage ({traps.coverage_pct:.1f}%)</div></div>"
            f"<div class='card'><div class='num'>{traps.median_hours:.2f}h vs {traps.true_mean_hours:.2f}h</div><div class='lbl'>Citywide Median vs True Mean</div></div>"
            f"<div class='card red'><div class='num'>{traps.naive_fillna_zero_mean_hours:.2f}h</div><div class='lbl'>Naive fillna(0) Mean (-{traps.fillna_zero_bias_hours:.2f}h bias)</div></div>"
            f"<div class='card blue'><div class='num'>{parq_kb:.0f} KB vs {csv_kb:.0f} KB</div><div class='lbl'>Parquet ({parq_ms:.1f} ms) vs CSV ({csv_ms:.1f} ms)</div></div>"
            "</div>"
        )

        trap_html = (
            "<table><thead><tr><th>Statistical Check</th><th>Naive / Unweighted Result</th>"
            "<th>Defensible Result</th><th>Explanation</th></tr></thead><tbody>"
            f"<tr><td><b>Missing Duration Handling</b></td><td class='mono'>fillna(0) mean = {traps.naive_fillna_zero_mean_hours:.2f} h</td>"
            f"<td class='mono'>NaN-excluded mean = {traps.true_mean_hours:.2f} h</td>"
            f"<td>{traps.missing_duration_rows:,} open/unfinalized tickets have no closure time; setting them to 0h invents instant resolutions.</td></tr>"
            f"<tr><td><b>Outlier Right-Skew</b></td><td class='mono'>Mean = {traps.true_mean_hours:.2f} h</td>"
            f"<td class='mono'>Median = {traps.median_hours:.2f} h</td>"
            f"<td>Multi-week backlog tickets pull the mean +{traps.mean_minus_median_hours:.2f}h above the typical middle ticket.</td></tr>"
            f"<tr><td><b>Citywide Mean Pooling</b></td><td class='mono'>groups.mean().mean() = {traps.unweighted_borough_mean_hours:.2f} h</td>"
            f"<td class='mono'>Pooled sum/count = {traps.true_pooled_borough_mean_hours:.2f} h</td>"
            f"<td>Averaging 5 borough means gives Staten Island equal weight to Brooklyn ({traps.pooling_gap_hours:+.2f}h difference).</td></tr>"
            f"<tr><td><b>Workload vs Resident Burden</b></td><td class='mono'>Raw Breach Leader: {html.escape(equity_info['raw_breach_leader'])}</td>"
            f"<td class='mono'>Per-10k Breach Leader: {html.escape(equity_info['per_10k_breach_leader'])}</td>"
            "<td>Population normalization per 10,000 Census residents shifts the top SLA breach burden ranking.</td></tr>"
            "</tbody></table>"
        )

        b_rows_html = []
        for row in borough_rows:
            status_badge = "<span class='badge badge-ok'>WITHIN 35%</span>"
            if row.breach_pct >= 40.0:
                status_badge = "<span class='badge badge-crit'>CRITICAL (&gt;=40%)</span>"
            elif row.breach_pct >= float(breach_warning_pct):
                status_badge = "<span class='badge badge-warn'>WARNING (&gt;=35%)</span>"
            b_rows_html.append(
                "<tr>"
                f"<td><b>{html.escape(row.borough_name)}</b></td>"
                f"<td class='mono'>{row.population_2020:,}</td>"
                f"<td class='mono'>{row.total_size:,} / {row.measured_count:,} ({row.coverage_pct:.1f}%)</td>"
                f"<td class='mono'>{row.median_hours:.2f}h / {row.mean_hours:.2f}h</td>"
                f"<td class='mono'>{html.escape(row.fraction_label)}</td>"
                f"<td class='mono'>[{row.low_bound_pct:.1f}% - {row.high_bound_pct:.1f}%]</td>"
                f"<td class='mono'>{row.calls_per_10k:.2f} / {row.breaches_per_10k:.2f}</td>"
                f"<td>{status_badge}</td>"
                "</tr>"
            )
        borough_table_html = (
            "<table><thead><tr><th>Borough</th><th>Census Pop.</th><th>Size / Count (Cov.)</th>"
            "<th>Median / Mean</th><th>48h SLA Breach (k/n)</th><th>All-Ticket Bounds</th>"
            "<th>Calls / Breaches per 10k</th><th>Alert Rule</th></tr></thead>"
            f"<tbody>{''.join(b_rows_html)}</tbody></table>"
        )

        ag_rows_html = []
        for ag in agency_rows:
            ag_rows_html.append(
                "<tr>"
                f"<td class='mono'><b>{html.escape(ag['agency'])}</b></td>"
                f"<td class='mono'>{ag['size']:,} / {ag['count']:,}</td>"
                f"<td class='mono'>{ag['median_hours']:.2f}h / {ag['mean_hours']:.2f}h</td>"
                f"<td class='mono'>{html.escape(ag['fraction_label'])}</td>"
                "</tr>"
            )
        agency_table_html = (
            "<table><thead><tr><th>Top Agency</th><th>Size / Measured Count</th>"
            "<th>Median / Mean Duration</th><th>48h SLA Breach (k/n)</th></tr></thead>"
            f"<tbody>{''.join(ag_rows_html)}</tbody></table>"
        )

        chart_cards = []
        for fname in sorted(ALLOWED_CHART_FILES.keys()):
            c_title, c_type, c_why = ALLOWED_CHART_FILES[fname]
            chart_cards.append(
                "<div class='chart-box'>"
                f"<img src='/charts/{html.escape(fname)}' alt='{html.escape(c_title)}'>"
                f"<div class='chart-meta'><b>{html.escape(c_title)}</b><br>"
                f"<span>Type: {html.escape(c_type)}</span><br>"
                f"<span>Why chosen: {html.escape(c_why)}</span></div></div>"
            )
        charts_html = f"<div class='charts-grid'>{''.join(chart_cards)}</div>"

        b_opts = ["<option value=''>All boroughs</option>"]
        for item in choices["boroughs"]:
            sel = " selected" if item == b_filter.casefold() else ""
            b_opts.append(f"<option value='{html.escape(item)}'{sel}>{html.escape(item)}</option>")

        a_opts = ["<option value=''>All agencies</option>"]
        for item in choices["agencies"]:
            sel = " selected" if item == a_filter.casefold() else ""
            a_opts.append(f"<option value='{html.escape(item)}'{sel}>{html.escape(item.upper())}</option>")

        s_opts = ["<option value=''>All statuses</option>"]
        for item in choices["statuses"]:
            sel = " selected" if item == s_filter.casefold() else ""
            s_opts.append(f"<option value='{html.escape(item)}'{sel}>{html.escape(item)}</option>")

        filter_form_html = (
            "<form class='filters' method='get' action='/'>"
            f"<label>Borough<select name='borough'>{''.join(b_opts)}</select></label>"
            f"<label>Agency<select name='agency'>{''.join(a_opts)}</select></label>"
            f"<label>Status<select name='status'>{''.join(s_opts)}</select></label>"
            f"<label>From (YYYY-MM-DD)<input type='text' name='date_from' value='{html.escape(d_from or '')}' placeholder='2026-11-12' size='11'></label>"
            f"<label>To (YYYY-MM-DD)<input type='text' name='date_to' value='{html.escape(d_to or '')}' placeholder='2026-11-26' size='11'></label>"
            f"<label>Limit<input type='number' name='limit' value='{row_limit}' min='1' max='500' style='width:68px'></label>"
            "<button type='submit'>Apply Filter</button>"
            "<a href='/' style='padding:6px 8px'>Reset</a>"
            "</form>"
        )

        rec_rows_html = []
        for rec in filtered_rows:
            dur_cell = "NaN (open)"
            if rec["resolution_hours"] is not None:
                dur_cell = f"{rec['resolution_hours']:.2f}h"
            sla_cell = "Pending"
            if rec["sla_breached"] == 1:
                sla_cell = "BREACH"
            elif rec["sla_breached"] == 0:
                sla_cell = "OK"
            ukey = str(rec["unique_key"])
            rec_rows_html.append(
                "<tr>"
                f"<td class='mono'><a href='/request/{html.escape(ukey)}'>{html.escape(ukey)}</a></td>"
                f"<td class='mono'>{html.escape(str(rec['created_date_iso']))}</td>"
                f"<td class='mono'>{html.escape(str(rec['agency']))}</td>"
                f"<td>{html.escape(str(rec['complaint_type']))}</td>"
                f"<td>{html.escape(str(rec['borough_display']))}</td>"
                f"<td class='mono'>{html.escape(str(rec['zip5'] or '-'))}</td>"
                f"<td>{html.escape(str(rec['status_raw']))}</td>"
                f"<td class='mono'>{html.escape(dur_cell)}</td>"
                f"<td class='mono'>{html.escape(sla_cell)}</td>"
                "</tr>"
            )
        records_table_html = (
            f"<p class='sub'>Matching cleaned SQLite records: <b>{matched_total:,}</b> (showing up to {row_limit}). "
            f"{html.escape(parquet_note)}</p>"
            "<table><thead><tr><th>Unique Key</th><th>Created</th><th>Agency</th><th>Complaint Type</th>"
            "<th>Borough</th><th>ZIP5</th><th>Status</th><th>Duration</th><th>48h SLA</th></tr></thead>"
            f"<tbody>{''.join(rec_rows_html)}</tbody></table>"
        )

        q_rows_html = []
        for qrec in quarantine_rows:
            q_rows_html.append(
                "<tr>"
                f"<td class='mono'>{html.escape(str(qrec['unique_key'] or 'MISSING'))}</td>"
                f"<td class='mono'>{html.escape(str(qrec['created_date'] or ''))}</td>"
                f"<td class='mono'>{html.escape(str(qrec['closed_date'] or ''))}</td>"
                f"<td class='mono'>{html.escape(str(qrec['agency'] or ''))}</td>"
                f"<td>{html.escape(str(qrec['borough'] or ''))}</td>"
                f"<td class='mono'><b>{html.escape(str(qrec['quarantine_reason']))}</b></td>"
                "</tr>"
            )
        quarantine_html = (
            "<table><thead><tr><th>Unique Key</th><th>Created Date</th><th>Closed Date</th>"
            "<th>Agency</th><th>Borough</th><th>Quarantine Reason</th></tr></thead>"
            f"<tbody>{''.join(q_rows_html)}</tbody></table>"
        )

        al_rows_html = []
        for al in alert_rows:
            al_rows_html.append(
                "<tr>"
                f"<td class='mono'>#{al['id']}</td>"
                f"<td>{html.escape(str(al['scope_name']))}</td>"
                f"<td class='mono'>{html.escape(str(al['alert_level']))}</td>"
                f"<td class='mono'>{al['metric_value']:.1f}% (&gt;={al['threshold_value']:.1f}%)</td>"
                f"<td class='mono'>{html.escape(str(al['channel']))}</td>"
                f"<td class='mono'><b>{html.escape(str(al['status']))}</b></td>"
                f"<td>{html.escape(str(al['response_text']))}</td>"
                f"<td class='mono'>{html.escape(format_istanbul_time(str(al['sent_at'])))}</td>"
                "</tr>"
            )
        alert_table_body = "<tr><td colspan='8'>No SLA alerts recorded yet.</td></tr>"
        if len(al_rows_html) > 0:
            alert_table_body = "".join(al_rows_html)
        alerts_html = (
            "<form method='post' action='/alerts/trigger' style='margin-bottom:10px'>"
            "<button class='warn-btn' type='submit'>Run SLA Alert Check Now (Notice Channels)</button>"
            "</form>"
            "<table><thead><tr><th>ID</th><th>Scope</th><th>Level</th><th>Metric</th>"
            "<th>Channel</th><th>Status</th><th>Delivery Response</th><th>Sent (Istanbul)</th></tr></thead>"
            f"<tbody>{alert_table_body}</tbody></table>"
        )

        page_html = (
            "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
            "<title>NYC 311 Service Requests &amp; Borough SLA Dashboard</title>"
            f"<style>{PAGE_CSS}</style></head><body><div class='wrap'>"
            "<div class='topbar'><div>"
            "<h1>NYC 311 Service Requests &amp; Borough SLA Equity Dashboard</h1>"
            "<div class='sub'>15 Vectorized Cleaning Steps, PyArrow Parquet Pushdown, SQLite STRICT, Plotly + 300 DPI Matplotlib &amp; Notice Alerts</div>"
            f"</div>{_render_nav('dashboard')}</div>"
            "<div class='sec-title'>1. Data Cleaning Before/After Reconciliation &amp; Parquet Storage</div>"
            f"{cards_html}"
            "<div class='sec-title'>2. Interactive Plotly SLA Explorer (Hover &amp; Zoom)</div>"
            f"<div class='plotly-box'>{plotly_html}</div>"
            "<div class='sec-title'>3. Statistical Methodology &amp; Aggregation Checks</div>"
            f"{trap_html}"
            "<div class='sec-title'>4. Borough SLA Breach Rates, Missing-Data Bounds &amp; Census Equity</div>"
            f"{borough_table_html}"
            "<div class='sec-title'>5. Top Municipal Agencies Summary</div>"
            f"{agency_table_html}"
            "<div class='sec-title'>6. 300 DPI Matplotlib Visualizations &amp; Chart Selection Rationale</div>"
            f"{charts_html}"
            "<div class='sec-title'>7. Cleaned SQLite Service Requests Explorer</div>"
            f"{filter_form_html}{records_table_html}"
            "<div class='sec-title'>8. Quarantined Records Audit Trail</div>"
            f"{quarantine_html}"
            "<div class='sec-title'>9. Actionable Notice Alert History (Console / FileLog / ntfy.sh)</div>"
            f"{alerts_html}"
            "</div></body></html>"
        )
        return page_html, 200

    return app
