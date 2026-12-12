"""Unit and integration tests for 15-step vectorized cleaning, Parquet row+col pushdown, SQLite, Plotly/Matplotlib, /pipeline web page, and CLI."""

import io
import os
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd
import requests

import parquet_query
from src.cli import main as cli_main
from src.data_analysis import (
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
    REQUIRED_RAW_COLUMNS,
    ensure_not_same_file,
    load_borough_population,
    load_raw_requests,
    validate_file_path,
)
from src.database import (
    export_csv_and_parquet,
    get_database_table_counts,
    get_service_request_by_key,
    open_database,
    persist_cleaned_dataset,
    query_quarantine_records,
    query_service_requests,
    read_dashboard_parquet,
)
from src.notices import (
    ConsoleNotice,
    FileLogNotice,
    Notice,
    NtfyNotice,
    dispatch_notices,
)
from src.pipeline import run_full_pipeline
from src.visualization import build_interactive_plotly_html, generate_all_charts
from src.web import create_app


def make_sample_pop_df():
    return pd.DataFrame(
        {
            "borough_norm": ["brooklyn", "bronx", "manhattan", "queens", "staten island"],
            "borough_name": ["Brooklyn", "Bronx", "Manhattan", "Queens", "Staten Island"],
            "population_2020": [2736074, 1472654, 1694251, 2405464, 495747],
            "land_area_sq_mi": [69.38, 42.10, 22.66, 108.72, 57.52],
        }
    )


def make_raw_row(
    unique_key="007",
    created_date="2026-11-12T08:00:00.000",
    closed_date="2026-11-12T20:00:00.000",
    agency="HPD",
    agency_name="Department of Housing Preservation and Development",
    complaint_type="HEAT/HOT WATER",
    descriptor="APARTMENT ONLY",
    location_type="RESIDENTIAL BUILDING",
    incident_zip="00083",
    city="NEW YORK",
    borough="MANHATTAN",
    community_board="07 MANHATTAN",
    bbl="1012340001",
    status="Closed",
    channel="ONLINE",
    latitude="40.7812",
    longitude="-73.9665",
):
    return {
        "unique_key": unique_key,
        "created_date": created_date,
        "closed_date": closed_date,
        "agency": agency,
        "agency_name": agency_name,
        "complaint_type": complaint_type,
        "descriptor": descriptor,
        "location_type": location_type,
        "incident_zip": incident_zip,
        "city": city,
        "borough": borough,
        "community_board": community_board,
        "bbl": bbl,
        "status": status,
        "open_data_channel_type": channel,
        "latitude": latitude,
        "longitude": longitude,
    }


class TestLoadingAndPathGuards(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.base = self.temp_dir.name

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_boundary_loader_preserves_leading_zeros_bbl_and_na_tokens(self):
        csv_path = os.path.join(self.base, "sample.csv")
        rows = [
            make_raw_row(unique_key="007", incident_zip="00083", bbl="1021690009", descriptor="N/A", location_type="\u2014"),
            make_raw_row(unique_key="008", incident_zip="10001", bbl="", closed_date="", status="Open"),
        ]
        pd.DataFrame(rows, columns=REQUIRED_RAW_COLUMNS).to_csv(csv_path, index=False)

        loaded = load_raw_requests(csv_path)
        self.assertEqual(len(loaded), 2)
        self.assertEqual(loaded.loc[0, "unique_key"], "007")
        self.assertEqual(loaded.loc[0, "incident_zip"], "00083")
        self.assertEqual(loaded.loc[0, "bbl"], "1021690009")
        self.assertTrue(bool(pd.isna(loaded.loc[0, "descriptor"])))
        self.assertTrue(bool(pd.isna(loaded.loc[0, "location_type"])))
        self.assertTrue(bool(pd.isna(loaded.loc[1, "closed_date"])))

    def test_protected_system_path_and_raw_overwrite_refused(self):
        with self.assertRaises(ValueError):
            validate_file_path(r"C:\Windows\System32\forbidden.db", ".db", must_exist=False)
        with self.assertRaises(ValueError):
            validate_file_path("/etc/forbidden.csv", ".csv", must_exist=False)

        raw_file = os.path.join(self.base, "raw.csv")
        with self.assertRaises(ValueError):
            ensure_not_same_file(raw_file, raw_file, "raw dataset")


class TestFifteenStepVectorizedCleaning(unittest.TestCase):
    def test_fifteen_steps_reconciliation_casefold_bbl_cb_and_coords(self):
        pop_df = make_sample_pop_df()
        r1 = make_raw_row(
            unique_key="001",
            complaint_type=" HEAT/HOT WATER ",
            incident_zip="10001-4321",
            bbl="1012340001.0",
            community_board="05 MANHATTAN",
            city="NYC",
        )
        r1_replay = dict(r1)
        r_no_id = make_raw_row(unique_key="", borough="BROOKLYN")
        r_inverted = make_raw_row(
            unique_key="002",
            created_date="2026-11-12T10:00:25.000",
            closed_date="2026-11-12T10:00:00.000",
        )
        r_bad_date = make_raw_row(unique_key="003", created_date="2026-04-31T09:00:00")
        r_case = make_raw_row(
            unique_key="004",
            complaint_type="Heat/Hot Water",
            borough="BROOKLYN",
            bbl="3050650072",
            community_board="Unspecified BROOKLYN",
        )
        r_unspec = make_raw_row(
            unique_key="005",
            borough="Unspecified",
            incident_zip="43130",
            community_board="0 Unspecified",
            latitude="12.0000",
            longitude="-50.0000",
        )

        raw_df = pd.DataFrame(
            [r1, r1_replay, r_no_id, r_inverted, r_bad_date, r_case, r_unspec],
            columns=REQUIRED_RAW_COLUMNS,
        )
        insp = inspect_raw_dataset(raw_df)
        self.assertEqual(insp["exact_duplicate_rows"], 1)
        self.assertEqual(insp["inverted_timestamps"], 1)

        bundle = clean_service_requests(raw_df, pop_df, sla_hours=48.0)
        audit = bundle["audit"]
        clean_df = bundle["clean_df"]
        steps = bundle["cleaning_steps"]

        self.assertEqual(len(steps), 15)
        self.assertEqual(audit["cleaning_steps_count"], 15)
        self.assertEqual(audit["raw_rows"], 7)
        self.assertEqual(audit["replay_duplicate_rows"], 1)
        self.assertEqual(audit["quarantine_rows"], 3)
        self.assertEqual(audit["clean_rows"], 3)
        self.assertTrue(audit["reconciled"])
        self.assertTrue(audit["unique_key_is_unique"])

        self.assertEqual(clean_df["complaint_norm"].nunique(), 1)
        row_001 = clean_df.loc[clean_df["unique_key"] == "001"].iloc[0]
        self.assertEqual(row_001["zip5"], "10001")
        self.assertEqual(row_001["bbl_clean"], "1012340001")
        self.assertTrue(bool(row_001["bbl_valid"]))
        self.assertEqual(row_001["community_board_code"], "05")
        self.assertEqual(row_001["city_norm"], "new york")

        row_004 = clean_df.loc[clean_df["unique_key"] == "004"].iloc[0]
        self.assertTrue(bool(pd.isna(row_004["community_board_code"])))

        row_005 = clean_df.loc[clean_df["unique_key"] == "005"].iloc[0]
        self.assertEqual(row_005["borough_merge_status"], "left_only")
        self.assertFalse(bool(row_005["zip_valid_nyc"]))
        self.assertFalse(bool(row_005["coord_valid_nyc"]))

    def test_duplicate_lookup_key_raises_merge_error(self):
        pop_df = make_sample_pop_df()
        doubled_pop = pd.concat([pop_df, pop_df.iloc[[0]]], ignore_index=True)
        raw_df = pd.DataFrame([make_raw_row(unique_key="100")], columns=REQUIRED_RAW_COLUMNS)
        with self.assertRaises(pd.errors.MergeError):
            clean_service_requests(raw_df, doubled_pop)

    def test_missing_durations_not_filled_with_zero_and_status_conflict_held(self):
        pop_df = make_sample_pop_df()
        rows = [
            make_raw_row("201", "2026-11-12T00:00:00", "2026-11-12T00:00:00", status="Closed"),
            make_raw_row("202", "2026-11-12T00:00:00", pd.NA, status="Open"),
            make_raw_row("203", "2026-11-12T00:00:00", "2026-11-12T05:00:00", status="In Progress"),
        ]
        raw_df = pd.DataFrame(rows, columns=REQUIRED_RAW_COLUMNS)
        clean_df = clean_service_requests(raw_df, pop_df)["clean_df"]

        r201 = clean_df.loc[clean_df["unique_key"] == "201"].iloc[0]
        r202 = clean_df.loc[clean_df["unique_key"] == "202"].iloc[0]
        r203 = clean_df.loc[clean_df["unique_key"] == "203"].iloc[0]
        self.assertEqual(float(r201["resolution_hours"]), 0.0)
        self.assertTrue(bool(pd.isna(r202["resolution_hours"])))
        self.assertTrue(bool(r203["status_date_conflict"]))
        self.assertTrue(bool(pd.isna(r203["resolution_hours"])))


class TestVectorizedStatisticalAnalysis(unittest.TestCase):
    def setUp(self):
        pop_df = pd.DataFrame(
            {
                "borough_norm": ["bronx", "brooklyn"],
                "borough_name": ["Bronx", "Brooklyn"],
                "population_2020": [100000, 400000],
                "land_area_sq_mi": [42.0, 69.0],
            }
        )
        rows = [
            make_raw_row("B1", "2026-11-12T00:00:00", "2026-11-14T12:00:00", borough="BRONX", bbl="2012340001"),
            make_raw_row("B2", "2026-11-12T00:00:00", "2026-11-17T00:00:00", borough="BRONX", bbl="2012340002"),
            make_raw_row("B3", "2026-11-12T00:00:00", "2026-11-12T10:00:00", borough="BRONX", bbl="2012340003"),
            make_raw_row("B4", "2026-11-14T00:00:00", pd.NA, borough="BRONX", bbl="2012340004", status="Open"),
            make_raw_row("K1", "2026-11-12T00:00:00", "2026-11-14T02:00:00", borough="BROOKLYN", bbl="3012340001"),
            make_raw_row("K2", "2026-11-12T00:00:00", "2026-11-14T02:00:00", borough="BROOKLYN", bbl="3012340002"),
            make_raw_row("K3", "2026-11-12T00:00:00", "2026-11-14T02:00:00", borough="BROOKLYN", bbl="3012340003"),
            make_raw_row("K4", "2026-11-12T00:00:00", "2026-11-12T10:00:00", borough="BROOKLYN", bbl="3012340004"),
            make_raw_row("K5", "2026-11-12T00:00:00", "2026-11-12T10:00:00", borough="BROOKLYN", bbl="3012340005"),
            make_raw_row("K6", "2026-11-14T00:00:00", "2026-11-14T10:00:00", borough="BROOKLYN", bbl="3012340006"),
        ]
        raw_df = pd.DataFrame(rows, columns=REQUIRED_RAW_COLUMNS)
        self.clean_df = clean_service_requests(raw_df, pop_df)["clean_df"]

    def test_trap_comparisons_and_pooled_vs_unweighted_mean(self):
        traps = compute_trap_comparisons(self.clean_df)
        self.assertEqual(traps.total_clean_rows, 10)
        self.assertEqual(traps.measured_rows, 9)
        self.assertEqual(traps.missing_duration_rows, 1)
        self.assertGreater(traps.true_mean_hours, traps.naive_fillna_zero_mean_hours)
        self.assertNotEqual(
            round(traps.true_pooled_borough_mean_hours, 3),
            round(traps.unweighted_borough_mean_hours, 3),
        )

    def test_missing_data_bounds_and_equity_ranking_reversal(self):
        b_rows = compute_borough_sla_table(self.clean_df, sla_hours=48.0, min_sample=1)
        equity = compute_equity_ranking_comparison(b_rows)
        self.assertEqual(equity["raw_breach_leader"], "Brooklyn")
        self.assertEqual(equity["per_10k_breach_leader"], "Bronx")
        self.assertTrue(equity["ranking_reverses"])

        bronx = b_rows[0]
        self.assertAlmostEqual(bronx.low_bound_pct, 50.0)
        self.assertAlmostEqual(bronx.high_bound_pct, 75.0)

        findings = evaluate_sla_alerts(b_rows, raw_rows_total=10, quarantine_rows_total=0, breach_warning_pct=35.0)
        self.assertEqual(len(findings), 2)
        self.assertEqual(findings[0].scope_name, "Bronx")

    def test_daily_resample_preserves_zero_event_calendar_day_and_reshape(self):
        daily = compute_daily_resampled_counts(self.clean_df)
        counts = []
        for val in daily.values:
            counts.append(int(val))
        self.assertEqual(counts, [8, 0, 2])

        wide, long_df = compute_daily_borough_tables(self.clean_df)
        self.assertEqual(int(wide.shape[0]), 2)
        self.assertEqual(int(len(long_df)), 4)


class TestStorageStandaloneParquetPlotlyWebAndCLI(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.base = self.temp_dir.name
        self.raw_csv = os.path.join(self.base, "raw_311.csv")
        self.pop_csv = os.path.join(self.base, "pop.csv")
        self.clean_csv = os.path.join(self.base, "processed", "clean.csv")
        self.quar_csv = os.path.join(self.base, "processed", "quar.csv")
        self.parquet_path = os.path.join(self.base, "final", "clean.parquet")
        self.db_path = os.path.join(self.base, "test_311.db")
        self.charts_dir = os.path.join(self.base, "charts")

        make_sample_pop_df().to_csv(self.pop_csv, index=False)
        rows = [
            make_raw_row("007", "2026-11-12T08:00:00", "2026-11-15T12:00:00", borough="MANHATTAN", incident_zip="00083"),
            make_raw_row("008", "2026-11-12T09:00:00", "2026-11-12T15:00:00", borough="BROOKLYN", incident_zip="11201", bbl="3012340001"),
            make_raw_row("009", "2026-11-13T11:00:00", pd.NA, borough="MANHATTAN", status="Open"),
            make_raw_row("010", "2026-11-13T14:00:20", "2026-11-13T14:00:00", borough="BRONX"),
        ]
        pd.DataFrame(rows, columns=REQUIRED_RAW_COLUMNS).to_csv(self.raw_csv, index=False)

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_standalone_parquet_query_script_loads_selected_columns_and_filtered_rows(self):
        raw_df = load_raw_requests(self.raw_csv)
        pop_df = load_borough_population(self.pop_csv)
        bundle = clean_service_requests(raw_df, pop_df)

        export_csv_and_parquet(
            clean_df=bundle["clean_df"],
            quarantine_df=bundle["quarantine_df"],
            raw_source_path=self.raw_csv,
            cleaned_csv_path=self.clean_csv,
            quarantine_csv_path=self.quar_csv,
            parquet_path=self.parquet_path,
        )

        # Query only Manhattan + closed + SLA breached rows and only 3 columns!
        res = parquet_query.query_parquet_subset(
            parquet_path=self.parquet_path,
            columns=["unique_key", "borough_norm", "resolution_hours"],
            borough="manhattan",
            status="closed",
            only_breached=True,
        )
        self.assertEqual(res["matched_rows"], 1)
        self.assertEqual(res["loaded_columns"], 3)
        self.assertEqual(str(res["dataframe"].iloc[0]["unique_key"]), "007")

        exit_code = parquet_query.main(
            [
                "--parquet",
                self.parquet_path,
                "--csv",
                self.clean_csv,
                "--borough",
                "manhattan",
                "--only-breached",
            ]
        )
        self.assertEqual(exit_code, 0)

    def test_vectorized_sqlite_persistence_and_table_counts(self):
        raw_df = load_raw_requests(self.raw_csv)
        pop_df = load_borough_population(self.pop_csv)
        bundle = clean_service_requests(raw_df, pop_df)
        stats = export_csv_and_parquet(
            bundle["clean_df"],
            bundle["quarantine_df"],
            self.raw_csv,
            self.clean_csv,
            self.quar_csv,
            self.parquet_path,
        )

        conn = open_database(self.db_path)
        try:
            run_id = persist_cleaned_dataset(
                conn,
                pop_df,
                bundle["clean_df"],
                bundle["quarantine_df"],
                bundle["audit"],
                stats,
            )
            self.assertEqual(run_id, 1)
            tbl_counts = get_database_table_counts(conn)
            self.assertEqual(tbl_counts["borough_demographics"], 5)
            self.assertEqual(tbl_counts["service_requests"], 3)
            self.assertEqual(tbl_counts["quarantine_records"], 1)

            manhattan_rows = query_service_requests(conn, borough_norm="manhattan")
            self.assertEqual(len(manhattan_rows), 2)
            detail = get_service_request_by_key(conn, "007")
            self.assertIsNotNone(detail)
            self.assertEqual(detail["borough_display"], "Manhattan")
            quar_rows = query_quarantine_records(conn)
            self.assertEqual(len(quar_rows), 1)
        finally:
            conn.close()

    def test_notice_abc_polymorphism_and_ntfy_failure_honesty(self):
        with self.assertRaises(TypeError):
            Notice()

        buf = io.StringIO()
        log_file = os.path.join(self.base, "alerts.log")
        channels = [
            ConsoleNotice(stream=buf),
            FileLogNotice(log_file),
            NtfyNotice(topic="test-sla-topic"),
        ]
        with patch("src.notices.requests.post", side_effect=requests.exceptions.ConnectionError("offline")):
            outcomes = dispatch_notices(channels, "Borough SLA breach test")

        self.assertEqual(outcomes[0][1], "SENT")
        self.assertEqual(outcomes[1][1], "SENT")
        self.assertEqual(outcomes[2][0], "ntfy")
        self.assertEqual(outcomes[2][1], "FAILED")

    def test_matplotlib_and_plotly_visualizations(self):
        raw_df = load_raw_requests(self.raw_csv)
        pop_df = load_borough_population(self.pop_csv)
        clean_df = clean_service_requests(raw_df, pop_df)["clean_df"]
        traps = compute_trap_comparisons(clean_df)
        b_rows = compute_borough_sla_table(clean_df, min_sample=1)
        eq = compute_equity_ranking_comparison(b_rows)
        daily = compute_daily_resampled_counts(clean_df)

        charts = generate_all_charts(clean_df, b_rows, daily, eq, traps, output_dir=self.charts_dir)
        self.assertEqual(len(charts), 5)
        for item in charts:
            self.assertTrue(os.path.isfile(item["path"]))
            self.assertGreater(os.path.getsize(item["path"]), 10000)

        plotly_html = build_interactive_plotly_html(b_rows, [{"agency": "HPD", "median_hours": 10.0, "mean_hours": 40.0}])
        self.assertIn("plotly", plotly_html.lower())

    def test_flask_dashboard_and_pipeline_web_page_routes(self):
        buf = io.StringIO()
        run_full_pipeline(
            raw_csv_path=self.raw_csv,
            pop_csv_path=self.pop_csv,
            db_path=self.db_path,
            cleaned_csv_path=self.clean_csv,
            quarantine_csv_path=self.quar_csv,
            parquet_path=self.parquet_path,
            charts_dir=self.charts_dir,
            alert_stream=buf,
            verbose=False,
        )
        app = create_app(
            db_path=self.db_path,
            parquet_path=self.parquet_path,
            charts_dir=self.charts_dir,
            raw_csv_path=self.raw_csv,
            pop_csv_path=self.pop_csv,
        )
        client = app.test_client()

        res_home = client.get("/")
        self.assertEqual(res_home.status_code, 200)
        home_txt = res_home.get_data(as_text=True)
        self.assertIn("NYC 311 Service Requests", home_txt)
        self.assertIn("/pipeline", home_txt)

        res_pipe = client.get("/pipeline")
        self.assertEqual(res_pipe.status_code, 200)
        pipe_txt = res_pipe.get_data(as_text=True)
        self.assertIn("End-to-End Data Pipeline Web Page", pipe_txt)
        self.assertIn("Step 15", pipe_txt)

        res_filtered = client.get("/?borough=manhattan&limit=5")
        self.assertEqual(res_filtered.status_code, 200)
        self.assertEqual(client.get("/?date_from=2026-99-99").status_code, 400)
        self.assertEqual(client.get("/?limit=-4").status_code, 400)
        self.assertEqual(client.get("/request/007").status_code, 200)
        self.assertEqual(client.get("/request/999999").status_code, 404)

        res_chart = client.get("/charts/01_borough_sla_breach_rates.png")
        self.assertEqual(res_chart.status_code, 200)
        res_chart.close()
        self.assertEqual(client.get("/charts/unknown.png").status_code, 404)
        self.assertEqual(client.post("/alerts/trigger").status_code, 200)

    def test_cli_invalid_inputs_return_clean_exit_code(self):
        self.assertEqual(cli_main(["--raw-csv", os.path.join(self.base, "nope.csv"), "inspect"]), 1)
        self.assertEqual(cli_main(["--db", r"C:\Windows\System32\blocked.db", "status"]), 1)


if __name__ == "__main__":
    unittest.main()
