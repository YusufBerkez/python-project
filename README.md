# NYC 311 Service Requests & Borough SLA Equity Analyzer

End-to-end municipal 311 data cleaning (`15` vectorized Pandas steps), SQLite `STRICT` + PyArrow Parquet storage, standalone Parquet column/row pushdown reader, Plotly + `300 DPI` Matplotlib visualizations, `Notice(ABC)` alert notifications, and Flask Web Dashboard (including a dedicated `/pipeline` web page) built for COE203 Project 4.

## 1. Project Overview

Municipal 311 open-data logs contain real multi-agency citizen complaints across 14+ NYC departments, but raw exports cannot be analyzed directly: `5,527` active tickets have empty `closed_date` cells, `29` rows have negative inverted timestamps (`closed_date < created_date`), `730` open/in-progress tickets carry premature closure dates, `61` category groups split due to mixed letter case (`'HEAT/HOT WATER'` vs `'Heat/Hot Water'`), `674` `community_board` strings contain unconvertible `'Unspecified'` labels, `4,350` street calls lack 10-digit `bbl` parcel codes, and large-population boroughs dominate raw ticket totals.

This application integrates all course components into one reproducible system:
- **15 Vectorized Pandas Cleaning Steps (Zero Row Loops):** Boundary string typing (`unique_key`, `incident_zip`, `bbl`), `na_values` placeholder parsing, replay check, missing/conflicting key gate, `pd.to_datetime(..., errors="coerce")`, inverted-timestamp quarantine, `.str.strip().str.casefold()`, regex extraction for ZIP/BBL/Community Board, NYC coordinate bounding-box check, non-zero missing duration policy (no `fillna(0)`), `many_to_one` Census left-merge (`indicator=True`), and `50,000 = 0 + 29 + 49,971` row reconciliation.
- **Persistent SQLite `STRICT` Database + PyArrow Parquet:** `sqlite3.connect(..., isolation_level=None)` with `PRAGMA foreign_keys = ON`, explicit `BEGIN/COMMIT/ROLLBACK` transactions, parameterized `?` queries, `to_parquet(..., index=False)` (`-83.7%` smaller than CSV), and standalone **`parquet_query.py`** loading only selected `columns=[...]` and filtered rows `filters=[...]` (`11.0x` faster, `-99.2%` RAM).
- **Interactive Plotly + 300 DPI Matplotlib Visualizations:** Interactive hover/zoom Plotly dashboard charts paired with 5 publication-grade `300 DPI` Matplotlib figures (`barh` with `(k/n)` denominators and `[low%-high%]` bounds, `resample('D')` line trend, `hexbin` density with colorbar, 2-panel raw workload vs per-10,000 resident equity map, and `median` vs `mean` outlier skew).
- **Flask Web Dashboard (`/`) & Dedicated Pipeline Web Page (`/pipeline`):** Browser interface presenting messy raw sample rows, all 15 cleaning steps, live SQLite table counts, interactive filtering, charts, and `Notice(ABC)` (`ConsoleNotice`, `FileLogNotice`, `NtfyNotice` / `ntfy.sh`) alert triggers.

## 2. Dataset Information

- **Source:** NYC Open Data - 311 Service Requests from 2010 to Present (`https://data.cityofnewyork.us/resource/erm2-nwe9.csv`)
- **Included Raw Extract (`data/raw/nyc_311_raw.csv`):** `50,000` contiguous rows (`13.16 MB`, `17` columns, starting `2026-11-12T00:00:00`)
- **Lookup Table (`data/raw/nyc_borough_population.csv`):** Official 2020 US Census population and land area for the 5 NYC boroughs (`Bronx`, `Brooklyn`, `Manhattan`, `Queens`, `Staten Island`)
- **Detailed Cleaning Report:** See [`reports/data_cleaning_report.md`](reports/data_cleaning_report.md).

## 3. Repository Structure

```text
python-project/
|-- contributions/
|   |-- OMER_ALI_TAYLAN_2409111077_omeralitaylan.md
|   |-- ZEHRA_NUR_AK_2409111031_zehranurak.md
|   |-- ELIF_AKTAS_2409011009_aelif-aktas.md
|   |-- SAMET_OZTURK_2409111036_Nosvemos.md
|   +-- YUSUF_BERKE_ZENGIN_2409111002_YusufBerkez.md
|-- data/
|   +-- raw/
|       |-- nyc_311_raw.csv                 # Raw 50,000-row x 17-col NYC 311 extract (13.16 MB)
|       +-- nyc_borough_population.csv      # 2020 US Census 5-borough lookup table
|-- reports/
|   +-- data_cleaning_report.md             # 15-step vectorized data cleaning report
|-- src/
|   |-- __init__.py
|   |-- data_loading.py                     # String boundary CSV loader, path guard, Socrata fetcher
|   |-- data_inspection.py                  # Vectorized raw anomaly scanner
|   |-- data_cleaning.py                    # 15 vectorized Pandas cleaning steps & reconciliation
|   |-- database.py                         # SQLite STRICT schema/queries + PyArrow Parquet I/O
|   |-- notices.py                          # Abstract Notice(ABC) + Console, FileLog, NtfyNotice
|   |-- data_analysis.py                    # Vectorized SLA metrics, trap proofs, bounds, alert rules
|   |-- visualization.py                    # Interactive Plotly HTML + 5x 300 DPI Matplotlib charts
|   |-- pipeline.py                         # End-to-end automated pipeline
|   |-- web.py                              # Flask Dashboard (/) and Pipeline Web Page (/pipeline)
|   +-- cli.py                              # argparse CLI subcommands and error handling
|-- tests/
|   +-- test_nyc311_sla.py                  # Automated unittest suite (14 tests)
|-- parquet_query.py                        # Standalone Parquet column + row pushdown query script
|-- main.py                                 # Application entry point
|-- requirements.txt
|-- .gitignore
+-- README.md
```

Running `python main.py pipeline` deterministically builds the runtime artifacts (listed in `.gitignore` to keep the repository clean):
- `data/processed/nyc_311_cleaned.csv` (`24.39 MB`) and `data/processed/nyc_311_quarantine.csv`
- `data/final/nyc_311_cleaned.parquet` (`3.98 MB`, `-83.7%` smaller than CSV)
- `data/nyc_311.db` (`5` `STRICT` SQLite tables)
- `outputs/charts/01_...png` through `05_...png` (`300 DPI` Matplotlib charts)

## 4. Setup & How to Run

Requires Python 3.10+.

```bash
pip install -r requirements.txt
python main.py --help
```

### Step 1 - Inspect Raw Messy Dataset
```bash
python main.py inspect
```

### Step 2 - Run the End-to-End Automated Pipeline
```bash
python main.py pipeline
```
Optional file log and live `ntfy.sh` mobile push notifications:
```bash
python main.py pipeline --log-file alerts.log --ntfy-topic your-private-topic
```

### Step 3 - Query Parquet Columns & Rows in the Standalone Script
```bash
python parquet_query.py --borough bronx --status closed --only-breached --head 5
```

### Step 4 - View Stored SQLite & Statistical Status Summary
```bash
python main.py status
```

### Step 5 - Launch the Flask Web Dashboard & Pipeline Web Page
```bash
python main.py web --port 5000
```
- `http://127.0.0.1:5000/` - **Interactive SLA Dashboard** (Before/After cards, interactive Plotly hover/zoom charts, statistical trap proofs, 5x 300 DPI Matplotlib charts with rationales, multi-filter SQLite explorer, quarantine table, and live alert triggers)
- `http://127.0.0.1:5000/pipeline` - **End-to-End Pipeline Web Page** (messy raw sample rows, all 15 vectorized Pandas cleaning steps, live SQLite `STRICT` table row counts, Parquet benchmark, and one-click pipeline re-run)
- `http://127.0.0.1:5000/request/<unique_key>` - Individual request & Census join view (`200 OK`, or `404 Not Found`)

### Step 6 - Run Automated Tests
```bash
python -m unittest discover -s tests -v
```

## 5. Contributors

- **Omer Ali Taylan** (`2409111077`, `@omeralitaylan`) - Raw 50k NYC 311 & Census datasets, boundary loader (`src/data_loading.py`), and vectorized raw inspection (`src/data_inspection.py`)
- **Zehra Nur Ak** (`2409111031`, `@zehranurak`) - 15-step vectorized Pandas cleaning (`src/data_cleaning.py`) and [`reports/data_cleaning_report.md`](reports/data_cleaning_report.md)
- **Arife Elif Aktas** (`2409011009`, `@aelif-aktas`) - SQLite `STRICT` + Parquet storage (`src/database.py`), standalone `parquet_query.py`, and abstract `Notice` channels (`src/notices.py`)
- **Samet Ozturk** (`2409111036`, `@Nosvemos`) - Vectorized SLA statistical analysis (`src/data_analysis.py`), Plotly + 300 DPI Matplotlib visualizations (`src/visualization.py`), and `tests/test_nyc311_sla.py`
- **Yusuf Berke Zengin** (`2409111002`, `@YusufBerkez`) - Automated pipeline (`src/pipeline.py`), Flask Dashboard & `/pipeline` web page (`src/web.py`), `argparse` CLI (`src/cli.py`, `main.py`), and `README.md`
