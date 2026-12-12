# Contribution - Omer Ali Taylan

- **Student ID:** 2409111077
- **GitHub:** omeralitaylan
- **Role:** Raw 50k NYC 311 & Census datasets, boundary CSV loader, and vectorized raw data inspection
- **Branch:** `feature/data-loading-inspection`

## Files I Wrote
- `data/raw/nyc_311_raw.csv`
- `data/raw/nyc_borough_population.csv`
- `src/__init__.py`
- `src/data_loading.py`
- `src/data_inspection.py`

## Summary of Work
- Extracted the 50,000-row, 17-column chronological NYC Open Data 311 dataset (`erm2-nwe9`) and prepared the 2020 US Census 5-borough population lookup table (`nyc_borough_population.csv`).
- Built `load_raw_requests` and `load_raw_preview_rows` in `src/data_loading.py` with explicit `"string"` boundary dtypes (`unique_key`, `incident_zip`, `bbl`), `na_values` placeholder parsing, protected system path guards, and Socrata API slice fetching.
- Built `inspect_raw_dataset` in `src/data_inspection.py` using vectorized Pandas operations to quantify missing closure dates (`5,527`), inverted timestamps (`29`), active-status closure contradictions (`730`), case-split categories (`61` groups), unparseable community boards (`674`), missing BBLs (`4,350`), postal/coordinate defects, and `>240h` backlog cases.
