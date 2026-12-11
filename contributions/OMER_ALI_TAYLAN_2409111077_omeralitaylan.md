# Contribution - Omer Ali Taylan

- **Student ID:** 2409111077
- **GitHub:** omeralitaylan
- **Role:** Raw NYC 311 & Census datasets, boundary CSV loader, and raw data inspection
- **Branch:** `feature/data-loading-inspection`

## Files I Wrote
- `data/raw/nyc_311_raw.csv`
- `data/raw/nyc_borough_population.csv`
- `src/__init__.py`
- `src/data_loading.py`
- `src/data_inspection.py`

## Summary of Work
- Extracted the 30,000-row chronological NYC Open Data 311 dataset (`erm2-nwe9`) and prepared the 2020 US Census 5-borough population lookup table (`nyc_borough_population.csv`).
- Built `load_raw_requests` in `src/data_loading.py` with explicit `"string"` boundary dtypes (preserving `unique_key` and leading-zero `incident_zip` values), custom `na_values` token parsing (`N/A`, `NULL`, dash markers), protected system path validation, and an optional Socrata API slice downloader.
- Built `inspect_raw_dataset` in `src/data_inspection.py` to scan and quantify missing closure dates (`3,650`), inverted timestamps (`26`), status-vs-closure contradictions (`499`), casefold category splits (`59` groups across `complaint_type`, `descriptor`, and `location_type`), missing/out-of-NYC postal codes, and `>240h` backlog durations.
