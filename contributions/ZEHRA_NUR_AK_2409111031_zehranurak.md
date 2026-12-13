# Contribution - Zehra Nur Ak

- **Student ID:** 2409111031
- **GitHub:** zehranurak
- **Role:** 15-step vectorized Pandas data cleaning, Census lookup merge, row reconciliation, and cleaning report
- **Branch:** `feature/cleaning-report`

## Files I Wrote
- `src/data_cleaning.py`
- `reports/data_cleaning_report.md`

## Summary of Work
- Implemented 15 vectorized Pandas cleaning steps (zero row loops) in `src/data_cleaning.py`: replay deduplication, key uniqueness checks, non-guessing `pd.to_datetime(..., errors="coerce")`, inverted-chronology quarantine, physical row reconciliation (`50,000 = 0 + 29 + 49,971`), `.str.strip().str.casefold()` category consolidation, city alias mapping, regex extraction for 5-digit ZIPs, 10-digit BBLs, and 2-digit Community Boards, NYC GPS bounding-box validation, non-zero missing duration policy (no `fillna(0)`), and `many_to_one` Census left-merge (`indicator=True`).
- Authored `reports/data_cleaning_report.md` detailing raw anomalies, vectorized Pandas functions, Before/After tables, and statistical nuances (`0` count fill vs `NaN` duration preservation).
