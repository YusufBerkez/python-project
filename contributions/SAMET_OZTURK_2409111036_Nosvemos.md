# Contribution - Samet Ozturk

- **Student ID:** 2409111036
- **GitHub:** Nosvemos
- **Role:** Vectorized SLA statistical analysis, Plotly + 300 DPI Matplotlib visualizations, and unit test suite
- **Branch:** `feature/analysis-charts-tests`

## Files I Wrote
- `src/data_analysis.py`
- `src/visualization.py`
- `tests/test_nyc311_sla.py`

## Summary of Work
- Built vectorized Pandas aggregations in `src/data_analysis.py` computing `size` vs `count` coverage, `median` vs `mean` skew, empirical proofs against `fillna(0)` and unweighted `groups.mean().mean()`, 48-hour SLA breach `% (k/n)` rates, `[low% - high%]` missing-data bounds, per-10,000 Census resident equity rankings, `unstack`/`melt` tables, and SLA alert rules.
- Built `src/visualization.py` combining interactive Plotly hover/zoom figures (`build_interactive_plotly_html`) with 5 `300 DPI` Matplotlib charts (`barh`, `resample('D')`, `hexbin` with colorbar, 2-panel `imshow` equity map, and `median` vs `mean`).
- Authored `tests/test_nyc311_sla.py` verifying all 15 cleaning steps, `MergeError` validation, statistical traps, standalone `parquet_query.py` column+row pushdown, SQLite `STRICT` persistence, `Notice` channels, Flask `/` + `/pipeline` routes, and CLI error handling.
