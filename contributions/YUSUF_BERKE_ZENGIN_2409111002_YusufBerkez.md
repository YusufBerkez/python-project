# Contribution - Yusuf Berke Zengin

- **Student ID:** 2409111002
- **GitHub:** YusufBerkez
- **Role:** Automated pipeline, Flask Dashboard & `/pipeline` web page, argparse CLI, and repository coordination
- **Branch:** `feature/pipeline-dashboard-cli`

## Files I Wrote
- `.gitignore`
- `requirements.txt`
- `main.py`
- `src/pipeline.py`
- `src/web.py`
- `src/cli.py`
- `README.md`

## Summary of Work
- Implemented `run_full_pipeline` in `src/pipeline.py` connecting raw CSV loading, vectorized inspection, 15-step cleaning, CSV/Parquet export, SQLite persistence, chart generation, and `Notice` alert evaluation.
- Built the Flask web application in `src/web.py` serving both the interactive visual dashboard (`GET /` with Plotly + 300 DPI Matplotlib charts, trap proofs, and multi-filter SQLite explorer) and the dedicated end-to-end Pipeline Web Page (`GET /pipeline` showing messy raw rows, all 15 cleaning steps, live SQLite table counts, and Parquet stats) with `html.escape` and HTTP `200`/`400`/`404` handling.
- Built the `argparse` CLI (`src/cli.py`, `main.py`), authored `README.md`, and coordinated pull request merges and live dashboard/`ntfy` verification.
