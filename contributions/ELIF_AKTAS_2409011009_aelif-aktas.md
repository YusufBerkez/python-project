# Contribution - Arife Elif Aktas

- **Student ID:** 2409011009
- **GitHub:** aelif-aktas
- **Role:** SQLite STRICT database layer, PyArrow Parquet storage, standalone Parquet query script, and Notice alert channels
- **Branch:** `feature/storage-notices`

## Files I Wrote
- `src/database.py`
- `src/notices.py`
- `parquet_query.py`

## Summary of Work
- Built `src/database.py` using `sqlite3.connect(..., isolation_level=None)`, `PRAGMA foreign_keys = ON`, vectorized bulk preparation across 5 `STRICT` tables (`borough_demographics`, `service_requests`, `quarantine_records`, `pipeline_runs`, `sla_alerts`), explicit `BEGIN/COMMIT/ROLLBACK` transactions, static parameterized `?` queries, and PyArrow Parquet export (`-83.7%` smaller than CSV).
- Built standalone `parquet_query.py` reading only selected columns (`columns=[...]`) and predicate-filtered rows (`filters=[...]`) via PyArrow pushdown (`11.0x` faster and `-99.2%` less RAM than full CSV load).
- Implemented `Notice(ABC)` with `@abstractmethod send()`, `ConsoleNotice`, `FileLogNotice`, `NtfyNotice` (`HTTPS POST` to `ntfy.sh` with `timeout=10`), and polymorphic `dispatch_notices()`.
