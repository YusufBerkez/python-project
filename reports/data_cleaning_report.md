# Data Cleaning Report: NYC 311 Service Requests & Borough SLA Analysis

## A. Dataset Information

- **Primary Dataset:** NYC Open Data 311 Service Requests from 2010 to Present (`erm2-nwe9`)
- **Source Endpoint:** `https://data.cityofnewyork.us/resource/erm2-nwe9.csv` (Socrata Open Data API)
- **Extract Window:** Contiguous chronological slice ordered by `created_date ASC, unique_key ASC` starting `2026-11-12T00:00:00` (`data/raw/nyc_311_raw.csv`, **`50,000` rows, `17` columns, `13,803,519` bytes / `13.16 MB`**)
- **Secondary Reference Table:** Official 2020 US Census population and land area for the 5 New York City boroughs (`data/raw/nyc_borough_population.csv`, `5` rows, `4` columns)
- **Why This Dataset Was Selected:** Municipal 311 intake logs capture real multi-agency field operations across NYC departments (`NYPD`, `HPD`, `DSNY`, `DOT`, `DEP`, `DOB`, `DPR`, `DHS`, and others) without any synthetic error injection. Across `50,000` raw records, manual inspection and vectorized profiling uncovered over a dozen distinct real-world defects spanning missing closure timestamps, negative inverted durations, active statuses carrying premature closure timestamps, uppercase vs title-case category splits, placeholder tokens (`N/A`, `UNKNOWN`, `Unspecified`), unparseable community board strings (`Unspecified MANHATTAN`, `0 Unspecified`), missing 10-digit tax-lot `bbl` codes, missing or out-of-state postal codes (`43130`), missing GPS coordinates, and heavy right-skew backlog durations.

### Raw Columns (`17` fields)
`unique_key`, `created_date`, `closed_date`, `agency`, `agency_name`, `complaint_type`, `descriptor`, `location_type`, `incident_zip`, `city`, `borough`, `community_board`, `bbl`, `status`, `open_data_channel_type`, `latitude`, `longitude`.

---

## B. Data Problems Identified During Raw Inspection

`src/data_inspection.py` scanned all `50,000` raw rows using vectorized Pandas operations alongside manual cross-tabulations:

| Problem Category | Raw Count | Concrete Evidence in `nyc_311_raw.csv` |
| :--- | ---: | :--- |
| **Missing `closed_date` (open tickets)** | `5,527` | Active requests (`Open`, `In Progress`, `Assigned`, `Pending`) have empty `closed_date` cells |
| **Inverted chronology (`closed_date < created_date`)** | `29` | Legacy agency rounding truncated `closed_date` seconds to `:00` (e.g. created `08:44:18`, closed `08:44:00`, yielding `-0.005` hours) |
| **Status vs `closed_date` logical contradiction** | `730` | Tickets still marked `Open`, `In Progress`, `Assigned`, `Pending`, or `Unspecified` carry a non-empty `closed_date` |
| **Zero-second instant closures (`0.0` hours)** | `776` | Administrative auto-closed entries where `created_date == closed_date` |
| **Case variants splitting identical categories** | `61` groups | `complaint_type` drops from `162` to `149` (`-13`, e.g. `'HEAT/HOT WATER'` vs `'Heat/Hot Water'`); `descriptor` drops from `625` to `578` (`-47`, e.g. `'COOKING GAS'` vs `'Cooking Gas'`); `location_type` drops from `91` to `90` (`-1`) |
| **Placeholder tokens (`N/A`, `UNKNOWN`, `Unspecified`)** | `3,801`+ | `733` `'N/A'` in `descriptor`, `3,034` `'UNKNOWN'` in `open_data_channel_type`, `34` `'Unspecified'` in `borough` |
| **Unconvertible `community_board` strings** | `674` | Strings such as `'Unspecified MANHATTAN'` (`214`), `'Unspecified BROOKLYN'` (`167`), and `'0 Unspecified'` (`34`) carry no valid district code (plus `153` non-residential Joint Interest Area park codes `>= 26`) |
| **Missing 10-digit `bbl` tax parcel IDs** | `4,350` | Street/intersection calls lack a tax parcel BBL; without string typing, Pandas coerces the remaining 10-digit BBLs into `float64` (`1021690009.0`) |
| **Missing or out-of-NYC `incident_zip`** | `480` | `479` blank postal codes plus `1` out-of-state postal code (`'43130'`, outside NYC's `10000`-`11697` range) |
| **Missing `location_type`, `city`, or GPS coordinates** | `3,252` / `2,454` / `630` | Blank location metadata and `630` rows missing `latitude`/`longitude` |
| **Extreme right-skew backlog durations (`> 240` hours)** | `2,765` | Verified multi-week field work orders exceeding 10 days |
| **Exact replay duplicates & missing `unique_key`** | `0` / `0` | Checked programmatically via `duplicated()` and `isna()`; verified as `0` in this primary-key Socrata extract (tested on synthetic defective batches in `tests/test_nyc311_sla.py`) |

---

## C. 15 Vectorized Pandas Data Cleaning Steps (Zero Row Loops)

Every cleaning operation in `src/data_loading.py` and `src/data_cleaning.py` uses vectorized Pandas Series and DataFrame methods without row-level `for` loops (`iterrows` or `itertuples`):

1. **Step 01 - Boundary String Typing & NA Token Vocabulary (`pd.read_csv(dtype=..., na_values=...)`):**  
   Reads `unique_key`, `incident_zip`, and `bbl` as `"string"` at the file boundary (preventing `'00083'` -> `83` and `'1021690009'` -> `1021690009.0`) and recognizes `'N/A'`, `'NA'`, `'NULL'`, and dash tokens (`733` descriptor and `3,252` location entries) immediately on load.
2. **Step 02 - Full-Row Replay Deduplication (`raw_df.duplicated()`):**  
   Separates exact re-exported rows via `raw_df.loc[~replay_mask].copy()` (`0` replays in this slice) without removing distinct tickets that share an identical duration.
3. **Step 03 - Missing & Conflicting Ticket Key Gate (`isna()`, `duplicated(keep=False)`):**  
   Flags blank identifiers or conflicting revisions sharing one `unique_key` for quarantine rather than arbitrarily dropping one version with `drop_duplicates(subset=["unique_key"])`.
4. **Step 04 - Non-Guessing Timestamp Coercion (`pd.to_datetime(..., errors="coerce")`):**  
   Converts `created_date` and `closed_date` to timestamps, turning impossible calendar strings into `NaT` for quarantine review instead of guessing nearby dates.
5. **Step 05 - Inverted Chronology Quarantine (`closed_dt < created_dt`):**  
   Routes all **`29` negative-duration rows** into `quarantine_df` (`data/processed/nyc_311_quarantine.csv` and SQLite `quarantine_records`) with `quarantine_reason = 'inverted_timestamps'`.
6. **Step 06 - Physical Row Reconciliation & Grain Uniqueness (`is_unique`):**  
   Verifies **`50,000 raw = 0 replay + 29 quarantine + 49,971 clean`** and `clean["unique_key"].is_unique == True` on every run.
7. **Step 07 - Non-Destructive Category Case-Folding (`.str.strip().str.casefold()`):**  
   Preserves original raw columns while creating normalized `*_norm` columns, collapsing **`61` split category groups** (`-13` in `complaint_type`, `-47` in `descriptor`, `-1` in `location_type`).
8. **Step 08 - Intake Channel Placeholder Consolidation (`.fillna("unknown").str.casefold()`):**  
   Standardizes `ONLINE`, `PHONE`, `MOBILE`, and `OTHER` channels and isolates `3,032` `'UNKNOWN'` channel rows cleanly.
9. **Step 09 - City & Neighborhood Alias Standardization (`Series.replace(CITY_ALIAS_MAP)`):**  
   Folds case and maps NYC postal aliases (`'ny'`, `'nyc'`, `'bklyn'`, `'kings'`, `'richmond'`) vectorially while tagging `2,453` blank city cells as `'unspecified'`.
10. **Step 10 - 5-Digit Postal Code Regex Extraction & NYC Range Check (`.str.extract(r"^(\d{5})")`):**  
    Strips `ZIP+4` suffixes, keeps string leading zeros, and validates NYC's `10000`..`11697` range (`49,491` valid NYC ZIPs; `480` missing or out-of-NYC including `'43130'`).
11. **Step 11 - 10-Digit BBL Tax Parcel Cleaning & Borough-Prefix Verification (`.str.replace(r"\.0$")` + `.map()`):**  
    Strips trailing float `.0` suffixes, extracts 10-digit BBLs (`^[1-5]\d{9}$`), and verifies that the leading BBL borough digit (`1..5`) matches `borough_norm` (`45,624` verified BBLs; `4,347` missing/unmatched).
12. **Step 12 - Community Board Regex Parsing (`'Unspecified'` Kept as `NaN`, Never `0`):**  
    Extracts 2-digit district codes via `.str.extract(r"^(\d{2})\s+([A-Za-z ]+)$")`. The `674` unconvertible labels (`'Unspecified MANHATTAN'`, `'0 Unspecified'`) have no valid district number and are kept as `NaN` rather than coerced to `0`, while `153` Joint Interest Area park boards (`>= 26`) are tagged via `is_park_community_board`.
13. **Step 13 - Coordinate Numeric Coercion & NYC Bounding-Box Check (`pd.to_numeric`):**  
    Converts `latitude`/`longitude` and checks `40.47 <= lat <= 40.92` and `-74.26 <= lon <= -73.70` (`49,341` valid in-box coordinates; `630` missing).
14. **Step 14 - Active Status Conflict Hold & Non-Zero Missing Duration Policy (`np.nan` vs `0.0h`):**  
    Withholds premature `closed_date` values on **`729` surviving non-Closed tickets** (`clean.loc[status_conflict_mask, "resolution_hours"] = np.nan`), leaves the `5,527` open tickets as `NaN` (**never `fillna(0)`**), and flags `776` `0.0`-hour administrative auto-closes (`is_instant_close`) separately from `2,765` verified `> 240`-hour backlog cases (`is_extreme_outlier`).
15. **Step 15 - Validated Many-to-One Census Population Merge (`merge(..., validate="many_to_one", indicator=True)`):**  
    Joins 2020 US Census populations onto `borough_norm`, raising `pd.errors.MergeError` if lookup keys ever duplicate, matching **`49,937` tickets (`both`)** and retaining **`34` `'Unspecified'` borough tickets as `left_only`**.

---

## D. Before & After Comparison (`50,000` Rows)

| Audit Metric | Before Cleaning (Raw) | After Cleaning | Notes |
| :--- | ---: | ---: | :--- |
| **Total physical rows** | `50,000` | `49,971` | `0` replay + `29` quarantined = `50,000` (`100%` reconciled) |
| **Quarantined inverted timestamps (`closed < created`)** | `29` | `0` | Preserved in `quarantine_records` (`inverted_timestamps`) |
| **Unique `complaint_type` / `descriptor` / `location_type`** | `162` / `625` / `91` | `149` / `578` / `90` | `61` uppercase/title-case duplicate categories merged |
| **Active status vs `closed_date` contradictions** | `730` | `0` | `729` surviving active rows held as `NaN` duration (`status_date_conflict=1`) |
| **Finalized measured durations (`count`)** | Unverified | `43,715` | `87.5%` coverage; `6,256` open/unfinalized rows kept as `NaN` |
| **Valid NYC 5-digit postal codes (`10000`-`11697`)** | Unchecked | `49,491` | `479` blank + `1` Ohio `'43130'` flagged (`zip_valid_nyc=0`) |
| **Parsed community boards vs unconvertible strings** | Mixed text | `49,297` / `674` `NaN` | `'Unspecified MANHATTAN'` & `'0 Unspecified'` kept `NaN`; `153` park boards tagged |
| **Verified 10-digit BBL parcels & NYC GPS coords** | Unchecked | `45,624` / `49,341` | Leading BBL borough digit & NYC lat/lon box verified |
| **Census lookup matches (`both` / `left_only`)** | Unlinked | `49,937` / `34` | `34` `'Unspecified'` borough tickets preserved as `left_only` |
| **Storage size & selective query speed (CSV vs Parquet)** | `13.80 MB` raw | `24.39 MB` CSV vs `3.98 MB` Parquet | **`-83.7%` smaller**; `parquet_query.py` reads Bronx breaches **`11.0x` faster** using **`-99.2%` less RAM** |

---

## E. Nuances & Methodology Decisions

1. **When to Fill With `0` vs When to Keep `NaN`:**  
   In complete daily intake tables (`unstack(fill_value=0)` and `resample("D").size()`), an absent borough-day cell means **zero requests arrived** during a monitored day, so `0` is factual. By contrast, in `resolution_hours`, an open ticket (`6,256` unfinalized rows) has **an unobserved duration**, not a `0.0`-hour duration. True finalized mean duration is **`58.85` hours** (median **`11.54` hours**), whereas `fillna(0)` falsely reports **`51.49` hours** (a **`-7.36` hour downward bias**). Meanwhile, the `776` closed rows where `closed_date == created_date` are genuine `0.0`-hour observations and remain in `count`.
2. **Handling Unconvertible Codes vs Verified Extreme Values:**  
   Unconvertible strings like `'Unspecified MANHATTAN'` in `community_board` (`674` rows) have no numeric conversion and become `NaN` rather than fake district `0`. Conversely, the `2,765` work orders exceeding `240` hours are real multi-week housing/infrastructure repairs; keeping them while comparing **`median` (`11.54h`)** against **`mean` (`58.85h`)** tells both the typical citizen wait and total agency backlog burden.
3. **Pooled Mean vs Unweighted Average of Borough Means (`groups.mean().mean()`):**  
   Averaging the 5 borough means gives `Staten Island` (`1,282` measured calls) equal weight to `Brooklyn` (`14,390` measured calls) and yields **`56.64` hours**, whereas the true pooled mean (`sum / count`) across all `43,704` named-borough finalized calls is **`58.84` hours** (`+2.20` hours higher).
4. **Workload Count vs Population-Normalized Story:**  
   `Brooklyn` leads raw 48-hour SLA breaches (`5,357` calls, highest total field workload), but dividing by 2020 Census population per `10,000` residents shifts the highest per-capita SLA breach burden to **`Manhattan` (`21.42` per 10k, `39.5%` breach rate)** and **`Bronx` (`20.56` per 10k)** ahead of `Brooklyn` (`19.58` per 10k).
