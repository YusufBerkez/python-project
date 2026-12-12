"""15-step vectorized Pandas cleaning, reconciliation, and Census lookup merge for NYC 311 data."""

import numpy as np
import pandas as pd

from src.data_inspection import count_casefold_reduction

BBL_PREFIX_TO_BOROUGH = {
    "1": "manhattan",
    "2": "bronx",
    "3": "brooklyn",
    "4": "queens",
    "5": "staten island",
}

CITY_ALIAS_MAP = {
    "ny": "new york",
    "nyc": "new york",
    "new york city": "new york",
    "manhattan": "new york",
    "bklyn": "brooklyn",
    "kings": "brooklyn",
    "richmond": "staten island",
}


def validate_sla_hours(sla_hours):
    """Check that SLA threshold hours is a positive number."""
    if isinstance(sla_hours, bool) or not isinstance(sla_hours, (int, float)):
        raise ValueError("sla_hours must be a positive number.")
    if sla_hours <= 0:
        raise ValueError("sla_hours must be greater than zero.")
    return float(sla_hours)


def clean_service_requests(raw_df, pop_df, sla_hours=48.0):
    """Apply 15 vectorized Pandas cleaning steps with zero row loops and full row reconciliation."""
    threshold = validate_sla_hours(sla_hours)
    raw_total = int(len(raw_df))

    # Step 1 (Boundary load verification): Count NA placeholder tokens recognized at read boundary.
    na_descriptor_count = int(raw_df["descriptor"].isna().sum())
    na_location_count = int(raw_df["location_type"].isna().sum())

    # Step 2: Remove exact full-row replay exports via vectorized duplicated().
    replay_mask = raw_df.duplicated()
    replay_df = raw_df.loc[replay_mask].copy()
    once = raw_df.loc[~replay_mask].copy()
    replay_count = int(replay_mask.sum())

    # Step 3: Check missing or conflicting duplicate unique_key values.
    once.loc[:, "unique_key"] = once["unique_key"].str.strip()
    missing_id_mask = once["unique_key"].isna() | (once["unique_key"] == "")
    valid_key_mask = ~missing_id_mask
    dup_key_mask = pd.Series(False, index=once.index)
    dup_key_mask.loc[valid_key_mask] = once.loc[valid_key_mask, "unique_key"].duplicated(keep=False)

    # Step 4: Parse timestamps with errors='coerce' so impossible dates become NaT (never guessed).
    created_dt = pd.to_datetime(once["created_date"], errors="coerce")
    closed_dt = pd.to_datetime(once["closed_date"], errors="coerce")
    bad_created_mask = created_dt.isna()
    bad_closed_mask = once["closed_date"].notna() & closed_dt.isna()

    # Step 5: Quarantine negative elapsed durations where closed_date precedes created_date.
    inverted_time_mask = created_dt.notna() & closed_dt.notna() & (closed_dt < created_dt)

    once["quarantine_reason"] = ""
    once.loc[inverted_time_mask, "quarantine_reason"] = "inverted_timestamps"
    once.loc[bad_closed_mask, "quarantine_reason"] = "invalid_closed_date"
    once.loc[bad_created_mask, "quarantine_reason"] = "invalid_created_date"
    once.loc[dup_key_mask, "quarantine_reason"] = "duplicate_key_conflict"
    once.loc[missing_id_mask, "quarantine_reason"] = "missing_unique_key"

    quarantine_mask = once["quarantine_reason"] != ""
    quarantine_cols = [
        "unique_key",
        "created_date",
        "closed_date",
        "agency",
        "complaint_type",
        "borough",
        "incident_zip",
        "status",
        "quarantine_reason",
    ]
    quarantine_df = once.loc[quarantine_mask, quarantine_cols].copy()
    clean = once.loc[~quarantine_mask].drop(columns=["quarantine_reason"]).copy()

    # Step 6: Assert physical row reconciliation and one-ticket grain uniqueness.
    quarantine_count = int(len(quarantine_df))
    clean_count = int(len(clean))
    if clean_count + replay_count + quarantine_count != raw_total:
        raise AssertionError("Row reconciliation failed during cleaning.")
    if not bool(clean["unique_key"].is_unique):
        raise AssertionError("Cleaned unique_key column is not unique.")

    clean["created_dt"] = pd.to_datetime(clean["created_date"], errors="coerce")
    clean["closed_dt"] = pd.to_datetime(clean["closed_date"], errors="coerce")

    # Step 7: Preserve raw text columns and build stripped + casefolded normalized category columns.
    clean["agency_norm"] = clean["agency"].fillna("unknown").str.strip().str.casefold()
    clean["complaint_norm"] = clean["complaint_type"].fillna("unspecified").str.strip().str.casefold()
    clean["descriptor_norm"] = clean["descriptor"].fillna("unspecified").str.strip().str.casefold()
    clean["location_norm"] = clean["location_type"].fillna("unspecified").str.strip().str.casefold()

    borough_norm = clean["borough"].fillna("unspecified").str.strip().str.casefold()
    clean["borough_norm"] = borough_norm.where(borough_norm != "", "unspecified")

    status_norm = clean["status"].fillna("unspecified").str.strip().str.casefold()
    clean["status_norm"] = status_norm.where(status_norm != "", "unspecified")

    # Step 8: Standardize intake channel tokens and isolate 'UNKNOWN' / blank channels.
    channel_norm = clean["open_data_channel_type"].fillna("unknown").str.strip().str.casefold()
    clean["channel_norm"] = channel_norm.where(channel_norm != "", "unknown")
    unknown_channel_count = int((clean["channel_norm"] == "unknown").sum())

    # Step 9: Normalize city/neighborhood names and map NYC postal aliases via vectorized replace().
    city_folded = clean["city"].fillna("unspecified").str.strip().str.casefold()
    city_folded = city_folded.where(city_folded != "", "unspecified")
    clean["city_norm"] = city_folded.replace(CITY_ALIAS_MAP)
    missing_city_count = int((clean["city_norm"] == "unspecified").sum())

    # Step 10: Extract 5-digit string postal codes via regex and validate NYC range (10000..11697).
    clean["zip5"] = clean["incident_zip"].str.strip().str.extract(r"^(\d{5})", expand=False)
    clean["zip_valid_nyc"] = (
        clean["zip5"].notna() & (clean["zip5"] >= "10000") & (clean["zip5"] <= "11697")
    )

    # Step 11: Strip float '.0' suffixes from 10-digit BBL tax parcel IDs and verify borough prefix.
    bbl_stripped = clean["bbl"].str.strip().str.replace(r"\.0$", "", regex=True)
    clean["bbl_clean"] = bbl_stripped.str.extract(r"^([1-5]\d{9})$", expand=False)
    bbl_expected_borough = clean["bbl_clean"].str.slice(0, 1).map(BBL_PREFIX_TO_BOROUGH)
    clean["bbl_valid"] = clean["bbl_clean"].notna() & (
        (clean["borough_norm"] == "unspecified") | (bbl_expected_borough == clean["borough_norm"])
    )

    # Step 12: Parse 2-digit community board codes; keep 'Unspecified MANHATTAN' / '0 Unspecified' as NaN.
    cb_parts = clean["community_board"].str.strip().str.extract(r"^(\d{2})\s+([A-Za-z ]+)$")
    cb_num = pd.to_numeric(cb_parts[0], errors="coerce")
    clean["community_board_code"] = cb_parts[0].where(cb_num.notna() & (cb_num > 0), pd.NA)
    clean["is_park_community_board"] = cb_num.notna() & (cb_num >= 26)
    unparsed_cb_count = int(clean["community_board_code"].isna().sum())

    # Step 13: Convert coordinates with pd.to_numeric and validate NYC geographic bounding box.
    clean["latitude_num"] = pd.to_numeric(clean["latitude"], errors="coerce")
    clean["longitude_num"] = pd.to_numeric(clean["longitude"], errors="coerce")
    clean["coord_valid_nyc"] = (
        clean["latitude_num"].notna()
        & clean["longitude_num"].notna()
        & (clean["latitude_num"] >= 40.47)
        & (clean["latitude_num"] <= 40.92)
        & (clean["longitude_num"] >= -74.26)
        & (clean["longitude_num"] <= -73.70)
    )

    # Step 14: Convert elapsed seconds to hours without fillna(0); withhold non-Closed status conflicts
    # and tag 0-second administrative closes + >240h verified backlog outliers separately.
    raw_hours = (clean["closed_dt"] - clean["created_dt"]).dt.total_seconds() / 3600.0
    status_conflict_mask = (clean["status_norm"] != "closed") & clean["closed_dt"].notna()
    clean["status_date_conflict"] = status_conflict_mask

    clean["resolution_hours"] = raw_hours
    clean.loc[status_conflict_mask, "resolution_hours"] = np.nan

    clean["is_instant_close"] = clean["resolution_hours"].notna() & (clean["resolution_hours"] == 0.0)
    clean["is_extreme_outlier"] = clean["resolution_hours"].notna() & (clean["resolution_hours"] > 240.0)

    clean["sla_breached"] = pd.Series(pd.NA, index=clean.index, dtype="boolean")
    measured_mask = clean["resolution_hours"].notna()
    clean.loc[measured_mask, "sla_breached"] = clean.loc[measured_mask, "resolution_hours"].ge(threshold)

    clean["created_date_iso"] = clean["created_dt"].dt.strftime("%Y-%m-%d")
    clean["created_hour"] = clean["created_dt"].dt.hour.astype("int64")

    # Step 15: Validated many-to-one left merge with official 2020 US Census 5-borough population lookup.
    lookup_cols = ["borough_norm", "borough_name", "population_2020", "land_area_sq_mi"]
    merged = clean.merge(
        pop_df[lookup_cols],
        on="borough_norm",
        how="left",
        validate="many_to_one",
        indicator="_borough_merge",
    )
    merged["borough_merge_status"] = merged["_borough_merge"].astype("string")
    merged = merged.drop(columns=["_borough_merge"])

    comp_raw, comp_norm, comp_collapsed = count_casefold_reduction(raw_df["complaint_type"])
    desc_raw, desc_norm, desc_collapsed = count_casefold_reduction(raw_df["descriptor"])
    loc_raw, loc_norm, loc_collapsed = count_casefold_reduction(raw_df["location_type"])

    reason_counts = quarantine_df["quarantine_reason"].value_counts().to_dict()
    matched_boroughs = int((merged["borough_merge_status"] == "both").sum())
    unmatched_boroughs = int((merged["borough_merge_status"] == "left_only").sum())
    measured_count = int(merged["resolution_hours"].count())
    missing_duration_count = int(merged["resolution_hours"].isna().sum())
    instant_count = int(merged["is_instant_close"].sum())
    outlier_count = int(merged["is_extreme_outlier"].sum())
    valid_zip_count = int(merged["zip_valid_nyc"].sum())
    invalid_zip_count = int((~merged["zip_valid_nyc"]).sum())
    valid_bbl_count = int(merged["bbl_valid"].sum())
    missing_or_bad_bbl_count = int((~merged["bbl_valid"]).sum())
    valid_coord_count = int(merged["coord_valid_nyc"].sum())
    invalid_coord_count = int((~merged["coord_valid_nyc"]).sum())
    park_cb_count = int(merged["is_park_community_board"].sum())

    cleaning_steps = [
        {
            "step": 1,
            "name": "Boundary String Types & NA Vocabulary",
            "function": "pd.read_csv(dtype='string', na_values=[...])",
            "problem": "Leading-zero ZIPs, 10-digit BBLs, and literal 'N/A' tokens corrupt if inferred automatically.",
            "impact": f"Preserved {raw_total:,} string IDs/ZIPs/BBLs; recognized {na_descriptor_count:,} descriptor and {na_location_count:,} location NA tokens.",
        },
        {
            "step": 2,
            "name": "Full-Row Replay Deduplication",
            "function": "raw_df.duplicated() + .loc[~replay_mask].copy()",
            "problem": "Incremental Socrata exports can repeat identical rows and inflate ticket counts.",
            "impact": f"Checked {raw_total:,} rows; isolated {replay_count:,} exact replay rows.",
        },
        {
            "step": 3,
            "name": "Missing & Conflicting Ticket Key Gate",
            "function": "isna() + duplicated(keep=False)",
            "problem": "Blank keys or two conflicting revisions sharing one unique_key break one-ticket grain.",
            "impact": f"Verified {int(missing_id_mask.sum()):,} missing keys and {int(dup_key_mask.sum()):,} key conflicts.",
        },
        {
            "step": 4,
            "name": "Non-Guessing Timestamp Coercion",
            "function": "pd.to_datetime(..., errors='coerce')",
            "problem": "Malformed calendar strings crash parsers and must never be guessed into nearby dates.",
            "impact": f"Parsed created/closed timestamps; flagged {int(bad_created_mask.sum() + bad_closed_mask.sum()):,} unparseable dates as NaT.",
        },
        {
            "step": 5,
            "name": "Inverted Chronology Quarantine",
            "function": "closed_dt < created_dt -> quarantine_df",
            "problem": "Legacy second-truncation produced negative elapsed durations (closed before created).",
            "impact": f"Quarantined {int(inverted_time_mask.sum()):,} inverted-timestamp rows with full audit fields.",
        },
        {
            "step": 6,
            "name": "Physical Row Reconciliation & Uniqueness",
            "function": "clean + replay + quarantine == raw & is_unique",
            "problem": "Chained filters can silently drop or duplicate rows across cleaning branches.",
            "impact": f"Reconciled {raw_total:,} = {replay_count:,} + {quarantine_count:,} + {clean_count:,} (is_unique=True).",
        },
        {
            "step": 7,
            "name": "Non-Destructive Category Case-Folding",
            "function": ".str.strip().str.casefold()",
            "problem": "Mixed uppercase and title-case labels split identical categories in groupby().",
            "impact": f"Collapsed {comp_collapsed} complaint_type ({comp_raw}->{comp_norm}), {desc_collapsed} descriptor ({desc_raw}->{desc_norm}), and {loc_collapsed} location_type variants.",
        },
        {
            "step": 8,
            "name": "Intake Channel Placeholder Consolidation",
            "function": ".fillna('unknown').str.strip().str.casefold()",
            "problem": "'UNKNOWN' and blank intake channel labels obscure digital vs phone submission shares.",
            "impact": f"Standardized channel_norm and isolated {unknown_channel_count:,} unknown-channel requests.",
        },
        {
            "step": 9,
            "name": "City & Neighborhood Alias Standardization",
            "function": ".str.casefold() + Series.replace(CITY_ALIAS_MAP)",
            "problem": "Postal city spellings and blank city cells fragment neighborhood-level filtering.",
            "impact": f"Normalized city_norm across {int(merged['city_norm'].nunique())} distinct localities ({missing_city_count:,} unspecified).",
        },
        {
            "step": 10,
            "name": "5-Digit Postal Regex & NYC Range Check",
            "function": ".str.extract(r'^(\\d{5})') & range 10000..11697",
            "problem": "ZIP+4 suffixes, missing ZIPs, and out-of-state codes (e.g. '43130') pollute postal joins.",
            "impact": f"Validated {valid_zip_count:,} NYC postal codes; flagged {invalid_zip_count:,} missing or out-of-NYC entries.",
        },
        {
            "step": 11,
            "name": "10-Digit BBL Parcel & Borough-Prefix Validation",
            "function": ".str.replace(r'\\.0$') + .str.extract(r'^([1-5]\\d{9})$')",
            "problem": "Float '.0' suffixes and mismatched leading borough digits corrupt tax-lot references.",
            "impact": f"Verified {valid_bbl_count:,} consistent 10-digit BBLs; flagged {missing_or_bad_bbl_count:,} missing/mismatched parcels.",
        },
        {
            "step": 12,
            "name": "Community Board Code Extraction (Unconvertible Units -> NaN)",
            "function": ".str.extract(r'^(\\d{2})\\s+([A-Za-z ]+)$')",
            "problem": "Entries like 'Unspecified MANHATTAN' or '0 Unspecified' carry no valid district number.",
            "impact": f"Kept {unparsed_cb_count:,} unspecifed board codes as NaN (never 0); tagged {park_cb_count:,} park JIA boards (>=26).",
        },
        {
            "step": 13,
            "name": "Coordinate Coercion & NYC Bounding-Box Check",
            "function": "pd.to_numeric(..., errors='coerce') & NYC lat/lon bounds",
            "problem": "Missing or out-of-bounds GPS coordinates distort spatial reporting.",
            "impact": f"Verified {valid_coord_count:,} in-bounds NYC coordinates; flagged {invalid_coord_count:,} missing/out-of-box rows.",
        },
        {
            "step": 14,
            "name": "Status-Timestamp Conflict Hold & Non-Zero Missing Duration",
            "function": ".loc[status_conflict_mask, 'resolution_hours'] = np.nan",
            "problem": "Active tickets carrying interim closed_date values and open tickets would skew mean if set to 0.",
            "impact": f"Held {int(status_conflict_mask.sum()):,} active-status conflicts + open tickets as NaN ({missing_duration_count:,} total NaN; {instant_count:,} 0.0h closes; {outlier_count:,} >240h outliers kept).",
        },
        {
            "step": 15,
            "name": "Validated Many-to-One Census Population Merge",
            "function": "merge(..., how='left', validate='many_to_one', indicator=True)",
            "problem": "Raw counts over-represent populous boroughs while 'Unspecified' boroughs lack a lookup match.",
            "impact": f"Linked {matched_boroughs:,} tickets ('both') to 2020 Census populations and retained {unmatched_boroughs:,} 'left_only' tickets.",
        },
    ]

    audit = {
        "raw_rows": raw_total,
        "replay_duplicate_rows": replay_count,
        "quarantine_rows": quarantine_count,
        "clean_rows": clean_count,
        "reconciled": (clean_count + replay_count + quarantine_count == raw_total),
        "unique_key_is_unique": bool(merged["unique_key"].is_unique),
        "quarantine_by_reason": reason_counts,
        "status_date_conflicts_held": int(status_conflict_mask.sum()),
        "measured_duration_rows": measured_count,
        "missing_duration_rows": missing_duration_count,
        "instant_zero_hour_rows": instant_count,
        "extreme_outlier_over_240h_rows": outlier_count,
        "valid_nyc_zip_rows": valid_zip_count,
        "invalid_or_missing_zip_rows": invalid_zip_count,
        "valid_bbl_rows": valid_bbl_count,
        "invalid_or_missing_bbl_rows": missing_or_bad_bbl_count,
        "unparsed_community_board_rows": unparsed_cb_count,
        "park_community_board_rows": park_cb_count,
        "valid_coord_rows": valid_coord_count,
        "invalid_or_missing_coord_rows": invalid_coord_count,
        "unknown_channel_rows": unknown_channel_count,
        "matched_borough_rows": matched_boroughs,
        "unmatched_left_only_borough_rows": unmatched_boroughs,
        "complaint_variants_collapsed": comp_collapsed,
        "descriptor_variants_collapsed": desc_collapsed,
        "location_variants_collapsed": loc_collapsed,
        "sla_hours_threshold": threshold,
        "cleaning_steps_count": len(cleaning_steps),
    }

    return {
        "clean_df": merged,
        "quarantine_df": quarantine_df,
        "replay_df": replay_df,
        "audit": audit,
        "cleaning_steps": cleaning_steps,
    }
