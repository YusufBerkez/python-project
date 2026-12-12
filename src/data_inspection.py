"""Vectorized Pandas inspection of raw NYC 311 records prior to cleaning."""

import pandas as pd


def count_casefold_reduction(series):
    """Return raw unique count, normalized unique count, and collapsed variant count."""
    non_null = series.dropna()
    trimmed = non_null.str.strip()
    non_empty = trimmed.loc[trimmed != ""]
    raw_unique = int(non_empty.nunique())
    norm_unique = int(non_empty.str.casefold().nunique())
    return raw_unique, norm_unique, raw_unique - norm_unique


def inspect_raw_dataset(raw_df):
    """Scan a raw 17-column NYC 311 DataFrame using vectorized Pandas checks."""
    total_rows = int(len(raw_df))
    col_count = int(len(raw_df.columns))

    exact_duplicates = int(raw_df.duplicated().sum())

    key_series = raw_df["unique_key"]
    missing_id_mask = key_series.isna() | (key_series.str.strip() == "")
    missing_unique_key = int(missing_id_mask.sum())
    valid_keys = key_series.loc[~missing_id_mask].str.strip()
    duplicate_key_rows = int(valid_keys.duplicated(keep=False).sum())

    created_raw = raw_df["created_date"]
    closed_raw = raw_df["closed_date"]
    missing_created = int(created_raw.isna().sum())
    missing_closed = int(closed_raw.isna().sum())

    created_dt = pd.to_datetime(created_raw, errors="coerce")
    closed_dt = pd.to_datetime(closed_raw, errors="coerce")
    unparseable_created = int((created_raw.notna() & created_dt.isna()).sum())
    unparseable_closed = int((closed_raw.notna() & closed_dt.isna()).sum())

    elapsed_hours = (closed_dt - created_dt).dt.total_seconds() / 3600.0
    inverted_timestamps = int((elapsed_hours < 0).sum())
    zero_second_closes = int((elapsed_hours == 0).sum())
    extreme_over_240h = int((elapsed_hours > 240.0).sum())

    status_norm = raw_df["status"].fillna("").str.strip().str.casefold()
    status_conflict_mask = (status_norm != "closed") & (status_norm != "") & closed_dt.notna()
    status_date_conflicts = int(status_conflict_mask.sum())

    borough_norm = raw_df["borough"].fillna("").str.strip().str.casefold()
    unspecified_borough = int(((borough_norm == "") | (borough_norm == "unspecified")).sum())

    channel_norm = raw_df["open_data_channel_type"].fillna("").str.strip().str.casefold()
    unknown_channel = int(((channel_norm == "") | (channel_norm == "unknown")).sum())

    missing_descriptor = int(raw_df["descriptor"].isna().sum())
    missing_location_type = int(raw_df["location_type"].isna().sum())
    missing_city = int(raw_df["city"].isna().sum())

    zip_series = raw_df["incident_zip"]
    missing_zip = int(zip_series.isna().sum())
    zip5 = zip_series.dropna().str.strip().str.extract(r"^(\d{5})", expand=False)
    malformed_zip = int(zip5.isna().sum())
    valid_zip5 = zip5.dropna()
    out_of_nyc_zip = int(((valid_zip5 < "10000") | (valid_zip5 > "11697")).sum())
    leading_zero_zip = int(valid_zip5.str.startswith("0").sum())

    cb_series = raw_df["community_board"].fillna("").str.strip()
    cb_parts = cb_series.str.extract(r"^(\d{2})\s+([A-Za-z ]+)$")
    unparseable_community_board = int(cb_parts[0].isna().sum())
    park_jia_community_board = int((pd.to_numeric(cb_parts[0], errors="coerce") >= 26).sum())

    bbl_series = raw_df["bbl"]
    missing_bbl = int(bbl_series.isna().sum())
    bbl_clean = bbl_series.dropna().str.strip().str.replace(r"\.0$", "", regex=True)
    invalid_bbl = int((~bbl_clean.str.fullmatch(r"[1-5]\d{9}")).sum())

    lat_num = pd.to_numeric(raw_df["latitude"], errors="coerce")
    lon_num = pd.to_numeric(raw_df["longitude"], errors="coerce")
    missing_coordinates = int((lat_num.isna() | lon_num.isna()).sum())
    out_of_bounds_coords = int(
        (
            lat_num.notna()
            & lon_num.notna()
            & ((lat_num < 40.47) | (lat_num > 40.92) | (lon_num < -74.26) | (lon_num > -73.70))
        ).sum()
    )

    comp_raw, comp_norm, comp_collapsed = count_casefold_reduction(raw_df["complaint_type"])
    desc_raw, desc_norm, desc_collapsed = count_casefold_reduction(raw_df["descriptor"])
    loc_raw, loc_norm, loc_collapsed = count_casefold_reduction(raw_df["location_type"])

    return {
        "raw_rows": total_rows,
        "column_count": col_count,
        "exact_duplicate_rows": exact_duplicates,
        "missing_unique_key": missing_unique_key,
        "duplicate_key_rows": duplicate_key_rows,
        "missing_created_date": missing_created,
        "missing_closed_date": missing_closed,
        "unparseable_created_date": unparseable_created,
        "unparseable_closed_date": unparseable_closed,
        "inverted_timestamps": inverted_timestamps,
        "zero_second_closes": zero_second_closes,
        "status_date_conflicts": status_date_conflicts,
        "unspecified_borough_rows": unspecified_borough,
        "unknown_channel_rows": unknown_channel,
        "missing_descriptor_rows": missing_descriptor,
        "missing_location_type_rows": missing_location_type,
        "missing_city_rows": missing_city,
        "missing_zip_rows": missing_zip,
        "malformed_zip_rows": malformed_zip,
        "out_of_nyc_zip_rows": out_of_nyc_zip,
        "leading_zero_zip_rows": leading_zero_zip,
        "unparseable_community_board_rows": unparseable_community_board,
        "park_jia_community_board_rows": park_jia_community_board,
        "missing_bbl_rows": missing_bbl,
        "invalid_bbl_rows": invalid_bbl,
        "missing_coordinates_rows": missing_coordinates,
        "out_of_bounds_coordinates_rows": out_of_bounds_coords,
        "complaint_raw_unique": comp_raw,
        "complaint_norm_unique": comp_norm,
        "complaint_collapsed_variants": comp_collapsed,
        "descriptor_raw_unique": desc_raw,
        "descriptor_norm_unique": desc_norm,
        "descriptor_collapsed_variants": desc_collapsed,
        "location_raw_unique": loc_raw,
        "location_norm_unique": loc_norm,
        "location_collapsed_variants": loc_collapsed,
        "extreme_over_240h_rows": extreme_over_240h,
    }


def format_inspection_summary(report):
    """Format the inspection dictionary into a concise console report."""
    lines = [
        f"Raw Dataset Inspection ({report['raw_rows']:,} rows, {report['column_count']} columns)",
        f"  Exact duplicate rows                : {report['exact_duplicate_rows']:,}",
        f"  Missing / conflicting unique_key    : {report['missing_unique_key']:,} / {report['duplicate_key_rows']:,}",
        f"  Missing closed_date (open tickets)  : {report['missing_closed_date']:,}",
        f"  Unparseable created / closed dates  : {report['unparseable_created_date']:,} / {report['unparseable_closed_date']:,}",
        f"  Inverted timestamps (closed<open)   : {report['inverted_timestamps']:,}",
        f"  Status vs closed_date conflicts     : {report['status_date_conflicts']:,}",
        f"  Zero-second instant closes (0.0h)   : {report['zero_second_closes']:,}",
        f"  Unspecified borough / unknown chan. : {report['unspecified_borough_rows']:,} / {report['unknown_channel_rows']:,}",
        f"  Missing / out-of-NYC ZIP codes      : {report['missing_zip_rows']:,} / {report['out_of_nyc_zip_rows']:,}",
        f"  Unparseable / park community_board  : {report['unparseable_community_board_rows']:,} / {report['park_jia_community_board_rows']:,}",
        f"  Missing / non-10-digit BBL parcel   : {report['missing_bbl_rows']:,} / {report['invalid_bbl_rows']:,}",
        f"  Missing / out-of-box lat-lon coords : {report['missing_coordinates_rows']:,} / {report['out_of_bounds_coordinates_rows']:,}",
        f"  Missing descriptor / location / city: {report['missing_descriptor_rows']:,} / {report['missing_location_type_rows']:,} / {report['missing_city_rows']:,}",
        (
            "  Casefold collapsed categories       : "
            f"complaint_type -{report['complaint_collapsed_variants']} "
            f"({report['complaint_raw_unique']}->{report['complaint_norm_unique']}), "
            f"descriptor -{report['descriptor_collapsed_variants']} "
            f"({report['descriptor_raw_unique']}->{report['descriptor_norm_unique']}), "
            f"location_type -{report['location_collapsed_variants']}"
        ),
        f"  Long-tail durations (>240 hours)    : {report['extreme_over_240h_rows']:,}",
    ]
    return "\n".join(lines)
