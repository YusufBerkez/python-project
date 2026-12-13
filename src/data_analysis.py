"""Vectorized Pandas SLA metrics, trap comparisons, missing-data bounds, and alert rules."""

from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd

ISTANBUL_TZ = ZoneInfo("Europe/Istanbul")

ALERT_WARNING = "WARNING"
ALERT_CRITICAL = "CRITICAL"


def format_istanbul_time(iso_text):
    """Convert a stored UTC ISO timestamp into Europe/Istanbul display format."""
    parsed = datetime.fromisoformat(iso_text)
    local_dt = parsed.astimezone(ISTANBUL_TZ)
    return local_dt.strftime("%d %b %Y %H:%M %z")


@dataclass
class TrapComparisonSummary:
    total_clean_rows: int
    measured_rows: int
    missing_duration_rows: int
    coverage_pct: float
    true_mean_hours: float
    naive_fillna_zero_mean_hours: float
    fillna_zero_bias_hours: float
    median_hours: float
    mean_minus_median_hours: float
    true_pooled_borough_mean_hours: float
    unweighted_borough_mean_hours: float
    pooling_gap_hours: float


@dataclass
class BoroughSlaRow:
    borough_name: str
    borough_norm: str
    population_2020: int
    total_size: int
    measured_count: int
    missing_count: int
    coverage_pct: float
    median_hours: float
    mean_hours: float
    breach_count: int
    breach_pct: float
    fraction_label: str
    low_bound_pct: float
    high_bound_pct: float
    calls_per_10k: float
    breaches_per_10k: float
    eligible: bool


@dataclass
class SlaAlertFinding:
    scope_name: str
    alert_level: str
    metric_value: float
    threshold_value: float
    denominator_text: str
    bounds_text: str
    detail: str
    next_step: str


def compute_trap_comparisons(clean_df):
    """Quantify fillna(0) distortion, mean-vs-median skew, and pooled-vs-unweighted borough means."""
    durations = clean_df["resolution_hours"]
    total_rows = int(len(durations))
    measured = int(durations.count())
    missing = int(durations.isna().sum())

    coverage = 0.0
    if total_rows > 0:
        coverage = 100.0 * measured / total_rows

    true_mean = 0.0
    median_val = 0.0
    if measured > 0:
        true_mean = float(durations.sum() / measured)
        median_val = float(durations.median())

    fillna_zero_mean = 0.0
    if total_rows > 0:
        fillna_zero_mean = float(durations.fillna(0.0).mean())

    named = clean_df.dropna(subset=["borough_name"])
    named_measured = named.dropna(subset=["resolution_hours"])
    pooled_mean = 0.0
    unweighted_mean = 0.0
    if len(named_measured) > 0:
        pooled_mean = float(
            named_measured["resolution_hours"].sum() / named_measured["resolution_hours"].count()
        )
        borough_means = named.groupby("borough_name")["resolution_hours"].mean()
        unweighted_mean = float(borough_means.mean())

    return TrapComparisonSummary(
        total_clean_rows=total_rows,
        measured_rows=measured,
        missing_duration_rows=missing,
        coverage_pct=coverage,
        true_mean_hours=true_mean,
        naive_fillna_zero_mean_hours=fillna_zero_mean,
        fillna_zero_bias_hours=true_mean - fillna_zero_mean,
        median_hours=median_val,
        mean_minus_median_hours=true_mean - median_val,
        true_pooled_borough_mean_hours=pooled_mean,
        unweighted_borough_mean_hours=unweighted_mean,
        pooling_gap_hours=pooled_mean - unweighted_mean,
    )


def compute_borough_sla_dataframe(clean_df, sla_hours=48.0, min_sample=25):
    """Compute all borough SLA, coverage, bound, and per-10k metrics via vectorized Pandas operations."""
    named = clean_df.dropna(subset=["borough_name"]).copy()
    if len(named) == 0:
        return pd.DataFrame()

    base = named.groupby("borough_name")["resolution_hours"].agg(["size", "count", "median", "mean"])
    base["median"] = base["median"].fillna(0.0)
    base["mean"] = base["mean"].fillna(0.0)

    known = named.dropna(subset=["resolution_hours"]).copy()
    known["is_breach"] = known["resolution_hours"].ge(float(sla_hours))
    breach_counts = known.groupby("borough_name")["is_breach"].sum()
    base["breach_count"] = breach_counts.reindex(base.index, fill_value=0).astype("int64")

    meta = (
        named[["borough_name", "borough_norm", "population_2020"]]
        .drop_duplicates(subset=["borough_name"])
        .set_index("borough_name")
    )
    summary = base.join(meta, how="left").sort_index()

    summary["missing_count"] = summary["size"] - summary["count"]
    summary["coverage_pct"] = 100.0 * summary["count"] / summary["size"].where(summary["size"] > 0, 1)
    summary["breach_pct"] = (
        100.0 * summary["breach_count"] / summary["count"].where(summary["count"] > 0, 1)
    ).where(summary["count"] > 0, 0.0)
    summary["low_bound_pct"] = 100.0 * summary["breach_count"] / summary["size"].where(summary["size"] > 0, 1)
    summary["high_bound_pct"] = (
        100.0 * (summary["breach_count"] + summary["missing_count"]) / summary["size"].where(summary["size"] > 0, 1)
    )
    summary["calls_per_10k"] = 10000.0 * summary["size"] / summary["population_2020"]
    summary["breaches_per_10k"] = 10000.0 * summary["breach_count"] / summary["population_2020"]
    summary["eligible"] = summary["count"].ge(int(min_sample))
    summary["fraction_label"] = (
        summary["breach_pct"].round(1).astype("string")
        + "% ("
        + summary["breach_count"].astype("string")
        + "/"
        + summary["count"].astype("string")
        + ")"
    )
    return summary.reset_index()


def compute_borough_sla_table(clean_df, sla_hours=48.0, min_sample=25):
    """Return typed BoroughSlaRow records backed by vectorized Pandas aggregation."""
    summary_df = compute_borough_sla_dataframe(clean_df, sla_hours=sla_hours, min_sample=min_sample)
    if len(summary_df) == 0:
        return []

    records = summary_df.to_dict("records")
    rows = []
    for rec in records:
        rows.append(
            BoroughSlaRow(
                borough_name=str(rec["borough_name"]),
                borough_norm=str(rec["borough_norm"]),
                population_2020=int(rec["population_2020"]),
                total_size=int(rec["size"]),
                measured_count=int(rec["count"]),
                missing_count=int(rec["missing_count"]),
                coverage_pct=float(rec["coverage_pct"]),
                median_hours=float(rec["median"]),
                mean_hours=float(rec["mean"]),
                breach_count=int(rec["breach_count"]),
                breach_pct=float(rec["breach_pct"]),
                fraction_label=str(rec["fraction_label"]),
                low_bound_pct=float(rec["low_bound_pct"]),
                high_bound_pct=float(rec["high_bound_pct"]),
                calls_per_10k=float(rec["calls_per_10k"]),
                breaches_per_10k=float(rec["breaches_per_10k"]),
                eligible=bool(rec["eligible"]),
            )
        )
    return rows


def compute_equity_ranking_comparison(borough_rows):
    """Compare which borough leads on raw SLA breaches versus per-10,000 resident breaches."""
    if len(borough_rows) == 0:
        return {
            "raw_breach_leader": "N/A",
            "per_10k_breach_leader": "N/A",
            "raw_calls_leader": "N/A",
            "per_10k_calls_leader": "N/A",
            "ranking_reverses": False,
        }

    frame = pd.DataFrame(borough_rows).set_index("borough_name")
    raw_b_top = str(frame["breach_count"].idxmax())
    rate_b_top = str(frame["breaches_per_10k"].idxmax())
    raw_c_top = str(frame["total_size"].idxmax())
    rate_c_top = str(frame["calls_per_10k"].idxmax())
    return {
        "raw_breach_leader": raw_b_top,
        "per_10k_breach_leader": rate_b_top,
        "raw_calls_leader": raw_c_top,
        "per_10k_calls_leader": rate_c_top,
        "ranking_reverses": (raw_b_top != rate_b_top),
    }


def compute_daily_borough_tables(clean_df):
    """Build wide (unstack) and long (melt) daily request count tables by borough."""
    named = clean_df.dropna(subset=["borough_name"])
    daily = named.groupby(["created_date_iso", "borough_name"]).size()
    wide = daily.unstack(fill_value=0)
    long_df = wide.reset_index().melt(
        id_vars="created_date_iso",
        var_name="borough_name",
        value_name="request_count",
    )
    return wide, long_df


def compute_daily_resampled_counts(clean_df):
    """Resample requests by calendar day ('D') so zero-event dates are preserved."""
    valid_dates = clean_df.dropna(subset=["created_dt"])
    indexed = valid_dates.set_index("created_dt")
    return indexed.resample("D").size()


def compute_agency_sla_summary(clean_df, sla_hours=48.0, top_n=8):
    """Summarize size, count, median, mean, and 48h SLA breach rate for top agencies vectorially."""
    grouped = clean_df.groupby("agency")["resolution_hours"].agg(["size", "count", "median", "mean"])
    grouped = grouped.sort_values(by="size", ascending=False).head(int(top_n)).copy()
    grouped["median_hours"] = grouped["median"].fillna(0.0)
    grouped["mean_hours"] = grouped["mean"].fillna(0.0)

    known = clean_df.dropna(subset=["resolution_hours"]).copy()
    known["is_breach"] = known["resolution_hours"].ge(float(sla_hours))
    breach_sums = known.groupby("agency")["is_breach"].sum()

    grouped["breach_k"] = breach_sums.reindex(grouped.index, fill_value=0).astype("int64")
    grouped["breach_pct"] = (
        100.0 * grouped["breach_k"] / grouped["count"].where(grouped["count"] > 0, 1)
    ).where(grouped["count"] > 0, 0.0)
    grouped["fraction_label"] = (
        grouped["breach_pct"].round(1).astype("string")
        + "% ("
        + grouped["breach_k"].astype("string")
        + "/"
        + grouped["count"].astype("string")
        + ")"
    )

    out_df = grouped.reset_index()[
        ["agency", "size", "count", "median_hours", "mean_hours", "breach_k", "breach_pct", "fraction_label"]
    ]
    return out_df.to_dict("records")


def _finding_metric_desc(item):
    return -item.metric_value


def evaluate_sla_alerts(
    borough_rows,
    raw_rows_total,
    quarantine_rows_total,
    breach_warning_pct=35.0,
    breach_critical_pct=40.0,
    quarantine_warning_pct=5.0,
):
    """Evaluate SLA breach and quarantine thresholds to produce actionable alert findings."""
    findings = []
    for row in borough_rows:
        if not row.eligible:
            continue
        if row.breach_pct >= float(breach_warning_pct):
            level = ALERT_WARNING
            if row.breach_pct >= float(breach_critical_pct):
                level = ALERT_CRITICAL
            bounds_str = f"[{row.low_bound_pct:.1f}% - {row.high_bound_pct:.1f}%]"
            detail = (
                f"48h SLA breach rate reached {row.fraction_label}; "
                f"median={row.median_hours:.1f}h vs mean={row.mean_hours:.1f}h; "
                f"per-10k breaches={row.breaches_per_10k:.2f}"
            )
            next_step = (
                f"Rebalance field dispatch backlog in {row.borough_name} and audit "
                f"{row.missing_count} open tickets before strict borough ranking."
            )
            findings.append(
                SlaAlertFinding(
                    scope_name=row.borough_name,
                    alert_level=level,
                    metric_value=row.breach_pct,
                    threshold_value=float(breach_warning_pct),
                    denominator_text=row.fraction_label,
                    bounds_text=bounds_str,
                    detail=detail,
                    next_step=next_step,
                )
            )

    if raw_rows_total > 0:
        q_pct = 100.0 * quarantine_rows_total / raw_rows_total
        if q_pct >= float(quarantine_warning_pct):
            findings.append(
                SlaAlertFinding(
                    scope_name="Dataset Quarantine Gate",
                    alert_level=ALERT_WARNING,
                    metric_value=q_pct,
                    threshold_value=float(quarantine_warning_pct),
                    denominator_text=f"{q_pct:.2f}% ({quarantine_rows_total}/{raw_rows_total})",
                    bounds_text="N/A",
                    detail="Quarantined intake records exceeded data quality threshold.",
                    next_step="Inspect quarantine_records in SQLite for timestamp or key export defects.",
                )
            )

    return sorted(findings, key=_finding_metric_desc)


def build_sla_alert_message(findings, evaluated_at_iso):
    """Format actionable multi-line alert text with Istanbul local timestamp and next steps."""
    local_time = format_istanbul_time(evaluated_at_iso)
    highest = ALERT_WARNING
    for item in findings:
        if item.alert_level == ALERT_CRITICAL:
            highest = ALERT_CRITICAL

    lines = [
        f"ALERT [{highest}] NYC 311 Borough SLA Threshold Exceeded",
        f"Evaluated : {local_time}",
        f"Breaches  : {len(findings)} borough/gate threshold violation(s)",
        "Findings  :",
    ]
    for item in findings:
        lines.append(
            f"  - {item.scope_name} [{item.alert_level}]: {item.detail} "
            f"(all-ticket bounds {item.bounds_text})"
        )
        lines.append(f"    Next step: {item.next_step}")
    return "\n".join(lines)
