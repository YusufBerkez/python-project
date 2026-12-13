"""HiDPI (300 DPI) Matplotlib chart suite and interactive Plotly HTML charts for NYC 311 SLA."""

import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import plotly.graph_objects as go
from plotly.subplots import make_subplots

DEFAULT_CHARTS_DIR = os.path.join("outputs", "charts")
CHART_DPI = 300


def _apply_clean_axes(ax):
    ax.set_facecolor("#FFFFFF")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.spines["left"].set_color("#8A9991")
    ax.spines["bottom"].set_color("#8A9991")
    ax.tick_params(colors="#1F2924", labelsize=9)


def _by_breach_pct(row):
    return row.breach_pct


def _by_borough_name(row):
    return row.borough_name


def _by_mean_hours(row):
    return row.mean_hours


def plot_borough_sla_breach_barh(borough_rows, output_dir, threshold_pct=35.0):
    """Chart 1: Horizontal bar chart of 48h SLA breach % with exact (k/n) denominators."""
    filename = "01_borough_sla_breach_rates.png"
    out_path = os.path.join(output_dir, filename)

    ordered = sorted(borough_rows, key=_by_breach_pct)
    names = []
    pcts = []
    labels = []
    colors = []
    for row in ordered:
        names.append(row.borough_name)
        pcts.append(row.breach_pct)
        labels.append(
            f"{row.fraction_label}  [bounds {row.low_bound_pct:.1f}-{row.high_bound_pct:.1f}%]"
        )
        if row.breach_pct >= float(threshold_pct):
            colors.append("#B42318")
        else:
            colors.append("#1B5E42")

    fig, ax = plt.subplots(figsize=(9.2, 4.6), layout="constrained")
    fig.patch.set_facecolor("#FFFFFF")
    _apply_clean_axes(ax)

    bars = ax.barh(names, pcts, color=colors, height=0.56)
    ax.axvline(
        float(threshold_pct),
        color="#9A5B00",
        linestyle="--",
        linewidth=1.3,
        label=f"SLA Alert Threshold ({threshold_pct:.0f}%)",
    )
    ax.set(
        xlim=(0, 100),
        xlabel="Measured finalized requests exceeding 48-hour SLA (%)",
        title="NYC 311 48-Hour SLA Breach Rate by Borough (Measured Denominator)",
    )
    ax.grid(axis="x", color="#E3E9E6", linestyle="-", linewidth=0.7)
    ax.set_axisbelow(True)

    for idx, bar in enumerate(bars):
        width = bar.get_width()
        ax.text(
            width + 1.2,
            bar.get_y() + bar.get_height() / 2.0,
            labels[idx],
            va="center",
            ha="left",
            fontsize=8.3,
            color="#141B18",
        )

    ax.legend(loc="lower right", frameon=True, facecolor="#FFFFFF", edgecolor="#CBD5D0", fontsize=8.5)
    fig.savefig(out_path, dpi=CHART_DPI)
    plt.close(fig)

    top_row = ordered[-1]
    low_row = ordered[0]
    return {
        "filename": filename,
        "path": out_path,
        "title": "48-Hour SLA Breach Rate by Borough (% and k/n Denominator)",
        "chart_type": "Horizontal Bar Chart (ax.barh)",
        "why_chosen": (
            "Horizontal bars start at a zero baseline, keep borough names readable without rotation, "
            "and leave room to print exact (k/n) measured denominators and missing-data bounds."
        ),
        "finding": (
            f"{top_row.borough_name} has the highest measured breach rate at {top_row.fraction_label}, "
            f"whereas {low_row.borough_name} is lowest at {low_row.fraction_label}."
        ),
    }


def plot_daily_resampled_trend(daily_series, output_dir):
    """Chart 2: Calendar-day resampled request volume preserving zero-event dates."""
    filename = "02_daily_request_trend.png"
    out_path = os.path.join(output_dir, filename)

    fig, ax = plt.subplots(figsize=(9.2, 4.2), layout="constrained")
    fig.patch.set_facecolor("#FFFFFF")
    _apply_clean_axes(ax)

    x_labels = []
    for ts in daily_series.index:
        x_labels.append(ts.strftime("%b %d"))
    y_vals = []
    for val in daily_series.values:
        y_vals.append(int(val))

    date_span = ""
    if len(x_labels) > 0:
        date_span = f"{x_labels[0]} - {x_labels[-1]}, 2026"

    positions = list(range(len(x_labels)))
    ax.plot(positions, y_vals, color="#184E77", marker="o", linewidth=2.0, markersize=5.5)
    ax.set_xticks(positions, x_labels, rotation=25, ha="right")
    ax.set_ylim(bottom=0, top=max(y_vals) * 1.15 if len(y_vals) > 0 else 10)
    ax.set(
        ylabel="Submitted 311 service requests (count)",
        xlabel="Calendar day (resample('D') complete date index)",
        title=f"Daily NYC 311 Intake Volume (Contiguous Extract: {date_span})",
    )
    ax.grid(axis="y", color="#E3E9E6", linestyle="-", linewidth=0.7)
    ax.set_axisbelow(True)

    for idx, val in enumerate(y_vals):
        ax.text(idx, val + max(y_vals) * 0.025, str(val), ha="center", va="bottom", fontsize=8.0, color="#141B18")

    fig.savefig(out_path, dpi=CHART_DPI)
    plt.close(fig)

    peak_val = max(y_vals) if len(y_vals) > 0 else 0
    min_val = min(y_vals) if len(y_vals) > 0 else 0
    zero_days = 0
    for val in y_vals:
        if val == 0:
            zero_days = zero_days + 1

    return {
        "filename": filename,
        "path": out_path,
        "title": "Daily 311 Intake Volume via Calendar-Day Resampling",
        "chart_type": "Time-Series Line Chart (resample('D').size() + ax.plot)",
        "why_chosen": (
            "A resampled daily line chart orders adjacent calendar bins evenly and preserves any "
            "zero-event calendar day as 0 instead of silently skipping dates without rows."
        ),
        "finding": (
            f"Daily intake ranged from {min_val:,} to {peak_val:,} requests across {len(y_vals)} "
            f"consecutive calendar days ({zero_days} zero-count days)."
        ),
    }


def plot_hour_vs_duration_hexbin(clean_df, output_dir, max_display_hours=168.0):
    """Chart 3: Hexbin density of intake hour (0-23) vs resolution duration (0-168h)."""
    filename = "03_hour_vs_duration_hexbin.png"
    out_path = os.path.join(output_dir, filename)

    measured = clean_df.dropna(subset=["resolution_hours"])
    within_window = measured.loc[measured["resolution_hours"] <= float(max_display_hours)]
    beyond_count = int((measured["resolution_hours"] > float(max_display_hours)).sum())

    x_hours = within_window["created_hour"].to_numpy(dtype=float)
    y_dur = within_window["resolution_hours"].to_numpy(dtype=float)

    fig, ax = plt.subplots(figsize=(9.2, 4.6), layout="constrained")
    fig.patch.set_facecolor("#FFFFFF")
    _apply_clean_axes(ax)

    hb = ax.hexbin(x_hours, y_dur, gridsize=18, mincnt=1, cmap="YlGnBu")
    cb = fig.colorbar(hb, ax=ax)
    cb.set_label("Resolved requests per hexagonal cell", fontsize=9)
    ax.axhline(48.0, color="#B42318", linestyle="--", linewidth=1.2, label="48-hour SLA boundary")
    ax.set(
        xlim=(-0.5, 23.5),
        ylim=(0, float(max_display_hours)),
        xlabel="Request creation hour of day (0-23 local NYC clock)",
        ylabel="Resolution duration (hours, 0-168h window)",
        title=f"Intake Hour vs Resolution Duration Density (n={len(within_window):,}; {beyond_count:,} >168h backlog rows)",
    )
    ax.set_xticks(list(range(0, 24, 2)))
    ax.legend(loc="upper right", frameon=True, facecolor="#FFFFFF", edgecolor="#CBD5D0", fontsize=8.5)

    fig.savefig(out_path, dpi=CHART_DPI)
    plt.close(fig)

    return {
        "filename": filename,
        "path": out_path,
        "title": "Intake Hour vs Resolution Duration Density (Hexbin)",
        "chart_type": "2D Hexagonal Binning Plot (ax.hexbin + fig.colorbar)",
        "why_chosen": (
            "With tens of thousands of resolved tickets, an ordinary scatter plot suffers heavy overplotting; "
            "hexbin aggregates overlapping points into cell counts with a readable frequency colorbar."
        ),
        "finding": (
            "The densest cluster sits in daytime intake hours (07:00-18:00) resolved within 24 hours, "
            f"with secondary daytime bands extending past 48 hours and {beyond_count:,} multi-week backlog cases (>168h)."
        ),
    }


def plot_raw_vs_per10k_panels(borough_rows, equity_info, output_dir):
    """Chart 4: Two-panel district grid comparing raw SLA breaches vs per-10,000 resident rate."""
    filename = "04_raw_vs_per10k_borough_map.png"
    out_path = os.path.join(output_dir, filename)

    ordered = sorted(borough_rows, key=_by_borough_name)
    names = []
    raw_counts = []
    per10k_rates = []
    for row in ordered:
        names.append(row.borough_name)
        raw_counts.append(float(row.breach_count))
        per10k_rates.append(float(row.breaches_per_10k))

    layers = [
        ("Panel A - Total 48h SLA Breaches (Raw Agency Workload)", raw_counts, "Blues", "{:.0f}"),
        ("Panel B - 48h SLA Breaches per 10,000 Residents (Population-Normalized Burden)", per10k_rates, "OrRd", "{:.2f}"),
    ]

    fig, axes = plt.subplots(2, 1, figsize=(9.2, 4.4), layout="constrained")
    fig.patch.set_facecolor("#FFFFFF")

    tick_positions = list(range(len(names)))
    for idx, ax in enumerate(axes):
        title_text, values, cmap_name, fmt_str = layers[idx]
        ax.imshow([values], cmap=cmap_name, vmin=0.0, aspect="auto")
        ax.set_title(title_text, fontsize=10.2, fontweight="bold", color="#141B18", pad=6)
        ax.set_xticks(tick_positions, names, fontsize=9.2)
        ax.set_yticks([])
        for x_pos, num_val in enumerate(values):
            ax.text(
                x_pos,
                0,
                fmt_str.format(num_val),
                ha="center",
                va="center",
                fontsize=9.5,
                fontweight="bold",
                color="#141B18",
                backgroundcolor="#FFFFFF",
            )

    fig.savefig(out_path, dpi=CHART_DPI)
    plt.close(fig)

    return {
        "filename": filename,
        "path": out_path,
        "title": "Raw SLA Breach Count vs Per-10,000 Residents Normalized Rate",
        "chart_type": "Two-Panel District Tile Comparison (plt.subplots(2, 1) + ax.imshow)",
        "why_chosen": (
            "Large-population boroughs naturally dominate raw counts; placing raw workload above "
            "population-normalized rate per 10,000 residents exposes whether resident burden flips the ranking."
        ),
        "finding": (
            f"Raw breach volume is highest in {equity_info['raw_breach_leader']} (total workload), "
            f"but normalizing per 10,000 Census residents shifts the top burden to {equity_info['per_10k_breach_leader']}."
        ),
    }


def plot_mean_vs_median_skew(borough_rows, traps, output_dir):
    """Chart 5: Paired horizontal bars contrasting typical (median) vs outlier-pulled (mean) hours."""
    filename = "05_mean_vs_median_duration.png"
    out_path = os.path.join(output_dir, filename)

    ordered = sorted(borough_rows, key=_by_mean_hours)
    names = []
    medians = []
    means = []
    for row in ordered:
        names.append(row.borough_name)
        medians.append(row.median_hours)
        means.append(row.mean_hours)

    y_pos = np.arange(len(names))
    bar_h = 0.35

    fig, ax = plt.subplots(figsize=(9.2, 4.6), layout="constrained")
    fig.patch.set_facecolor("#FFFFFF")
    _apply_clean_axes(ax)

    bars_med = ax.barh(y_pos - bar_h / 2.0, medians, height=bar_h, color="#1B5E42", label="Median duration (typical ticket)")
    bars_mean = ax.barh(y_pos + bar_h / 2.0, means, height=bar_h, color="#184E77", label="Mean duration (pulled by backlog outliers)")

    ax.set_yticks(y_pos, names)
    max_x = max(means) * 1.22 if len(means) > 0 else 80.0
    ax.set_xlim(0, max_x)
    ax.set(xlabel="Resolution time among finalized requests (hours)")
    ax.set_title(
        f"Median vs Mean Resolution Time by Borough\n"
        f"(Citywide Median {traps.median_hours:.1f}h vs Mean {traps.true_mean_hours:.1f}h | "
        f"fillna(0) Mean = {traps.naive_fillna_zero_mean_hours:.1f}h)",
        fontsize=10.8,
    )
    ax.grid(axis="x", color="#E3E9E6", linestyle="-", linewidth=0.7)
    ax.set_axisbelow(True)

    for bar in bars_med:
        w = bar.get_width()
        ax.text(w + 0.9, bar.get_y() + bar.get_height() / 2.0, f"{w:.1f}h", va="center", fontsize=8, color="#1B5E42")
    for bar in bars_mean:
        w = bar.get_width()
        ax.text(w + 0.9, bar.get_y() + bar.get_height() / 2.0, f"{w:.1f}h", va="center", fontsize=8, color="#184E77")

    ax.legend(loc="lower right", frameon=True, facecolor="#FFFFFF", edgecolor="#CBD5D0", fontsize=8.5)
    fig.savefig(out_path, dpi=CHART_DPI)
    plt.close(fig)

    return {
        "filename": filename,
        "path": out_path,
        "title": "Median vs Mean Resolution Hours (Right-Skew & Outlier Impact)",
        "chart_type": "Grouped Horizontal Bar Chart (Median vs Mean)",
        "why_chosen": (
            "Paired horizontal bars directly contrast the typical middle duration (median) against "
            "the arithmetic mean on a shared hour axis, revealing long-tail backlog distortion."
        ),
        "finding": (
            f"Across NYC, verified multi-week backlog tickets pull the true mean ({traps.true_mean_hours:.2f}h) "
            f"far above the median ({traps.median_hours:.2f}h); naively applying fillna(0) to open tickets "
            f"would falsely under-report the mean as {traps.naive_fillna_zero_mean_hours:.2f}h."
        ),
    }


def build_interactive_plotly_html(borough_rows, agency_rows, threshold_pct=35.0):
    """Build a two-panel interactive Plotly figure (beyond baseline Matplotlib) for the Web Dashboard."""
    if len(borough_rows) == 0:
        return "<p>No borough data available for interactive Plotly chart.</p>"

    ordered = sorted(borough_rows, key=_by_breach_pct)
    b_names = []
    b_pcts = []
    err_plus = []
    err_minus = []
    hover_texts = []
    bar_colors = []
    for row in ordered:
        b_names.append(row.borough_name)
        b_pcts.append(round(row.breach_pct, 2))
        err_plus.append(round(max(0.0, row.high_bound_pct - row.breach_pct), 2))
        err_minus.append(round(max(0.0, row.breach_pct - row.low_bound_pct), 2))
        hover_texts.append(
            f"<b>{row.borough_name}</b><br>"
            f"Measured 48h Breach: {row.fraction_label}<br>"
            f"Missing-Data Bounds: [{row.low_bound_pct:.1f}% - {row.high_bound_pct:.1f}%]<br>"
            f"Median vs Mean: {row.median_hours:.1f}h vs {row.mean_hours:.1f}h<br>"
            f"Per-10k Breaches: {row.breaches_per_10k:.2f}"
        )
        if row.breach_pct >= float(threshold_pct):
            bar_colors.append("#B42318")
        else:
            bar_colors.append("#1B5E42")

    ag_names = []
    ag_medians = []
    ag_means = []
    for ag in agency_rows:
        ag_names.append(str(ag["agency"]))
        ag_medians.append(round(float(ag["median_hours"]), 2))
        ag_means.append(round(float(ag["mean_hours"]), 2))

    fig = make_subplots(
        rows=1,
        cols=2,
        subplot_titles=(
            "Interactive Borough 48h SLA Breach % (+ Missing-Data Bounds)",
            "Interactive Top Agencies: Median vs Mean Resolution Hours",
        ),
        horizontal_spacing=0.14,
    )

    fig.add_trace(
        go.Bar(
            x=b_pcts,
            y=b_names,
            orientation="h",
            marker_color=bar_colors,
            name="Measured Breach %",
            hovertext=hover_texts,
            hoverinfo="text",
            error_x={
                "type": "data",
                "symmetric": False,
                "array": err_plus,
                "arrayminus": err_minus,
                "color": "#4A5852",
                "thickness": 1.4,
            },
        ),
        row=1,
        col=1,
    )
    fig.add_vline(
        x=float(threshold_pct),
        line_dash="dash",
        line_color="#9A5B00",
        row=1,
        col=1,
    )

    fig.add_trace(
        go.Bar(name="Median (h)", x=ag_names, y=ag_medians, marker_color="#1B5E42"),
        row=1,
        col=2,
    )
    fig.add_trace(
        go.Bar(name="Mean (h)", x=ag_names, y=ag_means, marker_color="#184E77"),
        row=1,
        col=2,
    )

    fig.update_layout(
        template="plotly_white",
        height=390,
        margin={"l": 20, "r": 20, "t": 45, "b": 35},
        barmode="group",
        paper_bgcolor="#FFFFFF",
        plot_bgcolor="#FFFFFF",
        font={"family": "Segoe UI, Calibri, Arial, sans-serif", "size": 12, "color": "#141B18"},
        legend={"orientation": "h", "yanchor": "bottom", "y": -0.22, "x": 0.56},
    )
    fig.update_xaxes(range=[0, 100], title_text="48h Breach Rate (%)", row=1, col=1)
    fig.update_yaxes(title_text="Hours", row=1, col=2)

    return fig.to_html(full_html=False, include_plotlyjs="cdn")


def generate_all_charts(clean_df, borough_rows, daily_series, equity_info, traps, output_dir=DEFAULT_CHARTS_DIR, threshold_pct=35.0):
    """Render all 5 HiDPI PNG charts and return their metadata list."""
    os.makedirs(output_dir, exist_ok=True)
    charts = []
    charts.append(plot_borough_sla_breach_barh(borough_rows, output_dir, threshold_pct=threshold_pct))
    charts.append(plot_daily_resampled_trend(daily_series, output_dir))
    charts.append(plot_hour_vs_duration_hexbin(clean_df, output_dir))
    charts.append(plot_raw_vs_per10k_panels(borough_rows, equity_info, output_dir))
    charts.append(plot_mean_vs_median_skew(borough_rows, traps, output_dir))
    return charts
