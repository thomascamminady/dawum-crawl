"""Chart of the federal polling average with past elections marked."""

import io
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl
from matplotlib.axes import Axes
from matplotlib.dates import DateFormatter, YearLocator
from matplotlib.figure import Figure
from matplotlib.ticker import FuncFormatter
from PIL import Image

from dawum_crawl.parse import fieldwork_midpoint

PARTY_COLORS: dict[str, str] = {
    "CDU/CSU": "#1a1a1a",
    "AfD": "#009ee0",
    "SPD": "#e3000f",
    "GRÜNE": "#1a9e3f",
    "LINKE": "#be3075",
    "BSW": "#6a3d9a",
    "FDP": "#c9a000",
}
# FW and PIRATEN are left out: few institutes report them separately, so
# their average is mostly gaps. They remain in the CSV files.
BANDWIDTH_DAYS = 10.0
MIN_WEIGHT = 2.0
GRID_STEP_DAYS = 2
GRAY = "#5f5f5f"


@dataclass(frozen=True, slots=True)
class Segment:
    """Polling average of one party between two elections."""

    days: np.ndarray
    values: np.ndarray


def kernel_average(
    t: np.ndarray,
    y: np.ndarray,
    grid: np.ndarray,
    bandwidth: float = BANDWIDTH_DAYS,
    min_weight: float = MIN_WEIGHT,
) -> np.ndarray:
    """Gaussian-kernel weighted mean of ``y`` at each point of ``grid``.

    Grid points whose summed kernel weight is below ``min_weight`` (roughly:
    fewer than that many polls nearby) are NaN, so gaps in the data stay
    visible instead of being bridged.
    """
    z = (grid[:, None] - t[None, :]) / bandwidth
    weights = np.exp(-0.5 * z**2)
    total = weights.sum(axis=1)
    with np.errstate(invalid="ignore", divide="ignore"):
        average = (weights @ y) / total
    average[total < min_weight] = np.nan
    return average


EPOCH = date(1970, 1, 1)  # matplotlib's default date epoch


def _days(column: pl.Series) -> np.ndarray:
    """Dates as float days since 1970, matplotlib's date number unit."""
    return column.cast(pl.Int32).to_numpy().astype(float)


def polling_average(
    polls: pl.DataFrame, election_dates: list[date]
) -> dict[str, list[Segment]]:
    """Kernel average per party, computed separately between elections.

    Polls are placed at the midpoint of their fieldwork period. Averages are
    not smoothed across an election, where support can jump.
    """
    data = polls.with_columns(fieldwork_midpoint())
    bounds = [-np.inf, *_days(pl.Series(election_dates, dtype=pl.Date)), np.inf]
    result: dict[str, list[Segment]] = {}
    for party in PARTY_COLORS:
        reported = data.drop_nulls(party)
        t = _days(reported["Mitte"])
        y = reported[party].to_numpy().astype(float)
        segments = []
        for lo, hi in zip(bounds[:-1], bounds[1:], strict=True):
            inside = (t >= lo) & (t < hi)
            if inside.sum() < MIN_WEIGHT:
                continue
            grid = np.arange(
                max(lo, t[inside].min()), t[inside].max() + 1, GRID_STEP_DAYS
            )
            values = kernel_average(t[inside], y[inside], grid)
            segments.append(Segment(grid, values))
        result[party] = segments
    return result


def spread_labels(values: list[float], min_gap: float) -> list[float]:
    """Move label positions apart so neighbours are ``min_gap`` apart."""
    order = np.argsort(values)[::-1]
    positions = np.asarray(values, dtype=float)[order]
    for i in range(1, len(positions)):
        positions[i] = min(positions[i], positions[i - 1] - min_gap)
    if len(positions) and positions[-1] < min_gap / 2:
        positions += min_gap / 2 - positions[-1]
    result = np.empty_like(positions)
    result[order] = positions
    return result.tolist()


def _latest(
    average: dict[str, list[Segment]], last_day: float
) -> dict[str, float]:
    latest = {}
    for party, segments in average.items():
        if not segments:
            continue
        segment = segments[-1]
        valid = ~np.isnan(segment.values)
        if valid.any() and segment.days[valid][-1] >= last_day - 30:
            latest[party] = float(segment.values[valid][-1])
    return latest


def _quiet_x(
    average: dict[str, list[Segment]],
    y: float,
    start: float,
    end: float,
    obstacles: list[float],
) -> float:
    """Find an x position where no line is close to ``y`` for 400 days."""
    days = np.concatenate([s.days for segs in average.values() for s in segs])
    values = np.concatenate(
        [s.values for segs in average.values() for s in segs]
    )
    near = np.concatenate([days[np.abs(values - y) < 1.5], obstacles])
    for x in np.arange(start + 30, end - 400, 30.0):
        if not ((near >= x) & (near <= x + 400)).any():
            return float(x)
    return start + 30


def _headline(
    latest: dict[str, float], elections: pl.DataFrame
) -> tuple[str, str]:
    ranked = sorted(latest, key=lambda p: latest[p], reverse=True)
    first, second = ranked[0], ranked[1]
    title = (
        f"{first} leads the federal polls with {latest[first]:.0f} %, "
        f"{second} follows at {latest[second]:.0f} %"
    )
    last = elections.sort("Datum").row(-1, named=True)
    shifts = {
        party: latest[party] - last[party]
        for party in latest
        if last.get(party) is not None
    }
    if not shifts:
        return title, ""
    mover = max(shifts, key=lambda p: abs(shifts[p]))
    shift = (
        f"Biggest change since the {last['Datum']:%B %Y} election: "
        f"{mover} {shifts[mover]:+.0f} points.".replace("-", "−")
    )
    return title, shift


def _draw_elections(
    ax: Axes, elections: pl.DataFrame, parties: list[str]
) -> None:
    for row in elections.iter_rows(named=True):
        day = float((row["Datum"] - EPOCH).days)
        ax.axvline(day, color=GRAY, lw=0.9, ls=(0, (4, 3)), zorder=1)
        ax.text(
            day,
            1.01,
            f"Election {row['Datum']:%Y}",
            transform=ax.get_xaxis_transform(),
            ha="center",
            va="bottom",
            fontsize=9.5,
            color=GRAY,
        )
        for party in parties:
            if row[party] is not None:
                ax.scatter(
                    day,
                    row[party],
                    marker="D",
                    s=34,
                    color=PARTY_COLORS[party],
                    edgecolor="white",
                    linewidth=0.9,
                    zorder=5,
                )


def plot(polls: pl.DataFrame, elections: pl.DataFrame) -> Figure:
    """Draw single polls, the polling average and federal elections."""
    data = polls.with_columns(fieldwork_midpoint())
    election_dates = elections["Datum"].to_list()
    average = polling_average(polls, election_dates)
    last_day = float(_days(data["Mitte"]).max())
    latest = _latest(average, last_day)

    fig = Figure(figsize=(12, 7), facecolor="white")
    ax = fig.add_axes((0.055, 0.1, 0.83, 0.71))

    for party, color in PARTY_COLORS.items():
        reported = data.drop_nulls(party)
        ax.scatter(
            _days(reported["Mitte"]),
            reported[party].to_numpy(),
            s=6,
            color=color,
            alpha=0.16,
            linewidths=0,
            zorder=2,
        )
        for segment in average[party]:
            ax.plot(
                segment.days,
                segment.values,
                color=color,
                lw=2.0,
                zorder=3,
            )

    _draw_elections(ax, elections, list(PARTY_COLORS))
    ax.axhline(5, color=GRAY, lw=0.9, ls=":", zorder=1)

    start = float(_days(data["Mitte"]).min()) - 45
    end = last_day + 20
    ax.xaxis_date()
    ax.set_xlim(start, end)
    ax.set_ylim(0, 45)
    ax.text(
        _quiet_x(average, 5.0, start, end, list(_days(elections["Datum"]))),
        5.3,
        "5 % threshold",
        fontsize=9.5,
        color=GRAY,
        va="bottom",
    )

    parties = list(latest)
    positions = spread_labels([latest[p] for p in parties], min_gap=1.7)
    for party, y in zip(parties, positions, strict=True):
        ax.text(
            end + 15,
            y,
            f"{party} {latest[party]:.0f} %",
            color=PARTY_COLORS[party],
            fontsize=11,
            fontweight="bold",
            va="center",
            clip_on=False,
        )

    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f} %"))
    ax.xaxis.set_major_locator(YearLocator())
    ax.xaxis.set_major_formatter(DateFormatter("%Y"))
    ax.tick_params(labelsize=10.5, colors="#333333", length=0)
    ax.grid(axis="y", color="#e6e6e6", lw=0.8, zorder=0)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color("#999999")

    title, shift = _headline(latest, elections)
    institutes = polls["Institut"].n_unique()
    fig.text(0.055, 0.945, title, fontsize=16, fontweight="bold")
    fig.text(
        0.055,
        0.895,
        f"Sonntagsfrage for the Bundestag: {polls.height:,} polls from "
        f"{institutes} institutes (dots) and their 10-day kernel average "
        f"(lines). Diamonds show election results. {shift}",
        fontsize=11,
        color="#333333",
        wrap=True,
    )
    latest_poll = polls["Datum"].max()
    fig.text(
        0.055,
        0.025,
        f"Data: wahlrecht.de, latest poll {latest_poll:%d.%m.%Y}. "
        "github.com/thomascamminady/dawum-crawl",
        fontsize=9.5,
        color=GRAY,
    )
    return fig


def save_plot(polls: pl.DataFrame, elections: pl.DataFrame, path: Path) -> None:
    """Render the chart to a PNG file."""
    buffer = io.BytesIO()
    plot(polls, elections).savefig(buffer, format="png", dpi=150)
    # A 256-colour palette keeps the weekly commit of the chart small.
    image = Image.open(buffer).convert("RGB")
    image.quantize(256, method=Image.Quantize.MEDIANCUT).save(path)
