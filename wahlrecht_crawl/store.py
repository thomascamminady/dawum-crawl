"""Persist polls across runs without losing polls that leave wahlrecht.de."""

import logging
from pathlib import Path

import polars as pl

from wahlrecht_crawl.parse import (
    ELECTION_SCHEMA,
    PARTIES,
    POLL_SCHEMA,
    fieldwork_midpoint,
)

logger = logging.getLogger(__name__)

POLLS_FILE = "polls.csv"
POLLS_LONG_FILE = "polls_long.csv"
ELECTIONS_FILE = "elections.csv"

# Columns that identify a poll; the source page is not part of the identity
# because the same poll can be listed on a current and an archive page.
_IDENTITY = [c for c in POLL_SCHEMA.names() if c != "Quelle"]


class ShrinkError(RuntimeError):
    """A crawl would remove more stored polls than allowed."""


def merge_polls(
    stored: pl.DataFrame | None, fresh: pl.DataFrame, max_removed: int = 3
) -> pl.DataFrame:
    """Merge freshly crawled polls into the stored polls.

    For each crawled page, the fresh polls replace the stored polls of that
    institute within the date range the page covers, which picks up
    corrections on wahlrecht.de. Stored polls outside every crawled range are
    kept, so polls survive when wahlrecht.de moves them to a page that is not
    crawled.

    Parameters
    ----------
    stored
        Previously stored polls, or ``None`` on the first run.
    fresh
        Polls from the current crawl.
    max_removed
        Largest number of stored polls per institute that may disappear in
        one run (wahlrecht.de occasionally deletes a duplicate or a
        mis-dated entry). More than that raises :class:`ShrinkError`.
    """
    fresh = fresh.unique(_IDENTITY, keep="first", maintain_order=True)
    if stored is None or stored.is_empty():
        return _sort(fresh)

    ranges = fresh.group_by("Institut", "Quelle").agg(
        lo=pl.col("Datum").min(), hi=pl.col("Datum").max()
    )
    stored = stored.with_row_index("_row")
    covered = (
        stored.join(ranges, on="Institut")
        .filter(pl.col("Datum").is_between(pl.col("lo"), pl.col("hi")))
        .select("_row")
        .unique()
    )
    kept = stored.join(covered, on="_row", how="anti").drop("_row")
    merged = pl.concat([kept, fresh]).unique(
        _IDENTITY, keep="last", maintain_order=True
    )
    _check_shrink(stored.drop("_row"), merged, max_removed)
    return _sort(merged)


def _check_shrink(
    before: pl.DataFrame, after: pl.DataFrame, max_removed: int
) -> None:
    removed = before.join(after, on=_IDENTITY, how="anti", nulls_equal=True)
    if removed.is_empty():
        return
    for row in removed.select("Datum", "Institut").iter_rows():
        logger.warning("Poll no longer listed on wahlrecht.de: %s %s", *row)
    counts = removed.group_by("Institut").len()
    too_many = counts.filter(pl.col("len") > max_removed)
    if not too_many.is_empty():
        raise ShrinkError(
            "Crawl would drop stored polls: "
            + ", ".join(f"{i}: {n}" for i, n in too_many.iter_rows())
            + ". A page has probably moved; add it to sources.py."
        )


def _sort(polls: pl.DataFrame) -> pl.DataFrame:
    return polls.sort("Datum", "Institut", "Beginn", "Befragte")


def merge_elections(
    stored: pl.DataFrame | None, fresh: pl.DataFrame
) -> pl.DataFrame:
    """Union of stored and fresh election results, fresh values winning."""
    frames = [fresh] if stored is None else [stored, fresh]
    return (
        pl.concat(frames)
        .unique("Datum", keep="last", maintain_order=True)
        .sort("Datum")
    )


def to_long(polls: pl.DataFrame) -> pl.DataFrame:
    """One row per poll and party, without parties a poll does not report."""
    return (
        polls.with_columns(fieldwork_midpoint())
        .unpivot(
            index=["Datum", "Mitte", "Institut", "Befragte", "Methode"],
            on=[*PARTIES, "Sonstige"],
            variable_name="Partei",
            value_name="Anteil",
        )
        .drop_nulls("Anteil")
        .sort("Datum", "Institut", "Partei")
    )


def read_polls(data_dir: Path) -> pl.DataFrame | None:
    """Read the stored polls, or return ``None`` if there are none yet."""
    path = data_dir / POLLS_FILE
    return pl.read_csv(path, schema=POLL_SCHEMA) if path.exists() else None


def read_elections(data_dir: Path) -> pl.DataFrame | None:
    """Read the stored election results, or return ``None`` if none exist."""
    path = data_dir / ELECTIONS_FILE
    return pl.read_csv(path, schema=ELECTION_SCHEMA) if path.exists() else None


def write(data_dir: Path, polls: pl.DataFrame, elections: pl.DataFrame) -> None:
    """Write wide polls, long polls and election results as CSV."""
    data_dir.mkdir(parents=True, exist_ok=True)
    polls.write_csv(data_dir / POLLS_FILE)
    to_long(polls).write_csv(data_dir / POLLS_LONG_FILE)
    elections.write_csv(data_dir / ELECTIONS_FILE)
