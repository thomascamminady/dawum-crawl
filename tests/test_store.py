from datetime import date

import polars as pl
import pytest

from wahlrecht_crawl.parse import POLL_SCHEMA
from wahlrecht_crawl.store import ShrinkError, merge_polls, to_long


def polls(*rows: tuple[str, date, float, str]) -> pl.DataFrame:
    records = [
        {"Datum": day, "Institut": inst, "AfD": afd, "Quelle": source}
        for inst, day, afd, source in rows
    ]
    return pl.DataFrame(records, schema=POLL_SCHEMA)


def test_first_run_returns_fresh_polls():
    fresh = polls(("INSA", date(2026, 1, 1), 25.0, "insa.htm"))
    assert merge_polls(None, fresh).height == 1


def test_polls_moved_off_the_page_are_kept():
    stored = polls(
        ("INSA", date(2024, 5, 1), 17.0, "insa.htm"),
        ("INSA", date(2026, 1, 1), 25.0, "insa.htm"),
    )
    fresh = polls(
        ("INSA", date(2026, 1, 1), 25.0, "insa.htm"),
        ("INSA", date(2026, 2, 1), 26.0, "insa.htm"),
    )
    merged = merge_polls(stored, fresh)
    assert merged["Datum"].to_list() == [
        date(2024, 5, 1),
        date(2026, 1, 1),
        date(2026, 2, 1),
    ]


def test_corrections_replace_stored_values():
    stored = polls(
        ("INSA", date(2026, 1, 1), 25.0, "insa.htm"),
        ("INSA", date(2026, 1, 8), 24.0, "insa.htm"),
    )
    fresh = polls(
        ("INSA", date(2026, 1, 1), 25.0, "insa.htm"),
        ("INSA", date(2026, 1, 8), 24.5, "insa.htm"),
    )
    assert merge_polls(stored, fresh)["AfD"].to_list() == [25.0, 24.5]


def test_same_poll_on_two_pages_is_kept_once():
    fresh = polls(
        ("INSA", date(2025, 2, 20), 21.0, "insa.htm"),
        ("INSA", date(2025, 2, 20), 21.0, "insa/2025.htm"),
    )
    assert merge_polls(None, fresh).height == 1


def test_other_institutes_are_untouched():
    stored = polls(("Forsa", date(2026, 1, 2), 26.0, "forsa.htm"))
    fresh = polls(("INSA", date(2026, 1, 1), 25.0, "insa.htm"))
    assert merge_polls(stored, fresh).height == 2


def test_mass_removal_is_refused():
    stored = polls(
        *[("INSA", date(2026, 1, d), 25.0, "insa.htm") for d in range(1, 11)]
    )
    fresh = polls(
        ("INSA", date(2026, 1, 1), 25.0, "insa.htm"),
        ("INSA", date(2026, 1, 10), 25.0, "insa.htm"),
    )
    with pytest.raises(ShrinkError, match="INSA: 8"):
        merge_polls(stored, fresh)
    assert merge_polls(stored, fresh, max_removed=8).height == 2


def test_long_format_drops_unreported_parties():
    fresh = polls(("INSA", date(2026, 1, 1), 25.0, "insa.htm"))
    long = to_long(fresh)
    assert long.select("Partei", "Anteil").rows() == [("AfD", 25.0)]
