from datetime import date

import polars as pl
import pytest

from wahlrecht_crawl.parse import (
    PageFormatError,
    parse_page,
    parse_period,
    parse_sample,
    parse_share,
    parse_sonstige,
)


def poll(page, day: date) -> dict:
    return page.polls.filter(pl.col("Datum") == day).row(0, named=True)


def test_bsw_and_fw_come_from_their_own_columns(fixture_html):
    page = parse_page(fixture_html("insa.htm"), "INSA", "insa")
    assert poll(page, date(2026, 12, 5))["BSW"] == 3.0
    gms = parse_page(fixture_html("gms.htm"), "GMS", "gms")
    row = poll(gms, date(2026, 12, 7))
    assert (row["FW"], row["BSW"]) == (1.0, 2.0)


def test_not_reported_is_null_not_zero(fixture_html):
    page = parse_page(fixture_html("forsa.htm"), "Forsa", "forsa")
    row = poll(page, date(2024, 9, 24))
    assert row["LINKE"] is None
    assert row["FW"] is None
    assert row["BSW"] == 7.0
    assert poll(page, date(2026, 6, 2))["Nichtwähler/Unentschl."] is None


def test_shares_sum_to_100(fixture_html):
    page = parse_page(fixture_html("insa.htm"), "INSA", "insa")
    parties = [
        c
        for c in page.polls.columns
        if c
        in {
            "CDU/CSU",
            "SPD",
            "GRÜNE",
            "FDP",
            "LINKE",
            "AfD",
            "FW",
            "BSW",
            "PIRATEN",
            "Sonstige",
        }
    ]
    totals = page.polls.select(pl.sum_horizontal(parties)).to_series()
    assert totals.to_list() == [100.0, 100.0]


def test_parties_inside_sonstige_cell(fixture_html):
    page = parse_page(fixture_html("forsa.htm"), "Forsa", "forsa")
    row = poll(page, date(2013, 11, 27))
    assert (row["PIRATEN"], row["Sonstige"]) == (3.0, 5.0)


def test_sample_method_and_period(fixture_html):
    page = parse_page(fixture_html("insa.htm"), "INSA", "insa")
    row = poll(page, date(2026, 12, 5))
    assert (row["Befragte"], row["Methode"]) == (1199, "TOM")
    assert (row["Beginn"], row["Ende"]) == (
        date(2026, 11, 30),
        date(2026, 12, 4),
    )


def test_election_rows_are_separate(fixture_html):
    page = parse_page(fixture_html("forsa.htm"), "Forsa", "forsa")
    assert date(2013, 9, 22) not in page.polls["Datum"].to_list()
    election = page.elections.row(0, named=True)
    assert election["Datum"] == date(2013, 9, 22)
    assert (election["CDU/CSU"], election["PIRATEN"]) == (41.5, 2.2)


def test_note_rows_are_skipped(fixture_html):
    page = parse_page(fixture_html("insa_2017.htm"), "INSA", "insa/2017")
    assert page.polls["Datum"].to_list() == [date(2017, 9, 22)]
    assert page.elections["PIRATEN"].to_list() == [2.2]


def test_missing_spacer_header_is_aligned(fixture_html):
    page = parse_page(fixture_html("politbarometer_2017.htm"), "FGW", "pb")
    row = poll(page, date(2017, 9, 21))
    assert (row["AfD"], row["Sonstige"], row["Befragte"]) == (11.0, 5.0, 1725)


def test_approximate_and_unknown_sample_size(fixture_html):
    page = parse_page(fixture_html("allensbach_2017.htm"), "Allensbach", "a")
    assert poll(page, date(2015, 10, 20))["Befragte"] == 1400
    assert poll(page, date(2014, 11, 19))["Befragte"] is None


def test_unknown_column_fails_loudly(fixture_html):
    html = fixture_html("insa.htm").replace(b">BSW<", b">XYZ<")
    with pytest.raises(PageFormatError, match="unknown columns"):
        parse_page(html, "INSA", "insa")


def test_garbage_share_fails_loudly(fixture_html):
    html = fixture_html("insa.htm").replace(
        b"<td>3 %</td>", b"<td>3 % *</td>", 1
    )
    with pytest.raises(PageFormatError, match="not a percentage"):
        parse_page(html, "INSA", "insa")


def test_missing_table_fails_loudly():
    with pytest.raises(PageFormatError, match="no poll table"):
        parse_page(b"<html><body><p>Wartung</p></body></html>", "X", "x")


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("14,5 %", 14.5),
        ("29  %", 29.0),
        ("4,98 %", 4.98),
        ("–", None),
        ("", None),
    ],
)
def test_parse_share(text, expected):
    assert parse_share(text) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("5 %", {"Sonstige": 5.0}),
        ("PIR 2,2 % Sonst. 3,1 %", {"PIRATEN": 2.2, "Sonstige": 3.1}),
        ("PIRATEN 3 % Sonst. 3 %", {"PIRATEN": 3.0, "Sonstige": 3.0}),
        ("–", {}),
    ],
)
def test_parse_sonstige(text, expected):
    assert parse_sonstige(text) == expected


@pytest.mark.parametrize("text", ["XYZ 3 % Sonst. 2 %", "5 % 3 %", "viele"])
def test_parse_sonstige_rejects_unknown_content(text):
    with pytest.raises(ValueError):
        parse_sonstige(text)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("O • 2.010", (2010, "O")),
        ("TOM • 1.199", (1199, "TOM")),
        ("2.506", (2506, None)),
        ("1018", (1018, None)),
        ("≈1.400", (1400, None)),
        ("?", (None, None)),
        ("1???", (None, None)),
        ("O • 1.???", (None, "O")),
    ],
)
def test_parse_sample(text, expected):
    assert parse_sample(text) == expected


@pytest.mark.parametrize(
    ("text", "published", "expected"),
    [
        (
            "04.12.–07.12.",
            date(2026, 12, 8),
            (date(2026, 12, 4), date(2026, 12, 7)),
        ),
        (
            "28.12.–03.01.",
            date(2026, 1, 5),
            (date(2025, 12, 28), date(2026, 1, 3)),
        ),
        ("20.04.", date(2021, 4, 20), (date(2021, 4, 20), date(2021, 4, 20))),
        (
            "01.12.–06.12",
            date(2023, 12, 8),
            (date(2023, 12, 1), date(2023, 12, 6)),
        ),
        ("", date(2023, 12, 8), (None, None)),
    ],
)
def test_parse_period(text, published, expected):
    assert parse_period(text, published) == expected
