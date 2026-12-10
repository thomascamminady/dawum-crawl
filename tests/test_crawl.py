from datetime import date

import polars as pl

from wahlrecht_crawl.crawl import combine_elections, crawl
from wahlrecht_crawl.parse import ELECTION_SCHEMA
from wahlrecht_crawl.sources import Source


def test_crawl_parses_every_source(fixture_html):
    sources = [
        Source("Forsa", "forsa.htm"),
        Source("INSA", "insa.htm"),
        Source("INSA", "insa/2017.htm"),
    ]
    files = {
        "forsa.htm": "forsa.htm",
        "insa.htm": "insa.htm",
        "insa/2017.htm": "insa_2017.htm",
    }

    def fetch(url: str) -> bytes:
        return fixture_html(files[url.split("/umfragen/")[1]])

    result = crawl(sources, fetch=fetch, delay=0)
    assert result.polls.group_by("Institut").len().sort("Institut").rows() == [
        ("Forsa", 6),
        ("INSA", 3),
    ]
    assert result.elections["Datum"].to_list() == [
        date(2013, 9, 22),
        date(2025, 2, 23),
    ]


def test_combine_elections_takes_most_common_value():
    frames = [
        pl.DataFrame(
            [{"Datum": date(2013, 9, 22), "FW": value}], schema=ELECTION_SCHEMA
        )
        for value in (1.0, 1.0, None, 1.1)
    ]
    assert combine_elections(frames)["FW"].to_list() == [1.0]
