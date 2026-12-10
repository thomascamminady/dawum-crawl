"""Download and parse all configured pages."""

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass

import polars as pl
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from wahlrecht_crawl.parse import ELECTION_SCHEMA, PARTIES, parse_page
from wahlrecht_crawl.sources import SOURCES, Source

logger = logging.getLogger(__name__)

USER_AGENT = "wahlrecht-crawl (+https://github.com/thomascamminady/wahlrecht-crawl; weekly)"

Fetch = Callable[[str], bytes]


@dataclass(frozen=True, slots=True)
class Crawl:
    """Result of one crawl over all sources."""

    polls: pl.DataFrame
    elections: pl.DataFrame


def make_session() -> requests.Session:
    """HTTP session with retries on transient errors."""
    retry = Retry(
        total=4,
        backoff_factor=5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
    )
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def http_fetcher(timeout: float = 30.0) -> Fetch:
    """Return a function that downloads a page and fails on HTTP errors."""
    session = make_session()

    def fetch(url: str) -> bytes:
        response = session.get(url, timeout=timeout)
        response.raise_for_status()
        return response.content

    return fetch


def combine_elections(frames: Sequence[pl.DataFrame]) -> pl.DataFrame:
    """Merge election results listed on several pages into one row each.

    Pages agree on the parties they list separately; for every party the
    most common value across pages is kept.
    """
    elections = pl.concat(frames)
    if elections.is_empty():
        return pl.DataFrame(schema=ELECTION_SCHEMA)
    return (
        elections.group_by("Datum")
        .agg(
            pl.col(party).drop_nulls().mode().sort().first()
            for party in PARTIES
        )
        .sort("Datum")
    )


def crawl(
    sources: Sequence[Source] = SOURCES,
    fetch: Fetch | None = None,
    delay: float = 1.0,
) -> Crawl:
    """Download and parse every source page.

    Raises if any page cannot be downloaded or parsed, so that a broken run
    never overwrites good data.
    """
    fetch = fetch or http_fetcher()
    polls = []
    elections = []
    for i, source in enumerate(sources):
        if i and delay:
            time.sleep(delay)
        page = parse_page(fetch(source.url), source.institute, source.url)
        logger.info("%-60s %4d polls", source.url, page.polls.height)
        polls.append(page.polls)
        elections.append(page.elections)
    return Crawl(polls=pl.concat(polls), elections=combine_elections(elections))
