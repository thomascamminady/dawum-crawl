"""Parse the poll tables of wahlrecht.de into polars data frames.

Every value that ends up in a vote-share column must parse exactly, otherwise
a :class:`PageFormatError` is raised: a failing weekly run is better than
silently wrong data. Metadata (sample size, fieldwork period) degrades to
null with a warning instead.
"""

import logging
import re
from dataclasses import dataclass
from datetime import date, datetime

import polars as pl
from bs4 import BeautifulSoup, Tag

logger = logging.getLogger(__name__)

PARTIES: tuple[str, ...] = (
    "CDU/CSU",
    "SPD",
    "GRÜNE",
    "FDP",
    "LINKE",
    "AfD",
    "FW",
    "BSW",
    "PIRATEN",
)
NONVOTERS = "Nichtwähler/Unentschl."
SHARE_COLUMNS: tuple[str, ...] = (*PARTIES, "Sonstige", NONVOTERS)
KNOWN_HEADERS = frozenset({*SHARE_COLUMNS, "Datum", "Befragte", "Zeitraum"})

# Labels used for parties that are listed inside the "Sonstige" cell,
# e.g. "PIR 3 % Sonst. 5 %".
SONSTIGE_LABELS: dict[str, str] = {
    **{party: party for party in PARTIES},
    "PIR": "PIRATEN",
    "Sonst.": "Sonstige",
    "Sonstige": "Sonstige",
}

POLL_SCHEMA = pl.Schema(
    {
        "Datum": pl.Date(),
        "Institut": pl.String(),
        **{column: pl.Float64() for column in SHARE_COLUMNS},
        "Befragte": pl.Int64(),
        "Methode": pl.String(),
        "Beginn": pl.Date(),
        "Ende": pl.Date(),
        "Quelle": pl.String(),
    }
)
ELECTION_SCHEMA = pl.Schema(
    {"Datum": pl.Date(), **{party: pl.Float64() for party in PARTIES}}
)

_MISSING = frozenset({"", "–", "—", "-"})
_PERCENT = re.compile(r"(\d+(?:,\d+)?)%")
_LABELLED_SHARE = re.compile(r"([^\d\s]+)?\s*(\d+(?:,\d+)?)\s*%")
_METHOD = re.compile(r"(?:([A-Z]+)\s*•\s*)?(.*)")
_SAMPLE_SIZE = re.compile(r"≈?\s*(\d+(?:\.\d{3})*)")
_PERIOD = re.compile(
    r"(\d{1,2})\.(\d{1,2})\.?(?:\s*[–-]\s*(\d{1,2})\.(\d{1,2})\.?)?"
)


class PageFormatError(ValueError):
    """A poll page does not have the expected structure."""


@dataclass(frozen=True, slots=True)
class ParsedPage:
    """Polls and election results found on one page."""

    polls: pl.DataFrame
    elections: pl.DataFrame


@dataclass(frozen=True, slots=True)
class _Cell:
    text: str
    colspan: int


def parse_share(text: str) -> float | None:
    """Parse a vote share such as ``"14,5 %"``.

    Returns ``None`` for cells that mark a party as not reported (``"–"`` or
    empty). Raises ``ValueError`` for anything else that is not a percentage.
    """
    compact = re.sub(r"\s+", "", text)
    if compact in _MISSING:
        return None
    match = _PERCENT.fullmatch(compact)
    if match is None:
        raise ValueError(f"not a percentage: {text!r}")
    return float(match.group(1).replace(",", "."))


def parse_sonstige(text: str) -> dict[str, float]:
    """Split a "Sonstige" cell into its parts.

    Older polls list small parties inside this cell, e.g.
    ``"PIR 3 % Sonst. 5 %"`` becomes ``{"PIRATEN": 3.0, "Sonstige": 5.0}``.
    A plain ``"5 %"`` becomes ``{"Sonstige": 5.0}``.
    """
    if re.sub(r"\s+", "", text) in _MISSING:
        return {}
    parts = _LABELLED_SHARE.findall(text)
    if not parts or _LABELLED_SHARE.sub("", text).strip():
        raise ValueError(f"cannot parse Sonstige cell: {text!r}")
    if len(parts) == 1 and not parts[0][0]:
        return {"Sonstige": float(parts[0][1].replace(",", "."))}
    result: dict[str, float] = {}
    for label, value in parts:
        party = SONSTIGE_LABELS.get(label)
        if party is None or party in result:
            raise ValueError(f"unexpected label {label!r} in {text!r}")
        result[party] = float(value.replace(",", "."))
    return result


def parse_sample(text: str) -> tuple[int | None, str | None]:
    """Parse the "Befragte" cell into sample size and survey method.

    ``"TOM • 1.199"`` becomes ``(1199, "TOM")``, ``"2.506"`` becomes
    ``(2506, None)`` and ``"≈1.400"`` becomes ``(1400, None)``. Unknown
    sizes such as ``"?"`` or the placeholder ``"1???"`` that wahlrecht.de
    shows until the institute publishes the number become ``None``.
    """
    match = _METHOD.fullmatch(text.strip())
    method, rest = match.groups() if match else (None, text.strip())
    size = _SAMPLE_SIZE.fullmatch(rest)
    if size is not None:
        return int(size.group(1).replace(".", "")), method
    if rest and rest != "?":
        logger.warning("Unknown sample size %r", text)
    return None, method


def _closest_date(day: int, month: int, anchor: date) -> date | None:
    candidates = []
    for year in (anchor.year - 1, anchor.year, anchor.year + 1):
        try:
            candidates.append(date(year, month, day))
        except ValueError:
            continue
    if not candidates:
        return None
    return min(candidates, key=lambda d: abs((d - anchor).days))


def parse_period(text: str, published: date) -> tuple[date | None, date | None]:
    """Parse the fieldwork period, e.g. ``"28.12.–03.01."``.

    The page gives day and month only. The year is chosen so that the end
    of fieldwork is closest to the publication date and the start is closest
    to the end, which handles periods that span New Year.
    """
    match = _PERIOD.fullmatch(text.strip())
    if match is None:
        if text.strip():
            logger.warning("Unrecognised fieldwork period %r", text)
        return None, None
    start_day, start_month, end_day, end_month = match.groups()
    end_day = end_day or start_day
    end_month = end_month or start_month
    end = _closest_date(int(end_day), int(end_month), published)
    if end is None:
        logger.warning("Invalid fieldwork period %r", text)
        return None, None
    start = _closest_date(int(start_day), int(start_month), end)
    return start, end


def _parse_date(text: str) -> date:
    try:
        return datetime.strptime(text.strip(), "%d.%m.%Y").date()
    except ValueError:
        raise ValueError(f"not a date: {text!r}") from None


def _cells(row: Tag) -> list[_Cell]:
    cells = []
    for cell in row.select(":scope > td, :scope > th"):
        raw = cell.get("colspan")
        colspan = int(raw) if isinstance(raw, str) and raw.isdigit() else 1
        cells.append(_Cell(cell.get_text(" ", strip=True), colspan))
    return cells


def _expand(cells: list[_Cell]) -> list[str]:
    values: list[str] = []
    for cell in cells:
        values.extend([cell.text] + [""] * (cell.colspan - 1))
    return values


def _map_columns(
    headers: list[str], rows: list[list[_Cell]], source: str
) -> tuple[dict[int, str], int]:
    """Assign header names to data column indices.

    Spacer columns have an empty header and empty cells. Some pages omit
    the header cell of a spacer column, so names are matched to the columns
    that contain data instead of matching positions one to one.
    """
    regular = [_expand(row) for row in rows if all(c.colspan == 1 for c in row)]
    if not regular:
        raise PageFormatError(f"{source}: table has no regular rows")
    width = max(len(row) for row in regular)
    if any(len(row) != width for row in regular):
        raise PageFormatError(f"{source}: rows differ in length")
    used = [i for i in range(width) if any(row[i] for row in regular)]
    names = ["Datum", *(h for h in headers[1:] if h)]
    if len(used) != len(names) or used[0] != 0:
        raise PageFormatError(
            f"{source}: cannot align headers {names} with data columns {used}"
        )
    unknown = sorted(set(names) - KNOWN_HEADERS)
    if unknown:
        raise PageFormatError(f"{source}: unknown columns {unknown}")
    return dict(zip(used, names, strict=True)), width


def _shares(record: dict[str, str]) -> dict[str, float | None]:
    shares: dict[str, float | None] = dict.fromkeys(SHARE_COLUMNS)
    for column in SHARE_COLUMNS:
        if column in record and column != "Sonstige":
            shares[column] = parse_share(record[column])
    for party, value in parse_sonstige(record.get("Sonstige", "")).items():
        if shares[party] is not None:
            raise ValueError(f"{party} is listed twice")
        shares[party] = value
    return shares


def _poll(
    record: dict[str, str], institute: str, source: str
) -> dict[str, object]:
    published = _parse_date(record["Datum"])
    size, method = parse_sample(record.get("Befragte", ""))
    start, end = parse_period(record.get("Zeitraum", ""), published)
    return {
        "Datum": published,
        "Institut": institute,
        **_shares(record),
        "Befragte": size,
        "Methode": method,
        "Beginn": start,
        "Ende": end,
        "Quelle": source,
    }


def _election(record: dict[str, str]) -> dict[str, object]:
    shares = _shares(record)
    return {
        "Datum": _parse_date(record["Datum"]),
        **{party: shares[party] for party in PARTIES},
    }


def parse_page(html: str | bytes, institute: str, source: str) -> ParsedPage:
    """Parse one poll table page of wahlrecht.de.

    Parameters
    ----------
    html
        Raw page content.
    institute
        Value for the ``Institut`` column.
    source
        URL of the page, written to the ``Quelle`` column and used in errors.

    Returns
    -------
    ParsedPage
        Polls (one row per poll) and federal election results listed on the
        page. Parties a poll does not report are null, never zero.
    """
    soup = BeautifulSoup(html, "html.parser")
    table = soup.select_one("body > table")
    if table is None:
        raise PageFormatError(f"{source}: no poll table found")
    headers = [
        th.get_text("", strip=True) for th in table.select("thead > tr > th")
    ]
    rows = [cells for tr in table.select("tbody > tr") if (cells := _cells(tr))]
    columns, width = _map_columns(headers, rows, source)

    polls: list[dict[str, object]] = []
    elections: list[dict[str, object]] = []
    for cells in rows:
        values = _expand(cells)
        if any(c.colspan > 2 for c in cells):
            logger.info("%s: skipping note row %s", source, values[0])
            continue
        if len(values) != width:
            raise PageFormatError(f"{source}: row {values[0]!r} has bad width")
        record = {name: values[i] for i, name in columns.items()}
        try:
            if "wahl" in record.get("Befragte", "").lower():
                elections.append(_election(record))
            else:
                polls.append(_poll(record, institute, source))
        except ValueError as error:
            raise PageFormatError(
                f"{source}, row {values[0]!r}: {error}"
            ) from error
    if not polls:
        raise PageFormatError(f"{source}: no polls found")
    return ParsedPage(
        polls=pl.DataFrame(polls, schema=POLL_SCHEMA),
        elections=pl.DataFrame(elections, schema=ELECTION_SCHEMA),
    )


def fieldwork_midpoint() -> pl.Expr:
    """Midpoint of the fieldwork period, falling back to the publication date."""
    half = (pl.col("Ende") - pl.col("Beginn")).dt.total_days() // 2
    midpoint = pl.col("Beginn") + pl.duration(days=half)
    return midpoint.fill_null(pl.col("Datum")).alias("Mitte")
