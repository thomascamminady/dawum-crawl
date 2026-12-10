"""Pages on wahlrecht.de that hold the federal poll tables."""

from dataclasses import dataclass

BASE_URL = "https://www.wahlrecht.de/umfragen/"


@dataclass(frozen=True, slots=True)
class Source:
    """One poll table page on wahlrecht.de.

    Parameters
    ----------
    institute
        Name of the polling institute, written to the ``Institut`` column.
    path
        Path of the page relative to :data:`BASE_URL`.
    """

    institute: str
    path: str

    @property
    def url(self) -> str:
        """Absolute URL of the page."""
        return BASE_URL + self.path


# The current page of every institute plus the archive pages needed to cover
# all polls since the federal election of 22 September 2013. After each
# election wahlrecht.de moves older polls of some institutes to an archive
# page, so a new archive page has to be added here when that happens. The
# merge in `store.py` keeps polls that disappear in the meantime.
SOURCES: tuple[Source, ...] = (
    Source("Allensbach", "allensbach.htm"),
    Source("Allensbach", "allensbach/2017.htm"),
    Source("Verian (Emnid)", "emnid.htm"),
    Source("Forsa", "forsa.htm"),
    Source("Forschungsgruppe Wahlen", "politbarometer.htm"),
    Source("Forschungsgruppe Wahlen", "politbarometer/politbarometer-2017.htm"),
    Source("GMS", "gms.htm"),
    Source("GMS", "gms/projektion-2017.htm"),
    Source("Infratest dimap", "dimap.htm"),
    Source("INSA", "insa.htm"),
    Source("INSA", "insa/2025.htm"),
    Source("INSA", "insa/2021.htm"),
    Source("INSA", "insa/2017.htm"),
    Source("YouGov", "yougov.htm"),
)
