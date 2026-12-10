"""Command line interface: ``wahlrecht-crawl update``, ``plot`` or ``run``."""

import logging
from pathlib import Path

import fire

from wahlrecht_crawl import store
from wahlrecht_crawl.crawl import crawl
from wahlrecht_crawl.plot import save_plot

PLOT_FILE = "polling.png"


class Cli:
    """Collect federal polls from wahlrecht.de and plot them."""

    def update(self, data_dir: str = "data", max_removed: int = 3) -> None:
        """Crawl all pages and merge the result into the stored CSV files.

        Parameters
        ----------
        data_dir
            Folder with ``polls.csv``, ``polls_long.csv``, ``elections.csv``.
        max_removed
            Largest number of stored polls per institute that may disappear
            in one run before the update is aborted.
        """
        folder = Path(data_dir)
        result = crawl()
        polls = store.merge_polls(
            store.read_polls(folder), result.polls, max_removed=max_removed
        )
        elections = store.merge_elections(
            store.read_elections(folder), result.elections
        )
        store.write(folder, polls, elections)
        logging.getLogger(__name__).info(
            "Stored %d polls and %d elections", polls.height, elections.height
        )

    def plot(self, data_dir: str = "data", output: str | None = None) -> None:
        """Render the chart from the stored CSV files.

        Parameters
        ----------
        data_dir
            Folder with the stored CSV files.
        output
            PNG path, default ``<data_dir>/polling.png``.
        """
        folder = Path(data_dir)
        polls = store.read_polls(folder)
        elections = store.read_elections(folder)
        if polls is None or elections is None:
            raise FileNotFoundError(f"No stored data in {folder}; run update")
        save_plot(polls, elections, Path(output or folder / PLOT_FILE))

    def run(self, data_dir: str = "data") -> None:
        """Update the data, then render the chart."""
        self.update(data_dir)
        self.plot(data_dir)


def main() -> None:
    """Entry point of the ``wahlrecht-crawl`` command."""
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s %(name)s: %(message)s"
    )
    fire.Fire(Cli)
