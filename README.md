# dawum-crawl

![Federal election polls since 2013](data/polling.png)

Every German federal election poll (Sonntagsfrage) listed on
[wahlrecht.de](https://www.wahlrecht.de/umfragen/) since the 2013 Bundestag
election, from eight institutes, collected weekly into CSV files.

> The name is historical: the data comes from wahlrecht.de, not from
> [DAWUM](https://dawum.de). DAWUM publishes its own poll database through an
> [API](https://dawum.de/API/) under the ODbL.

## Data

| File | Content |
| --- | --- |
| [`data/polls.csv`](https://raw.githubusercontent.com/thomascamminady/dawum-crawl/main/data/polls.csv) | One row per poll |
| [`data/polls_long.csv`](https://raw.githubusercontent.com/thomascamminady/dawum-crawl/main/data/polls_long.csv) | One row per poll and party |
| [`data/elections.csv`](https://raw.githubusercontent.com/thomascamminady/dawum-crawl/main/data/elections.csv) | Federal election results (second votes) |

Columns of `polls.csv`:

| Column | Meaning |
| --- | --- |
| `Datum` | Publication date |
| `Institut` | Polling institute |
| `CDU/CSU` … `PIRATEN`, `Sonstige` | Vote share in percent. Empty means the institute did not report the party separately (it is then included in `Sonstige`); it never means 0 %. |
| `Nichtwähler/Unentschl.` | Share of non-voters and undecided (Forsa only) |
| `Befragte` | Sample size, empty if not published |
| `Methode` | `T` telephone, `O` online panel, `TOM` mixed; empty if not given |
| `Beginn`, `Ende` | Fieldwork period |
| `Quelle` | Page the poll was read from |

`polls_long.csv` also has `Mitte`, the midpoint of the fieldwork period
(publication date if the period is unknown), which is the better time axis
for averages.

```python
import polars as pl

url = "https://raw.githubusercontent.com/thomascamminady/dawum-crawl/main/data/polls.csv"
polls = pl.read_csv(url, try_parse_dates=True, infer_schema_length=None)
```

## How it works

A GitHub Action runs every Sunday and

1. downloads the page of each institute plus the archive pages that reach
   back to 2013 (listed in [`dawum_crawl/sources.py`](dawum_crawl/sources.py)),
2. parses the tables; anything unexpected (an unknown column, a cell that is
   not a percentage) fails the run instead of writing wrong data,
3. merges the result into the stored CSV files: polls still listed on
   wahlrecht.de are replaced by their current version, polls that are no
   longer listed are kept. If more than three stored polls of one institute
   would disappear in one run, the run fails. That usually means wahlrecht.de
   moved polls to a new archive page, which then needs to be added to
   `sources.py`,
4. renders the chart and commits the files if anything changed.

In the chart, each line is a Gaussian kernel average (σ = 10 days) of all
polls placed at their fieldwork midpoint, computed separately between
elections. Dashed vertical lines mark federal elections, diamonds their
results.

## Development

```sh
uv sync
uv run dawum-crawl run      # crawl, merge and plot into data/
uv run dawum-crawl plot     # only re-render data/polling.png
uv run pytest
uv run ruff check . && uv run ruff format --check . && uv run ty check
```

The API documentation is at
[thomascamminady.github.io/dawum-crawl](https://thomascamminady.github.io/dawum-crawl).

## Credits

Poll data: [Wahlrecht.de](https://www.wahlrecht.de/umfragen/), compiled from
the publications of Allensbach, Verian (Emnid), Forsa, Forschungsgruppe Wahlen,
GMS, Infratest dimap, INSA and YouGov. The figures belong to these institutes
and their clients; please credit wahlrecht.de and the institute when you
reuse them.

The code is MIT licensed. This package was created with
[`cookiecutter`](https://github.com/audreyr/cookiecutter) and
[`thomascamminady/cookiecutter-pypackage`](https://github.com/thomascamminady/cookiecutter-pypackage).
