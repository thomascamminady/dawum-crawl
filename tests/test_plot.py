import itertools
from datetime import date, timedelta

import numpy as np
import polars as pl

from wahlrecht_crawl.parse import ELECTION_SCHEMA, POLL_SCHEMA
from wahlrecht_crawl.plot import (
    kernel_average,
    polling_average,
    save_plot,
    spread_labels,
)


def test_kernel_average_of_constant_is_constant():
    t = np.arange(0.0, 100.0, 3.0)
    grid = np.arange(10.0, 90.0)
    result = kernel_average(t, np.full_like(t, 7.0), grid)
    assert np.allclose(result, 7.0)


def test_kernel_average_leaves_gaps_open():
    t = np.array([0.0, 1.0, 2.0, 200.0, 201.0, 202.0])
    result = kernel_average(t, np.ones_like(t), np.array([1.0, 100.0]))
    assert not np.isnan(result[0])
    assert np.isnan(result[1])


def test_spread_labels_keeps_minimum_gap():
    positions = spread_labels([10.0, 10.5, 30.0, 1.0], min_gap=2.0)
    ordered = sorted(positions, reverse=True)
    assert all(a - b >= 2.0 - 1e-9 for a, b in itertools.pairwise(ordered))
    assert positions[2] == 30.0


def synthetic_polls() -> pl.DataFrame:
    start = date(2024, 1, 1)
    records = [
        {
            "Datum": start + timedelta(days=3 * i),
            "Institut": "INSA" if i % 2 else "Forsa",
            "CDU/CSU": 30.0 - i / 50,
            "AfD": 20.0 + i / 50,
            "SPD": 15.0,
            "Quelle": "x",
        }
        for i in range(250)
    ]
    return pl.DataFrame(records, schema=POLL_SCHEMA)


def test_average_is_not_smoothed_across_elections():
    average = polling_average(synthetic_polls(), [date(2025, 2, 23)])
    assert len(average["AfD"]) == 2
    assert average["BSW"] == []


def test_plot_renders(tmp_path):
    elections = pl.DataFrame(
        [
            {
                "Datum": date(2025, 2, 23),
                "CDU/CSU": 28.5,
                "AfD": 20.8,
                "SPD": 16.4,
            }
        ],
        schema=ELECTION_SCHEMA,
    )
    path = tmp_path / "polling.png"
    save_plot(synthetic_polls(), elections, path)
    assert path.stat().st_size > 10_000
