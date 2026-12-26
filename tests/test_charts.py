"""Расчёт процентного изменения и создание PNG задания 9."""

from datetime import date

import polars as pl
import pytest

from python.charts import CURRENCY_NAMES, FILENAMES, prepare_rates, relative_changes, save_charts

import matplotlib.image as mpimg
import matplotlib.pyplot as plt


@pytest.fixture
def rates():
    rows = []
    for index, currency in enumerate(CURRENCY_NAMES, start=1):
        rows.extend([
            {"date": date(2025, 1, 11), "currency": currency, "rate_per_unit": index * 1.1},
            {"date": date(2025, 1, 10), "currency": currency, "rate_per_unit": float(index)},
            {"date": date(2024, 12, 31), "currency": currency, "rate_per_unit": 999.0},
        ])
    return pl.DataFrame(rows)


def test_year_filter_and_first_observation_baseline(rates):
    clean = prepare_rates(rates)
    assert clean.height == 12
    changed = relative_changes(clean)
    for currency in CURRENCY_NAMES:
        part = changed.filter(pl.col("currency") == currency)
        assert part["date"].to_list() == [date(2025, 1, 10), date(2025, 1, 11)]
        assert part["change_percent"].to_list() == pytest.approx([0.0, 10.0])


def test_png_files_are_readable_and_figures_closed(tmp_path, rates):
    source = tmp_path / "rates.parquet"
    rates.write_parquet(source)
    before = plt.get_fignums()
    output = tmp_path / "reports"
    paths = save_charts(source, output)
    assert [p.name for p in paths] == list(FILENAMES)
    assert set(output.iterdir()) == set(paths)
    assert plt.get_fignums() == before
    for path in paths:
        assert path.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
        image = mpimg.imread(path)
        assert image.shape[0] >= 600
        assert image.shape[1] >= 1000
        assert image.max() > image.min()


@pytest.mark.parametrize("bad", [0.0, -1.0, float("nan"), float("inf"), None])
def test_invalid_chart_values_rejected(rates, bad):
    invalid = rates.with_columns(pl.when(pl.col("currency") == "USD").then(pl.lit(bad, dtype=pl.Float64)).otherwise(pl.col("rate_per_unit")).alias("rate_per_unit"))
    with pytest.raises(ValueError):
        prepare_rates(invalid)


def test_missing_currency_rejected(rates):
    with pytest.raises(ValueError, match="шесть валют"):
        prepare_rates(rates.filter(pl.col("currency") != "AMD"))


def test_duplicate_chart_observations_rejected(rates):
    with pytest.raises(ValueError, match="дубликаты"):
        prepare_rates(pl.concat([rates, rates]))
