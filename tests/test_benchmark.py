"""Эквивалентность запросов и методика измерений задания 8."""

from datetime import date

import duckdb
import polars as pl
import pytest

from python import benchmark as module


@pytest.fixture
def parquet(tmp_path):
    path = tmp_path / "rates' sample.parquet"
    pl.DataFrame({
        "date": [date(2024, 12, 31), date(2025, 1, 1), date(2025, 12, 31), date(2025, 6, 1), date(2025, 6, 2), date(2025, 6, 3), date(2025, 6, 4), date(2026, 1, 1)],
        "currency": ["USD", "USD", "USD", "EUR", "JPY", "AMD", "GBP", "USD"],
        "rate_per_unit": [999.0, 100.0, 90.0, 110.0, 0.6, 0.6, -1.0, 999.0],
    }).write_parquet(path)
    return path


def test_equivalent_queries_filter_group_sort(parquet):
    with duckdb.connect(config={"threads": 1}) as connection:
        sql_rows = module.query_duckdb(connection, parquet)
    polars_rows = module.query_polars(parquet)
    module.verify_results(sql_rows, polars_rows)
    assert [row[0] for row in sql_rows] == ["EUR", "USD", "AMD", "JPY"]
    assert sql_rows[1] == ("USD", 190.0, 95.0, 90.0, 100.0, 2)


def test_empty_query_results(tmp_path):
    path = tmp_path / "empty.parquet"
    pl.DataFrame({"date": [date(2024, 1, 1)], "currency": ["USD"], "rate_per_unit": [1.0]}).write_parquet(path)
    with duckdb.connect() as connection:
        rows = module.query_duckdb(connection, path)
    assert rows == module.query_polars(path) == []


@pytest.mark.parametrize("other", [[], [("EUR", 1.0, 1.0, 1.0, 1.0, 1)], [("USD", 1.0, 1.0, 1.0, 1.0, 2)], [("USD", 2.0, 1.0, 1.0, 1.0, 1)]])
def test_result_mismatch_is_rejected(other):
    with pytest.raises(ValueError):
        module.verify_results([("USD", 1.0, 1.0, 1.0, 1.0, 1)], other)


def test_float_tolerance():
    module.verify_results([("USD", 0.3, 0.3, 0.3, 0.3, 1)], [("USD", 0.1 + 0.2, 0.3, 0.3, 0.3, 1)])


def test_warmups_repetitions_timing_and_order(monkeypatch, tmp_path):
    calls = []
    rows = [("USD", 1.0, 1.0, 1.0, 1.0, 1)]
    def fake_query(name):
        def execute(*args):
            calls.append(name)
            return rows
        return execute
    monkeypatch.setattr(module, "query_duckdb", fake_query("DuckDB"))
    monkeypatch.setattr(module, "query_polars", fake_query("Polars"))
    monkeypatch.setattr(module.pl, "thread_pool_size", lambda: 1)
    ticks = iter(range(120))
    monkeypatch.setattr(module, "perf_counter", lambda: next(ticks))
    result, samples = module.benchmark(tmp_path / "mock.parquet")
    assert result == rows
    assert samples == {"DuckDB": [1.0] * 30, "Polars": [1.0] * 30}
    assert calls[:6] == ["DuckDB", "Polars"] * 3
    assert calls[6:10] == ["DuckDB", "Polars", "Polars", "DuckDB"]
    assert len(calls) == 66


def test_real_benchmark_executes(parquet, monkeypatch):
    monkeypatch.setattr(module.pl, "thread_pool_size", lambda: 1)
    rows, samples = module.benchmark(parquet, repeats=2, warmups=1)
    assert len(rows) == 4
    for times in samples.values():
        assert len(times) == 2
        assert all(value > 0 for value in times)


@pytest.mark.parametrize("repeats,warmups", [(0, 1), (1, 0)])
def test_invalid_measurement_settings(tmp_path, repeats, warmups):
    with pytest.raises(ValueError):
        module.benchmark(tmp_path / "absent", repeats=repeats, warmups=warmups)


def test_thread_limit_is_enforced(tmp_path, monkeypatch):
    monkeypatch.setattr(module.pl, "thread_pool_size", lambda: 2)
    with pytest.raises(ValueError, match="POLARS_MAX_THREADS"):
        module.benchmark(tmp_path / "absent")
