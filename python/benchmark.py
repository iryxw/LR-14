"""Задание 8: сопоставимый анализ Parquet в DuckDB и Polars."""

from __future__ import annotations

import argparse
from datetime import date
import math
import os
from pathlib import Path
from statistics import mean, median
import sys
from time import perf_counter

# Polars создаёт пул потоков один раз; значение задаётся до первого импорта.
os.environ.setdefault("POLARS_MAX_THREADS", "1")

import duckdb
import polars as pl


SQL = """
SELECT currency,
       SUM(rate_per_unit) AS total_rate,
       AVG(rate_per_unit) AS avg_rate,
       MIN(rate_per_unit) AS min_rate,
       MAX(rate_per_unit) AS max_rate,
       COUNT(*) AS observations
FROM read_parquet(?)
WHERE date BETWEEN DATE '2025-01-01' AND DATE '2025-12-31'
  AND rate_per_unit > 0
GROUP BY currency
ORDER BY avg_rate DESC, currency ASC
"""
COLUMNS = ["currency", "total_rate", "avg_rate", "min_rate", "max_rate", "observations"]


def query_duckdb(connection: duckdb.DuckDBPyConnection, path: Path) -> list[tuple]:
    return connection.execute(SQL, [str(path)]).fetchall()


def query_polars(path: Path) -> list[tuple]:
    return (
        pl.scan_parquet(path, cache=False, glob=False)
        .filter(
            pl.col("date").is_between(date(2025, 1, 1), date(2025, 12, 31))
            & (pl.col("rate_per_unit") > 0)
        )
        .group_by("currency")
        .agg(
            pl.col("rate_per_unit").sum().alias("total_rate"),
            pl.col("rate_per_unit").mean().alias("avg_rate"),
            pl.col("rate_per_unit").min().alias("min_rate"),
            pl.col("rate_per_unit").max().alias("max_rate"),
            pl.len().alias("observations"),
        )
        .sort(["avg_rate", "currency"], descending=[True, False])
        .select(COLUMNS)
        .collect()
        .rows()
    )


def verify_results(left: list[tuple], right: list[tuple]) -> None:
    """Ключи и COUNT совпадают точно, Float64 — с допустимой погрешностью."""
    if len(left) != len(right):
        raise ValueError("Не совпадает количество групп DuckDB и Polars")
    for a, b in zip(left, right):
        if len(a) != 6 or len(b) != 6 or a[0] != b[0] or a[-1] != b[-1]:
            raise ValueError("Не совпадают ключи, порядок или COUNT DuckDB и Polars")
        if not all(math.isclose(x, y, rel_tol=1e-10, abs_tol=1e-12) for x, y in zip(a[1:5], b[1:5])):
            raise ValueError("Не совпадают численные результаты DuckDB и Polars")


def benchmark(path: Path, repeats: int = 30, warmups: int = 3) -> tuple[list[tuple], dict[str, list[float]]]:
    if repeats < 1 or warmups < 1:
        raise ValueError("Количество прогревов и повторений должно быть положительным")
    if pl.thread_pool_size() != 1:
        raise ValueError("Для сравнения запустите отдельный процесс с POLARS_MAX_THREADS=1")
    samples: dict[str, list[float]] = {"DuckDB": [], "Polars": []}
    with duckdb.connect(config={"threads": 1, "enable_external_file_cache": False}) as connection:
        queries = {"DuckDB": lambda: query_duckdb(connection, path), "Polars": lambda: query_polars(path)}
        for _ in range(warmups):
            verify_results(queries["DuckDB"](), queries["Polars"]())
        results = {}
        for iteration in range(repeats):
            # Чередование первого инструмента уменьшает влияние порядка запуска.
            order = ("DuckDB", "Polars") if iteration % 2 == 0 else ("Polars", "DuckDB")
            for name in order:
                started = perf_counter()
                results[name] = queries[name]()
                samples[name].append(perf_counter() - started)
            verify_results(results["DuckDB"], results["Polars"])
    return results["DuckDB"], samples


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path(os.getenv("PARQUET_FILE", "data/processed/rates.parquet")))
    args = parser.parse_args()
    try:
        rows, samples = benchmark(args.input)
        print("Результаты DuckDB и Polars совпадают (с допуском Float64):")
        print(pl.DataFrame(rows, schema=COLUMNS, orient="row"))
        print("Один поток, 3 прогрева, 30 повторений; чтение Parquet включено в каждый замер.")
        print("Измеряется прогретый файловый кеш ОС, без принудительного сброса.")
        for name, times in samples.items():
            print(f"{name}: среднее {mean(times) * 1000:.6f} мс; медиана {median(times) * 1000:.6f} мс")
    except (OSError, ValueError, duckdb.Error, pl.exceptions.PolarsError) as exc:
        print(f"Ошибка сравнения: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
