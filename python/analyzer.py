"""Задания 4–7: импорт, очистка, агрегаты и Parquet на Polars."""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
import os
from pathlib import Path
import sys

import polars as pl


CURRENCY_IDS = {
    "USD": "R01235",
    "EUR": "R01239",
    "CNY": "R01375",
    "GBP": "R01035",
    "JPY": "R01820",
    "AMD": "R01060",
}
RAW_SCHEMA = {
    "date": pl.String,
    "currency_id": pl.String,
    "currency": pl.String,
    "nominal": pl.String,
    "value": pl.String,
    "source": pl.String,
}


@dataclass(frozen=True)
class CleaningStats:
    input_rows: int
    missing_rows: int
    invalid_rows: int
    duplicate_rows: int
    output_rows: int


def load_rates(path: Path) -> pl.DataFrame:
    """Читать поля как строки, чтобы проверять значения до преобразования типов."""
    if path.stat().st_size == 0:
        return pl.DataFrame(schema=RAW_SCHEMA)
    return pl.read_ndjson(path, schema=RAW_SCHEMA, ignore_errors=True)


def describe_raw(df: pl.DataFrame) -> None:
    print("Первые 5 строк исходных данных:")
    print(df.head(5))
    print("Типы данных при импорте:", dict(df.schema))
    print("Количество строк:", df.height)
    print("Количество пропусков по столбцам:")
    print(df.null_count())


def clean_rates(df: pl.DataFrame) -> tuple[pl.DataFrame, CleaningStats]:
    """Удалять пропуски и ошибки, затем оставлять первую валидную запись ключа."""
    # Дополняем отсутствующие столбцы; пустые строки считаются пропусками.
    missing_columns = [name for name in RAW_SCHEMA if name not in df.columns]
    work = df.with_columns(pl.lit(None, dtype=pl.String).alias(name) for name in missing_columns)
    work = work.select(
        pl.col(name).cast(pl.String, strict=False).str.strip_chars().replace("", None)
        for name in RAW_SCHEMA
    )
    complete = work.drop_nulls()
    missing_rows = work.height - complete.height

    valid_text = complete.filter(
        pl.col("date").str.contains(r"^\d{4}-\d{2}-\d{2}$")
        & pl.col("nominal").str.contains(r"^[0-9]+$")
        & pl.col("value").str.contains(r"^[0-9]+\.[0-9]+$")
    )
    converted = valid_text.with_columns(
        pl.col("date").str.to_date("%Y-%m-%d", strict=False),
        pl.col("nominal").cast(pl.Int64, strict=False),
        pl.col("value").cast(pl.Float64, strict=False),
    )
    expected_id = pl.col("currency").replace_strict(CURRENCY_IDS, default=None)
    valid = converted.filter(
        pl.all_horizontal(pl.all().is_not_null())
        & (pl.col("nominal") > 0)
        & (pl.col("value") > 0)
        & pl.col("value").is_finite()
        & (pl.col("currency_id") == expected_id)
        & (pl.col("source") == "CBR")
    ).with_columns((pl.col("value") / pl.col("nominal")).alias("rate_per_unit"))
    valid = valid.filter(pl.col("rate_per_unit").is_finite() & (pl.col("rate_per_unit") > 0))
    unique = valid.unique(subset=["date", "currency"], keep="first", maintain_order=True)
    stats = CleaningStats(
        input_rows=df.height,
        missing_rows=missing_rows,
        invalid_rows=complete.height - valid.height,
        duplicate_rows=valid.height - unique.height,
        output_rows=unique.height,
    )
    return unique.sort("currency", "date"), stats


def aggregate_rates(df: pl.DataFrame) -> pl.DataFrame:
    return df.group_by("currency").agg(
        pl.col("rate_per_unit").sum().alias("SUM"),
        pl.col("rate_per_unit").mean().alias("AVG"),
        pl.col("rate_per_unit").min().alias("MIN"),
        pl.col("rate_per_unit").max().alias("MAX"),
        pl.col("rate_per_unit").count().alias("COUNT"),
    ).sort("currency")


def analyze(input_path: Path, output_path: Path) -> tuple[CleaningStats, pl.DataFrame]:
    if input_path.resolve() == output_path.resolve():
        raise ValueError("Входной и выходной файлы должны различаться")
    raw = load_rates(input_path)
    describe_raw(raw)
    cleaned, stats = clean_rates(raw)
    labels = {
        "input_rows": "Исходных строк",
        "missing_rows": "Удалено строк с пропусками",
        "invalid_rows": "Удалено некорректных строк",
        "duplicate_rows": "Удалено дубликатов",
        "output_rows": "Осталось строк",
    }
    print("Статистика очистки:")
    for key, value in asdict(stats).items():
        print(f"{labels[key]}: {value}")
    if cleaned.is_empty():
        raise ValueError("После очистки не осталось пригодных данных; Parquet не записан")
    summary = aggregate_rates(cleaned)
    print("Агрегаты курса за одну единицу валюты (рубли):")
    with pl.Config(tbl_cols=7, tbl_width_chars=120, float_precision=6):
        print(summary)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    cleaned.write_parquet(output_path, compression="zstd")
    print(f"Parquet: {output_path}; размер: {output_path.stat().st_size} байт")
    return stats, summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path(os.getenv("INPUT_FILE", "data/raw/rates.jsonl")))
    parser.add_argument("--output", type=Path, default=Path(os.getenv("PARQUET_FILE", "data/processed/rates.parquet")))
    args = parser.parse_args()
    try:
        analyze(args.input, args.output)
    except (OSError, ValueError, pl.exceptions.PolarsError) as exc:
        print(f"Ошибка анализа: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
