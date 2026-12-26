"""Задание 9: три PNG-графика курсов валют за 2025 год."""

from __future__ import annotations

import argparse
from datetime import date
import os
from pathlib import Path
import sys

os.environ.setdefault("MPLCONFIGDIR", str(Path(__file__).resolve().parents[1] / ".matplotlib"))

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import polars as pl


CURRENCY_NAMES = {
    "USD": "Доллар США",
    "EUR": "Евро",
    "CNY": "Китайский юань",
    "GBP": "Фунт стерлингов",
    "JPY": "Японская иена",
    "AMD": "Армянский драм",
}
FILENAMES = ("rates_2025.png", "relative_change_2025.png", "usd_histogram_2025.png")


def prepare_rates(df: pl.DataFrame) -> pl.DataFrame:
    selected = df.filter(pl.col("date").is_between(date(2025, 1, 1), date(2025, 12, 31))).sort("currency", "date")
    if set(selected["currency"].unique()) != set(CURRENCY_NAMES):
        raise ValueError("Для графиков нужны все шесть валют за 2025 год")
    if selected.select(pl.any_horizontal(pl.all().is_null()).any()).item():
        raise ValueError("В данных графиков присутствуют пропуски")
    if selected.filter(~pl.col("rate_per_unit").is_finite() | (pl.col("rate_per_unit") <= 0)).height:
        raise ValueError("Курс должен быть конечным положительным числом")
    if selected.select(pl.struct("date", "currency").is_duplicated().any()).item():
        raise ValueError("В данных графиков присутствуют дубликаты")
    return selected


def relative_changes(df: pl.DataFrame) -> pl.DataFrame:
    ordered = df.sort("currency", "date")
    return ordered.with_columns(
        ((pl.col("rate_per_unit") / pl.col("rate_per_unit").first().over("currency") - 1) * 100).alias("change_percent")
    )


def format_dates(ax) -> None:
    locator = mdates.MonthLocator(interval=2)
    ax.xaxis.set_major_locator(locator)
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%m.%Y"))
    ax.grid(alpha=0.25)


def save_charts(path: Path, output_dir: Path) -> list[Path]:
    df = prepare_rates(pl.read_parquet(path, columns=["date", "currency", "rate_per_unit"]))
    output_dir.mkdir(parents=True, exist_ok=True)
    paths = [output_dir / name for name in FILENAMES]
    colors = plt.get_cmap("tab10").colors
    with plt.rc_context({"font.family": "DejaVu Sans", "font.size": 10, "axes.titlesize": 11}):
        fig, axes = plt.subplots(3, 2, figsize=(13, 11), sharex=True, layout="constrained")
        try:
            for ax, (currency, name), color in zip(axes.flat, CURRENCY_NAMES.items(), colors):
                part = df.filter(pl.col("currency") == currency)
                ax.plot(part["date"].to_list(), part["rate_per_unit"].to_list(), color=color, label=f"{name} ({currency})")
                ax.set_title(f"{name} ({currency})")
                ax.set_ylabel("Рублей за 1 единицу")
                ax.legend(fontsize=8, loc="best")
                format_dates(ax)
            for ax in axes[-1]:
                ax.set_xlabel("Дата действия курса")
            fig.suptitle("Курсы шести валют за 2025 год — ЦБ РФ\nРаздельные шкалы; стоимость одной единицы валюты")
            fig.savefig(paths[0], dpi=150)
        finally:
            plt.close(fig)

        fig, ax = plt.subplots(figsize=(13, 6), layout="constrained")
        try:
            changes = relative_changes(df)
            for (currency, name), color in zip(CURRENCY_NAMES.items(), colors):
                part = changes.filter(pl.col("currency") == currency)
                ax.plot(part["date"].to_list(), part["change_percent"].to_list(), color=color, label=f"{name} ({currency})")
            ax.axhline(0, color="gray", linestyle="--", linewidth=0.8)
            ax.set_title("Изменение курсов относительно первого наблюдения каждой валюты в 2025 году")
            ax.set_ylabel("Изменение, %")
            ax.set_xlabel("Дата действия курса")
            ax.legend(loc="best", ncols=2, fontsize=9)
            format_dates(ax)
            fig.savefig(paths[1], dpi=150)
        finally:
            plt.close(fig)

        fig, ax = plt.subplots(figsize=(10, 6), layout="constrained")
        try:
            usd = df.filter(pl.col("currency") == "USD")
            ax.hist(usd["rate_per_unit"].to_list(), bins=20, color=colors[0], edgecolor="white", label=f"Доллар США (USD), наблюдений: {usd.height}")
            ax.set_title("Распределение курса доллара США за 2025 год — ЦБ РФ")
            ax.set_xlabel("Рублей за 1 доллар США")
            ax.set_ylabel("Количество наблюдений")
            ax.grid(axis="y", alpha=0.25)
            ax.legend()
            fig.savefig(paths[2], dpi=150)
        finally:
            plt.close(fig)
    return paths


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path(os.getenv("PARQUET_FILE", "data/processed/rates.parquet")))
    parser.add_argument("--output-dir", type=Path, default=Path(os.getenv("REPORTS_DIR", "reports")))
    args = parser.parse_args()
    try:
        for path in save_charts(args.input, args.output_dir):
            print(f"Сохранён график: {path} ({path.stat().st_size} байт)")
    except (OSError, ValueError, pl.exceptions.PolarsError) as exc:
        print(f"Ошибка визуализации: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
