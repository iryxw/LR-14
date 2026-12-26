"""Проверки заданий 4–7 без обращения к сети."""

from datetime import date
import json

import polars as pl
from polars.testing import assert_frame_equal
import pytest

from python.analyzer import (
    RAW_SCHEMA,
    CleaningStats,
    aggregate_rates,
    analyze,
    clean_rates,
    describe_raw,
    load_rates,
    main,
)


def record(**changes):
    row = {
        "date": "2025-01-10",
        "currency_id": "R01235",
        "currency": "USD",
        "nominal": 1,
        "value": "100.0000",
        "source": "CBR",
    }
    return row | changes


def write_jsonl(path, rows):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    return path


def frame(rows):
    return pl.from_dicts(rows, schema=RAW_SCHEMA, strict=False)


@pytest.mark.parametrize(
    "currency,currency_id,nominal,value,expected",
    [
        ("USD", "R01235", 1, "100.0000", 100.0),
        ("JPY", "R01820", 100, "64.6063", 0.646063),
        ("AMD", "R01060", 100, "25.3900", 0.2539),
    ],
)
def test_normalization_preserves_nominal(currency, currency_id, nominal, value, expected):
    raw = frame([record(currency=currency, currency_id=currency_id, nominal=nominal, value=value)])
    cleaned, stats = clean_rates(raw)
    assert stats == CleaningStats(1, 0, 0, 0, 1)
    assert cleaned.schema["date"] == pl.Date
    assert cleaned.schema["nominal"] == pl.Int64
    assert cleaned.schema["value"] == pl.Float64
    row = cleaned.row(0, named=True)
    assert row["date"] == date(2025, 1, 10)
    assert row["nominal"] == nominal
    assert row["value"] == pytest.approx(float(value))
    assert row["rate_per_unit"] == pytest.approx(expected)


@pytest.mark.parametrize("field", list(RAW_SCHEMA))
@pytest.mark.parametrize("missing", [None, "", "  "])
def test_missing_values_are_removed(field, missing):
    cleaned, stats = clean_rates(frame([record(**{field: missing}), record(date="2025-01-11")]))
    assert cleaned.height == 1
    assert stats == CleaningStats(2, 1, 0, 0, 1)


@pytest.mark.parametrize(
    "changes",
    [
        {"date": "2025-02-30"},
        {"date": "10.01.2025"},
        {"nominal": 0},
        {"nominal": -100},
        {"nominal": "1.5"},
        {"nominal": "9999999999999999999999999"},
        {"nominal": True},
        {"value": "bad"},
        {"value": "0.0000"},
        {"value": "-10.0000"},
        {"value": "NaN"},
        {"value": "inf"},
        {"value": "1,2345"},
        {"value": "9" * 400 + ".0"},
        {"currency": "BAD"},
        {"currency_id": "R01820"},
        {"source": "OTHER"},
    ],
)
def test_invalid_values_are_removed(changes):
    cleaned, stats = clean_rates(frame([record(**changes), record(date="2025-01-11")]))
    assert cleaned.height == 1
    assert stats == CleaningStats(2, 0, 1, 0, 1)


def test_duplicates_keep_first_valid_record():
    raw = frame([
        record(value="bad"),
        record(value="100.0000"),
        record(value="101.0000"),
        record(currency="EUR", currency_id="R01239", value="105.0000"),
        record(date="2025-01-11", value="99.0000"),
    ])
    cleaned, stats = clean_rates(raw)
    assert stats == CleaningStats(5, 0, 1, 1, 3)
    usd = cleaned.filter((pl.col("currency") == "USD") & (pl.col("date") == date(2025, 1, 10)))
    assert usd["value"].item() == 100.0


def test_statistics_are_disjoint():
    cleaned, stats = clean_rates(frame([record(value=None), record(value="bad"), record(), record()]))
    assert stats == CleaningStats(4, 1, 1, 1, 1)
    assert stats.input_rows == stats.missing_rows + stats.invalid_rows + stats.duplicate_rows + stats.output_rows
    assert cleaned.null_count().row(0) == (0,) * cleaned.width


def test_load_and_describe(tmp_path, capsys):
    path = write_jsonl(tmp_path / "rates.jsonl", [record(), record(value=None), record(date="2025-01-11")])
    raw = load_rates(path)
    assert raw.height == 3
    assert raw.schema == RAW_SCHEMA
    assert raw["nominal"].to_list() == ["1", "1", "1"]
    assert raw["value"].null_count() == 1
    describe_raw(raw)
    output = capsys.readouterr().out
    assert "Первые 5 строк" in output
    assert "Типы данных" in output
    assert "Количество строк: 3" in output
    assert "Количество пропусков" in output


def test_absent_fields_become_nulls(tmp_path):
    row = record()
    del row["nominal"]
    raw = load_rates(write_jsonl(tmp_path / "missing.jsonl", [row]))
    cleaned, stats = clean_rates(raw)
    assert cleaned.is_empty()
    assert stats.missing_rows == 1


def test_absent_column_in_dataframe():
    raw = pl.DataFrame({"currency": ["USD"]})
    cleaned, stats = clean_rates(raw)
    assert cleaned.is_empty()
    assert stats.missing_rows == 1


def test_invalid_json_is_reported(tmp_path):
    path = tmp_path / "invalid.jsonl"
    path.write_text('{"date":\n', encoding="utf-8")
    with pytest.raises(pl.exceptions.PolarsError):
        load_rates(path)


def test_aggregates():
    cleaned, _ = clean_rates(frame([
        record(value="100.0000"),
        record(date="2025-01-11", value="90.0000"),
        record(currency="JPY", currency_id="R01820", nominal=100, value="60.0000"),
    ]))
    summary = aggregate_rates(cleaned)
    assert summary["currency"].to_list() == ["JPY", "USD"]
    usd = summary.filter(pl.col("currency") == "USD").row(0, named=True)
    assert usd == {"currency": "USD", "SUM": 190.0, "AVG": 95.0, "MIN": 90.0, "MAX": 100.0, "COUNT": 2}
    assert summary.filter(pl.col("currency") == "JPY")["SUM"].item() == pytest.approx(0.6)


def test_parquet_roundtrip(tmp_path):
    source = write_jsonl(tmp_path / "rates.jsonl", [record(), record(), record(value=None)])
    source_bytes = source.read_bytes()
    target = tmp_path / "processed" / "rates.parquet"
    stats, summary = analyze(source, target)
    expected, _ = clean_rates(load_rates(source))
    restored = pl.read_parquet(target)
    assert_frame_equal(restored, expected)
    assert stats == CleaningStats(3, 1, 0, 1, 1)
    assert summary["COUNT"].item() == 1
    assert list(target.parent.iterdir()) == [target]
    assert target.stat().st_size > 0
    assert source.read_bytes() == source_bytes


@pytest.mark.parametrize("rows", [[], [record(value="bad")]])
def test_empty_result_does_not_create_parquet(tmp_path, rows):
    source = write_jsonl(tmp_path / "empty.jsonl", rows)
    target = tmp_path / "out.parquet"
    with pytest.raises(ValueError, match="не осталось"):
        analyze(source, target)
    assert not target.exists()


def test_reject_same_input_output(tmp_path):
    source = write_jsonl(tmp_path / "rates.jsonl", [record()])
    before = source.read_bytes()
    with pytest.raises(ValueError, match="различаться"):
        analyze(source, source)
    assert source.read_bytes() == before


def test_main_handles_missing_input(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", ["analyzer", "--input", str(tmp_path / "absent.jsonl")])
    assert main() == 1
    assert "Ошибка анализа" in capsys.readouterr().err
