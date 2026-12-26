# Лабораторная работа №14

«Разработка конвейеров обработки данных на Python и Go»

- ФИО: [указать ФИО]
- Группа: [указать группу]
- Вариант: 3
- Уровень сложности: средний
- Предметная область: сбор курсов валют

## Цель работы

Разработать ETL-конвейер с использованием Go для сбора данных и Python для очистки, анализа и визуализации.

## Реализованная система

Go-сборщик получает исторические курсы USD, EUR, CNY, GBP, JPY и AMD из официального API ЦБ РФ за 01.01.2025–31.12.2025 и записывает их в JSON Lines. Python-анализатор очищает данные через Polars, сохраняет Parquet, выполняет SQL-анализ в DuckDB и строит графики.

Получено 1482 записи, по 247 на валюту. Пропуски, некорректные записи и дубликаты в собранных данных не обнаружены. Для JPY и AMD учитывается исходный номинал 100: `rate_per_unit = value / nominal`.

## Используемые технологии

- Go: стандартная библиотека, горутины и каналы.
- Python 3.13: Polars 2.2.0, DuckDB 2.0.1, Matplotlib 3.11.2.
- JSON Lines UTF-8 и Parquet со сжатием Zstandard.
- Go testing и pytest.
- Docker Compose; многоэтапная сборка Go-образа.

Версии Python-зависимостей зафиксированы в [requirements.txt](python/requirements.txt).

## Выполненные задания среднего уровня

| № | Результат | Файл |
|---|---|---|
| 1 | Сбор курсов с параллелизмом 3, сохранение JSON Lines | [collector.go](go/collector/collector.go) |
| 2 | Буферизированный канал; запись по 100 записей или каждые 2 секунды | [collector.go](go/collector/collector.go), [main.go](go/collector/main.go) |
| 3 | SIGINT/SIGTERM, завершение обработки и запись остатка буфера | [main.go](go/collector/main.go) |
| 4 | Импорт в Polars, первые 5 строк, типы, количество строк и пропусков | [analyzer.py](python/analyzer.py) |
| 5 | Преобразование типов, удаление пропусков, ошибок и дубликатов, нормализация | [analyzer.py](python/analyzer.py) |
| 6 | SUM, AVG, MIN, MAX, COUNT по валюте | [analyzer.py](python/analyzer.py) |
| 7 | Сохранение очищенных данных в один Parquet-файл | [analyzer.py](python/analyzer.py) |
| 8 | SQL с фильтрацией, группировкой и сортировкой; сравнение с Polars | [benchmark.py](python/benchmark.py) |
| 9 | Три графика с сохранением в PNG | [charts.py](python/charts.py) |
| 10 | Описание конвейера, запуска, данных, запросов и графиков | [README.md](README.md) |

## Архитектура

```mermaid
flowchart TD
    API["API ЦБ РФ · XML"] --> Go["collector · Go: 3 работника"]
    Go --> Buffer["Канал и пакетная запись: 100 записей или 2 секунды"]
    Buffer --> JSON["JSON Lines"]
    JSON --> Clean["analyzer · Python: импорт и очистка Polars"]
    Clean --> Summary["Агрегаты по валюте"]
    Clean --> Parquet["Один Parquet-файл"]
    Parquet --> Duck["DuckDB · SQL"]
    Parquet --> Polars["Polars · эквивалентный запрос"]
    Duck --> Compare["Проверка результатов и замеры времени"]
    Polars --> Compare
    Parquet --> Plot["Matplotlib"]
    Plot --> PNG["Три PNG в reports"]
```

Compose запускает `analyzer` после успешного завершения `collector`. Компоненты обмениваются файлами через общий каталог данных.

## Структура проекта

```text
lab14/
├── go/collector/          # Go-сборщик, тесты и Dockerfile
├── python/
│   ├── analyzer.py        # Очистка, агрегаты и Parquet
│   ├── benchmark.py       # DuckDB и сравнение с Polars
│   ├── charts.py          # Графики Matplotlib
│   ├── requirements.txt
│   └── Dockerfile
├── tests/                 # Python-тесты
├── docs/data_contract.md  # Формат данных и правила очистки
├── data/                  # Генерируемые JSONL и Parquet
├── reports/               # Три графика
├── docker-compose.yml
├── .env.example
├── pytest.ini
├── PROMPT_LOG.md
└── README.md
```

## Запуск

Нужны Docker Engine с Linux-контейнерами, Docker Compose и доступ в интернет. Из корня проекта:

```powershell
docker compose up --build
```

Установка Go и Python на хост и создание `.env` не требуются. Настройки по умолчанию приведены в [.env.example](.env.example). TLS проверяется с использованием CA-сертификатов.

После успешного выполнения оба контейнера имеют состояние `Exited (0)`. На хосте появляются `data/raw/rates.jsonl`, `data/processed/rates.parquet` и три PNG в `reports/`. Повторный запуск заменяет результаты без накопления записей. Удаление контейнеров и сети:

```powershell
docker compose down
```

Запуск дважды проверен из чистого Git-клона: оба сервиса завершились с кодом 0, получены 1482 уникальные записи и все выходные файлы.

## Пример данных

Одна строка исходного JSON Lines:

```json
{"date":"2025-01-10","currency_id":"R01820","currency":"JPY","nominal":100,"value":"64.6063","source":"CBR"}
```

После очистки дата имеет тип Date, номинал — Int64, стоимость и курс за единицу — Float64. В примере курс одной иены равен 0.646063 рубля. Правила обработки пропусков и дубликатов описаны в [контракте данных](docs/data_contract.md).

## SQL-анализ и производительность

Пример запроса к Parquet-файлу:

```sql
SELECT currency,
       SUM(rate_per_unit) AS total_rate,
       AVG(rate_per_unit) AS avg_rate,
       MIN(rate_per_unit) AS min_rate,
       MAX(rate_per_unit) AS max_rate,
       COUNT(*) AS observations
FROM read_parquet('data/processed/rates.parquet')
WHERE date BETWEEN DATE '2025-01-01' AND DATE '2025-12-31'
  AND rate_per_unit > 0
GROUP BY currency
ORDER BY avg_rate DESC, currency ASC;
```

Результаты DuckDB и эквивалентного запроса Polars совпали с учётом погрешности Float64. Замеры выполнены через `perf_counter`: один поток, 3 прогрева и 30 повторений с чередованием порядка. В каждый замер включено чтение одного и того же Parquet-файла с прогретым кешем ОС.

Результаты локального запуска на Windows, Python 3.13.3, 1482 строки:

| Инструмент | Среднее, мс | Медиана, мс |
|---|---:|---:|
| DuckDB | 7.931323 | 7.949500 |
| Polars | 4.807537 | 4.748700 |

В этом запуске Polars оказался быстрее. Время зависит от среды и объёма данных; сумма курсов SUM приведена по заданию и не является доходностью.

## Графики

Курсы шести валют на отдельных подграфиках с разными масштабами, в рублях за единицу:

![Курсы шести валют за 2025 год](reports/rates_2025.png)

Процентное изменение относительно первого наблюдения каждой валюты в году — 10.01.2025:

![Процентное изменение курсов](reports/relative_change_2025.png)

Распределение курса USD по 247 наблюдениям:

![Гистограмма курса доллара США](reports/usd_histogram_2025.png)

## Тестирование

Go:

```powershell
go -C go/collector test ./... -cover
```

Python, из корня проекта:

```powershell
python -m venv .venv
.venv/Scripts/python.exe -m pip install -r python/requirements.txt
$env:POLARS_MAX_THREADS = '1'
.venv/Scripts/python.exe -m pytest -q
```

По результатам предыдущих этапов: Go-тесты проходят, покрытие — 79,8%; Python — 71 пройденный тест. Проверены очистка, нормализация номинала 100, агрегаты, Parquet, совпадение запросов и создание графиков.

## Вывод

Разработан конвейер сбора и анализа курсов валют на Go и Python. Полученные данные очищены, приведены к курсу за одну единицу валюты и сохранены в Parquet. Выполнены SQL-анализ, сравнение времени обработки и визуализация результатов. Весь конвейер запускается одной командой Docker Compose.

## Источники и документация

- Методические указания к лабораторной работе №14.
- [XML API Банка России](https://www.cbr.ru/development/SXML).
- [Polars](https://docs.pola.rs/user-guide/), [DuckDB](https://duckdb.org/docs/stable/data/parquet/overview), [Matplotlib](https://matplotlib.org/stable/).
- [PROMPT_LOG.md — журнал промптов и этапов выполнения](PROMPT_LOG.md).
