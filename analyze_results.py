
import csv
import math
from pathlib import Path

import matplotlib.pyplot as plt


# ============================================================
# 1. НАСТРОЙКИ
# ============================================================

BASE_DIR = Path(__file__).resolve().parent
RESULTS_DIR = BASE_DIR / "results"
OUTPUT_DIR = RESULTS_DIR / "analysis"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

SUMMARY_FILES = {
    1_000_000: RESULTS_DIR / "benchmark_summary_1000000.csv",
    10_000_000: RESULTS_DIR / "benchmark_summary_10000000.csv",
}

SIZE_FILES = {
    1_000_000: RESULTS_DIR / "sizes_1000000.csv",
    10_000_000: RESULTS_DIR / "sizes_10000000.csv",
}

# Ранее полученные результаты эксперимента на 100 тыс. строк.
# Время указано в секундах.

SMALL_SIZE_RESULTS = [
    {
        "n": 100_000, "fmt": "csv",
        "metric": "full_scan", "query": "FULL_SCAN",
        "repeats": 2, "mean_sec": 0.964997,
    },
    {
        "n": 100_000, "fmt": "parquet",
        "metric": "full_scan", "query": "FULL_SCAN",
        "repeats": 2, "mean_sec": 0.418947,
    },
]

SMALL_QUERY_RESULTS = {
    "Q1_count": (0.425693, 0.221526),
    "Q2_select_2cols": (0.465689, 0.183702),
    "Q3_agg_2cols": (0.601276, 0.239873),
    "Q4_filter_selective": (0.535235, 0.252018),
    "Q5_filter_date": (0.690618, 0.291644),
    "Q6_groupby_1key": (1.258695, 0.584934),
    "Q7_groupby_2keys": (1.164738, 0.591779),
    "Q8_select_all": (1.073416, 0.313555),
}

SMALL_SIZE_DATA = [
    {
        "n": 100_000, "fmt": "csv", "files": 8,
        "size_bytes": 10_278_824, "write_sec": 9.515,
    },
    {
        "n": 100_000, "fmt": "parquet", "files": 8,
        "size_bytes": 5_931_907, "write_sec": 5.971,
    },
]

PARTITION_DATA = [
    {
        "dataset": "parquet",
        "query": "Q1_count",
        "mean_sec": 0.434680,
    },
    {
        "dataset": "parquet_partitioned",
        "query": "Q1_count",
        "mean_sec": 1.043819,
    },
    {
        "dataset": "parquet",
        "query": "Q5_filter_date",
        "mean_sec": 1.524726,
    },
    {
        "dataset": "parquet_partitioned",
        "query": "Q5_filter_date",
        "mean_sec": 0.226303,
    },
]

PARTITION_SIZE_BYTES = 550_256_004
PARTITION_FILES = 90
PARTITION_WRITE_SEC = 113.885


# ============================================================
# 2. СЛУЖЕБНЫЕ ФУНКЦИИ
# ============================================================

def read_csv(path):
    with path.open("r", encoding="utf-8-sig", newline="") as file:
        return list(csv.DictReader(file))


def write_csv(path, rows, fieldnames):
    with path.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames,
            extrasaction="ignore",
        )
        writer.writeheader()
        writer.writerows(rows)


def save_plot(filename):
    plt.tight_layout()
    plt.savefig(OUTPUT_DIR / filename, dpi=200, bbox_inches="tight")
    plt.close()
    print(f"График сохранён: {filename}")


def format_number(value, digits=3):
    return round(float(value), digits)


# ============================================================
# 3. ЗАГРУЗКА РЕЗУЛЬТАТОВ
# ============================================================

print("=" * 65)
print("ИТОГОВЫЙ АНАЛИЗ CSV И PARQUET")
print("=" * 65)

benchmark_rows = list(SMALL_SIZE_RESULTS)

for n, path in SUMMARY_FILES.items():
    if not path.exists():
        raise FileNotFoundError(f"Не найден файл: {path}")

    for row in read_csv(path):
        row["n"] = int(row["n"])
        row["repeats"] = int(row["repeats"])
        row["mean_sec"] = float(row["mean_sec"])
        benchmark_rows.append(row)

# Добавляем восемь SQL-запросов для 100 тыс. строк.
for query, (csv_time, parquet_time) in SMALL_QUERY_RESULTS.items():
    for fmt, mean_sec in [
        ("csv", csv_time),
        ("parquet", parquet_time),
    ]:
        benchmark_rows.append({
            "n": 100_000,
            "fmt": fmt,
            "metric": "sql_query",
            "query": query,
            "repeats": 2,
            "mean_sec": mean_sec,
        })

size_rows = list(SMALL_SIZE_DATA)

for n, path in SIZE_FILES.items():
    if not path.exists():
        raise FileNotFoundError(f"Не найден файл: {path}")

    for row in read_csv(path):
        size_rows.append({
            "n": int(row["n"]),
            "fmt": row["fmt"],
            "files": int(row["files"]),
            "size_bytes": int(row["size_bytes"]),
            "write_sec": float(row["write_sec"]),
        })

benchmark_rows.sort(
    key=lambda x: (int(x["n"]), x["metric"], x["fmt"], x["query"])
)

size_rows.sort(key=lambda x: (x["n"], x["fmt"]))


# ============================================================
# 4. ТАБЛИЦА РАЗМЕРОВ И ЗАПИСИ
# ============================================================

size_comparison = []

for n in sorted({row["n"] for row in size_rows}):
    csv_row = next(
        row for row in size_rows
        if row["n"] == n and row["fmt"] == "csv"
    )
    parquet_row = next(
        row for row in size_rows
        if row["n"] == n and row["fmt"] == "parquet"
    )

    saving_percent = (
        1 - parquet_row["size_bytes"] / csv_row["size_bytes"]
    ) * 100

    write_speedup = (
        csv_row["write_sec"] / parquet_row["write_sec"]
    )

    size_comparison.append({
        "rows": n,
        "csv_size_mb": round(csv_row["size_bytes"] / 1024**2, 3),
        "parquet_size_mb": round(parquet_row["size_bytes"] / 1024**2, 3),
        "space_saving_percent": round(saving_percent, 2),
        "csv_write_sec": csv_row["write_sec"],
        "parquet_write_sec": parquet_row["write_sec"],
        "write_speedup": round(write_speedup, 3),
        "csv_files": csv_row["files"],
        "parquet_files": parquet_row["files"],
    })

write_csv(
    OUTPUT_DIR / "size_comparison.csv",
    size_comparison,
    list(size_comparison[0].keys()),
)


# ============================================================
# 5. ТАБЛИЦА УСКОРЕНИЯ ЗАПРОСОВ
# ============================================================

speedup_rows = []

for n in sorted({int(row["n"]) for row in benchmark_rows}):
    current = [
        row for row in benchmark_rows
        if int(row["n"]) == n
    ]

    for metric in ["full_scan", "sql_query"]:
        queries = sorted({
            row["query"] for row in current
            if row["metric"] == metric
        })

        for query in queries:
            csv_row = next(
                row for row in current
                if row["fmt"] == "csv"
                and row["metric"] == metric
                and row["query"] == query
            )

            parquet_row = next(
                row for row in current
                if row["fmt"] == "parquet"
                and row["metric"] == metric
                and row["query"] == query
            )

            speedup = csv_row["mean_sec"] / parquet_row["mean_sec"]

            speedup_rows.append({
                "rows": n,
                "metric": metric,
                "query": query,
                "csv_sec": csv_row["mean_sec"],
                "parquet_sec": parquet_row["mean_sec"],
                "speedup": round(speedup, 3),
                "parquet_faster_percent": round(
                    (1 - parquet_row["mean_sec"] / csv_row["mean_sec"]) * 100,
                    2,
                ),
            })

write_csv(
    OUTPUT_DIR / "speedup_comparison.csv",
    speedup_rows,
    list(speedup_rows[0].keys()),
)


# ============================================================
# 6. ТАБЛИЦА СЕКЦИОНИРОВАНИЯ
# ============================================================

partition_comparison = []

for query in ["Q1_count", "Q5_filter_date"]:
    ordinary = next(
        row["mean_sec"] for row in PARTITION_DATA
        if row["query"] == query and row["dataset"] == "parquet"
    )

    partitioned = next(
        row["mean_sec"] for row in PARTITION_DATA
        if row["query"] == query
        and row["dataset"] == "parquet_partitioned"
    )

    partition_comparison.append({
        "query": query,
        "parquet_sec": ordinary,
        "partitioned_parquet_sec": partitioned,
        "speedup": round(ordinary / partitioned, 3),
        "result": (
            "Ускорение" if partitioned < ordinary
            else "Замедление"
        ),
    })

write_csv(
    OUTPUT_DIR / "partition_comparison.csv",
    partition_comparison,
    list(partition_comparison[0].keys()),
)


# ============================================================
# 7. СОХРАНЕНИЕ ОБЪЕДИНЁННЫХ ДАННЫХ
# ============================================================

write_csv(
    OUTPUT_DIR / "combined_benchmark.csv",
    benchmark_rows,
    [
        "n", "fmt", "metric", "query",
        "repeats", "mean_sec",
    ],
)

write_csv(
    OUTPUT_DIR / "combined_sizes.csv",
    size_rows,
    [
        "n", "fmt", "files", "size_bytes", "write_sec",
    ],
)


# ============================================================
# 8. ГРАФИК №1 — РАЗМЕР ФАЙЛОВ
# ============================================================

volumes = [100_000, 1_000_000, 10_000_000]

csv_sizes = [
    next(row["size_bytes"] / 1024**2 for row in size_rows
         if row["n"] == n and row["fmt"] == "csv")
    for n in volumes
]

parquet_sizes = [
    next(row["size_bytes"] / 1024**2 for row in size_rows
         if row["n"] == n and row["fmt"] == "parquet")
    for n in volumes
]

x = range(len(volumes))
width = 0.35

plt.figure(figsize=(9, 5))
plt.bar(
    [i - width / 2 for i in x],
    csv_sizes,
    width,
    label="CSV",
)
plt.bar(
    [i + width / 2 for i in x],
    parquet_sizes,
    width,
    label="Parquet",
)
plt.xticks(x, ["100 тыс.", "1 млн", "10 млн"])
plt.ylabel("Размер, МиБ")
plt.xlabel("Количество записей")
plt.title("Сравнение размеров CSV и Parquet")
plt.legend()
plt.grid(axis="y", alpha=0.3)
save_plot("01_file_sizes.png")


# ============================================================
# 9. ГРАФИК №2 — ВРЕМЯ ЗАПИСИ
# ============================================================

csv_write = [
    next(row["write_sec"] for row in size_rows
         if row["n"] == n and row["fmt"] == "csv")
    for n in volumes
]

parquet_write = [
    next(row["write_sec"] for row in size_rows
         if row["n"] == n and row["fmt"] == "parquet")
    for n in volumes
]

plt.figure(figsize=(9, 5))
plt.plot(volumes, csv_write, marker="o", label="CSV")
plt.plot(volumes, parquet_write, marker="o", label="Parquet")
plt.xscale("log")
plt.xlabel("Количество записей (логарифмическая шкала)")
plt.ylabel("Время записи, с")
plt.title("Время записи CSV и Parquet")
plt.legend()
plt.grid(alpha=0.3)
save_plot("02_write_time.png")


# ============================================================
# 10. ГРАФИК №3 — ПОЛНОЕ ЧТЕНИЕ
# ============================================================

full_scan_rows = [
    row for row in benchmark_rows
    if row["metric"] == "full_scan"
]

csv_scan = [
    next(row["mean_sec"] for row in full_scan_rows
         if int(row["n"]) == n and row["fmt"] == "csv")
    for n in volumes
]

parquet_scan = [
    next(row["mean_sec"] for row in full_scan_rows
         if int(row["n"]) == n and row["fmt"] == "parquet")
    for n in volumes
]

plt.figure(figsize=(9, 5))
plt.plot(volumes, csv_scan, marker="o", label="CSV")
plt.plot(volumes, parquet_scan, marker="o", label="Parquet")
plt.xscale("log")
plt.xlabel("Количество записей (логарифмическая шкала)")
plt.ylabel("Время выполнения, с")
plt.title("Время полного сканирования данных")
plt.legend()
plt.grid(alpha=0.3)
save_plot("03_full_scan.png")


# ============================================================
# 11. ГРАФИК №4 — SQL-ЗАПРОСЫ НА 10 МЛН СТРОК
# ============================================================

queries = [
    f"Q{i}_{name}" for i, name in [
        (1, "count"),
        (2, "select_2cols"),
        (3, "agg_2cols"),
        (4, "filter_selective"),
        (5, "filter_date"),
        (6, "groupby_1key"),
        (7, "groupby_2keys"),
        (8, "select_all"),
    ]
]

csv_query_times = [
    next(row["mean_sec"] for row in benchmark_rows
         if int(row["n"]) == 10_000_000
         and row["fmt"] == "csv"
         and row["query"] == query)
    for query in queries
]

parquet_query_times = [
    next(row["mean_sec"] for row in benchmark_rows
         if int(row["n"]) == 10_000_000
         and row["fmt"] == "parquet"
         and row["query"] == query)
    for query in queries
]

short_labels = [f"Q{i}" for i in range(1, 9)]
x = range(len(queries))

plt.figure(figsize=(11, 6))
plt.bar(
    [i - width / 2 for i in x],
    csv_query_times,
    width,
    label="CSV",
)
plt.bar(
    [i + width / 2 for i in x],
    parquet_query_times,
    width,
    label="Parquet",
)
plt.xticks(x, short_labels)
plt.xlabel("SQL-запрос")
plt.ylabel("Среднее время выполнения, с")
plt.title("Сравнение SQL-запросов на 10 млн записей")
plt.legend()
plt.grid(axis="y", alpha=0.3)
save_plot("04_sql_queries_10m.png")


# ============================================================
# 12. ГРАФИК №5 — СЕКЦИОНИРОВАНИЕ
# ============================================================

partition_labels = ["Q1: COUNT(*)", "Q5: фильтр по дате"]

ordinary_times = [
    next(row["mean_sec"] for row in PARTITION_DATA
         if row["query"] == query and row["dataset"] == "parquet")
    for query in ["Q1_count", "Q5_filter_date"]
]

partitioned_times = [
    next(row["mean_sec"] for row in PARTITION_DATA
         if row["query"] == query
         and row["dataset"] == "parquet_partitioned")
    for query in ["Q1_count", "Q5_filter_date"]
]

x = range(2)

plt.figure(figsize=(9, 5))
plt.bar(
    [i - width / 2 for i in x],
    ordinary_times,
    width,
    label="Обычный Parquet",
)
plt.bar(
    [i + width / 2 for i in x],
    partitioned_times,
    width,
    label="Секционированный Parquet",
)
plt.xticks(x, partition_labels)
plt.ylabel("Среднее время выполнения, с")
plt.title("Влияние секционирования на производительность")
plt.legend()
plt.grid(axis="y", alpha=0.3)
save_plot("05_partitioning.png")


# ============================================================
# 13. ТЕКСТОВЫЕ ИТОГИ
# ============================================================

report_lines = [
    "ИТОГИ ЭКСПЕРИМЕНТАЛЬНОГО ИССЛЕДОВАНИЯ",
    "=" * 55,
    "",
    "1. ЭКОНОМИЯ МЕСТА",
]

for row in size_comparison:
    report_lines.append(
        f"{row['rows']:,} строк: Parquet меньше CSV на "
        f"{row['space_saving_percent']}%"
    )

report_lines.extend([
    "",
    "2. УСКОРЕНИЕ ПОЛНОГО СКАНИРОВАНИЯ",
])

for n in volumes:
    row = next(
        item for item in speedup_rows
        if item["rows"] == n and item["metric"] == "full_scan"
    )
    report_lines.append(
        f"{n:,} строк: {row['speedup']}x"
    )

report_lines.extend([
    "",
    "3. ВЛИЯНИЕ СЕКЦИОНИРОВАНИЯ",
])

for row in partition_comparison:
    if row["query"] == "Q1_count":
        report_lines.append(
            f"{row['query']}: замедление в "
            f"{1 / float(row['speedup']):.2f} раза"
        )
    elif row["query"] == "Q5_filter_date":
        report_lines.append(
            f"{row['query']}: ускорение в "
            f"{float(row['speedup']):.2f} раза"
        )

report_lines.extend([
    "",
    f"Размер секционированного набора: "
    f"{PARTITION_SIZE_BYTES:,} байт",
    f"Количество файлов: {PARTITION_FILES}",
    f"Время первоначальной записи: {PARTITION_WRITE_SEC} с",
    "",
    "Примечание: результаты получены в локальном режиме Spark.",
    "Для разных объёмов использовалось разное число ядер.",
    "Замеры выполнены после одного прогрева.",
    "Время запросов включает обработку Spark и запись в noop sink,",
    "а не только физическое чтение с диска.",
])

(OUTPUT_DIR / "analysis_report.txt").write_text(
    "\n".join(report_lines),
    encoding="utf-8",
)

print("\n" + "=" * 65)
print("АНАЛИЗ ЗАВЕРШЁН")
print("=" * 65)
print(f"Результаты: {OUTPUT_DIR}")

for path in sorted(OUTPUT_DIR.iterdir()):
    print(f"{path.name:35} {path.stat().st_size:>10,} байт")
