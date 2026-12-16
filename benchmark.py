import os
import csv
import json
import time
import argparse
import platform
import statistics
from datetime import datetime

from common import (
    get_spark,
    load,
    QUERIES,
    dir_size,
    count_files,
    DATA_DIR,
    RES_DIR,
)


def measure_full_scan(df):
    """
    Принудительно читает все столбцы и строки DataFrame.
    Результат не сохраняется на диск благодаря noop.
    """
    df.write.format("noop").mode("overwrite").save()


def measure_query(spark, sql):
    """Выполняет SQL-запрос без сохранения результата."""
    spark.sql(sql).write.format("noop").mode("overwrite").save()


def timed_call(func):
    """Возвращает время выполнения функции в секундах."""
    start = time.perf_counter()
    func()
    return round(time.perf_counter() - start, 6)


def save_csv(path, rows):
    """Сохраняет результаты в CSV с поддержкой кириллицы в Excel."""
    if not rows:
        return

    os.makedirs(os.path.dirname(path), exist_ok=True)

    with open(path, "w", newline="", encoding="utf-8-sig") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def make_summary(raw_rows):
    """Рассчитывает среднее, медиану и минимум по повторным замерам."""
    groups = {}

    for row in raw_rows:
        key = (
            row["n"],
            row["fmt"],
            row["metric"],
            row["query"],
        )
        groups.setdefault(key, []).append(float(row["time_sec"]))

    summary = []

    for (n, fmt, metric, query), values in groups.items():
        summary.append({
            "n": n,
            "fmt": fmt,
            "metric": metric,
            "query": query,
            "repeats": len(values),
            "mean_sec": round(statistics.mean(values), 6),
            "median_sec": round(statistics.median(values), 6),
            "min_sec": round(min(values), 6),
            "max_sec": round(max(values), 6),
        })

    return summary


def benchmark_format(
    spark,
    n,
    fmt,
    repeats,
    warmups,
    raw_rows,
):
    """Проводит измерения для одного формата и одного объёма данных."""

    path = os.path.join(DATA_DIR, f"{fmt}_{n}")

    if not os.path.isdir(path):
        raise FileNotFoundError(
            f"Не найдены данные: {path}. "
            f"Сначала запустите datagen.py для N={n}."
        )

    print("\n" + "=" * 65)
    print(f"Формат: {fmt.upper()} | Записей: {n:,}")
    print("=" * 65)

    # Чтение описания данных Spark.
    df = load(spark, fmt, path)
    df.createOrReplaceTempView("t")

    partitions = df.rdd.getNumPartitions()
    size_bytes = dir_size(path)
    files = count_files(path)

    print(f"Размер: {size_bytes:,} байт")
    print(f"Файлов: {files}")
    print(f"Разделов Spark: {partitions}")

    # ---------------------------------------------------------
    # 1. Полное чтение таблицы
    # ---------------------------------------------------------

    print("\n[1] Полное чтение таблицы")

    for i in range(warmups):
        measure_full_scan(df)
        print(f"  Прогрев {i + 1}/{warmups}")

    scan_times = []

    for i in range(repeats):
        elapsed = timed_call(lambda: measure_full_scan(df))
        scan_times.append(elapsed)

        raw_rows.append({
            "n": n,
            "fmt": fmt,
            "metric": "full_scan",
            "query": "FULL_SCAN",
            "run": i + 1,
            "time_sec": elapsed,
            "partitions": partitions,
            "files": files,
            "size_bytes": size_bytes,
        })

        print(f"  Замер {i + 1}/{repeats}: {elapsed:.4f} с")

    print(
        f"  Среднее время чтения: "
        f"{statistics.mean(scan_times):.4f} с"
    )

    # ---------------------------------------------------------
    # 2. Выполнение SQL-запросов
    # ---------------------------------------------------------

    for query_name, sql in QUERIES.items():
        print(f"\n[{query_name}] {sql}")

        # Прогрев не включается в итоговые замеры.
        for i in range(warmups):
            measure_query(spark, sql)

        query_times = []

        for i in range(repeats):
            elapsed = timed_call(
                lambda sql=sql: measure_query(spark, sql)
            )

            query_times.append(elapsed)

            raw_rows.append({
                "n": n,
                "fmt": fmt,
                "metric": "sql_query",
                "query": query_name,
                "run": i + 1,
                "time_sec": elapsed,
                "partitions": partitions,
                "files": files,
                "size_bytes": size_bytes,
            })

            print(f"  Замер {i + 1}/{repeats}: {elapsed:.4f} с")

        print(
            f"  Среднее: {statistics.mean(query_times):.4f} с | "
            f"Медиана: {statistics.median(query_times):.4f} с"
        )

    spark.catalog.dropTempView("t")


def main():
    parser = argparse.ArgumentParser(
        description="Сравнение производительности CSV и Parquet в Apache Spark"
    )

    parser.add_argument(
        "--sizes",
        nargs="+",
        type=int,
        default=[100000],
        help="Объёмы наборов данных"
    )

    parser.add_argument(
        "--formats",
        nargs="+",
        choices=["csv", "parquet"],
        default=["csv", "parquet"],
        help="Форматы для исследования"
    )

    parser.add_argument("--cores", type=int, default=2)
    parser.add_argument("--shuffle-parts", type=int, default=8)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--driver-mem", default="4g")

    args = parser.parse_args()

    if args.cores < 1 or args.repeats < 1 or args.warmups < 0:
        parser.error("cores и repeats должны быть положительными, warmups — неотрицательным")

    os.makedirs(RES_DIR, exist_ok=True)

    print("=" * 65)
    print("ЭКСПЕРИМЕНТ: CSV vs PARQUET")
    print("=" * 65)
    print(f"Объёмы данных: {args.sizes}")
    print(f"Форматы: {args.formats}")
    print(f"Потоки Spark: {args.cores}")
    print(f"Shuffle partitions: {args.shuffle_parts}")
    print(f"Повторений: {args.repeats}")
    print(f"Прогревов: {args.warmups}")

    spark = get_spark(
        cores=args.cores,
        shuffle_parts=args.shuffle_parts,
        driver_mem=args.driver_mem,
    )

    raw_rows = []

    try:
        for n in args.sizes:
            for fmt in args.formats:
                benchmark_format(
                    spark=spark,
                    n=n,
                    fmt=fmt,
                    repeats=args.repeats,
                    warmups=args.warmups,
                    raw_rows=raw_rows,
                )

        # Сохраняем отдельные результаты каждого замера.
        raw_path = os.path.join(RES_DIR, "benchmark_raw.csv")
        save_csv(raw_path, raw_rows)

        # Формируем итоговую статистику.
        summary = make_summary(raw_rows)

        summary_path = os.path.join(
            RES_DIR, "benchmark_summary.csv"
        )
        save_csv(summary_path, summary)

        # Сохраняем параметры эксперимента отдельно.
        config = {
            "date": datetime.now().isoformat(timespec="seconds"),
            "spark_version": spark.version,
            "master": spark.sparkContext.master,
            "cores": args.cores,
            "shuffle_partitions": args.shuffle_parts,
            "repeats": args.repeats,
            "warmups": args.warmups,
            "driver_memory": args.driver_mem,
            "sizes": args.sizes,
            "formats": args.formats,
            "python": platform.python_version(),
            "os": platform.platform(),
        }

        config_path = os.path.join(
            RES_DIR, "benchmark_config.json"
        )

        with open(config_path, "w", encoding="utf-8") as file:
            json.dump(config, file, indent=2, ensure_ascii=False)

        print("\n" + "=" * 65)
        print("ЭКСПЕРИМЕНТ ЗАВЕРШЁН")
        print("=" * 65)
        print(f"Сырые результаты: {raw_path}")
        print(f"Сводная таблица: {summary_path}")
        print(f"Конфигурация: {config_path}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()