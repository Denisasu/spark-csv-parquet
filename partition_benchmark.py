import os
import csv
import json
import time
import shutil
import statistics
import math
from datetime import datetime

from common import (
    get_spark,
    DATA_DIR,
    RES_DIR,
    dir_size,
    count_files,
)

N = 10_000_000
SOURCE_PATH = os.path.join(DATA_DIR, f"parquet_{N}")
PARTITIONED_PATH = os.path.join(DATA_DIR, f"parquet_partitioned_{N}")

QUERIES = {
    "Q1_count": "SELECT COUNT(*) FROM t",
    "Q5_filter_date": """
        SELECT COUNT(*), SUM(amount)
        FROM t
        WHERE event_date = DATE'2025-02-10'
    """,
}


def timed_call(func):
    start = time.perf_counter()
    result = func()
    return time.perf_counter() - start, result


def run_query(spark, sql):
    spark.sql(sql).write.format("noop").mode("overwrite").save()


def save_csv(path, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)

    with open(path, "w", newline="", encoding="utf-8-sig") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def benchmark_dataset(spark, name, path, repeats=3, warmups=1):
    print("\n" + "=" * 65)
    print(f"ТЕСТ: {name}")
    print("=" * 65)

    df = spark.read.parquet(path)
    df.createOrReplaceTempView("t")

    files = count_files(path)
    size = dir_size(path)
    partitions = df.rdd.getNumPartitions()

    print(f"Размер: {size:,} байт")
    print(f"Файлов: {files}")
    print(f"Разделов Spark: {partitions}")

    rows = []

    # Проверяем результат Q5
    result = spark.sql(QUERIES["Q5_filter_date"]).collect()
    print(f"Результат Q5: {result[0]}")

    for query_name, sql in QUERIES.items():
        print(f"\n{query_name}: {sql.strip()}")

        for i in range(warmups):
            run_query(spark, sql)
            print(f"  Прогрев {i + 1}/{warmups}")

        times = []

        for i in range(repeats):
            elapsed, _ = timed_call(lambda sql=sql: run_query(spark, sql))
            times.append(elapsed)

            rows.append({
                "dataset": name,
                "query": query_name,
                "run": i + 1,
                "time_sec": round(elapsed, 6),
                "files": files,
                "partitions": partitions,
                "size_bytes": size,
            })

            print(f"  Замер {i + 1}/{repeats}: {elapsed:.4f} с")

        print(
            f"  Среднее: {statistics.mean(times):.4f} с | "
            f"Медиана: {statistics.median(times):.4f} с"
        )

    spark.catalog.dropTempView("t")
    return rows


def get_query_plan(spark, path, name):
    df = spark.read.parquet(path)
    df.createOrReplaceTempView("t")

    sql = QUERIES["Q5_filter_date"]
    plan_rows = spark.sql("EXPLAIN FORMATTED " + sql).collect()
    plan = "\n".join(str(row[0]) for row in plan_rows)

    plan_path = os.path.join(RES_DIR, f"plan_{name}.txt")
    with open(plan_path, "w", encoding="utf-8") as file:
        file.write(plan)

    print(f"\nПлан выполнения {name}:")
    print(plan)
    print(f"\nПлан сохранён: {plan_path}")

    spark.catalog.dropTempView("t")


def main():
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--cores", type=int, default=1)
    parser.add_argument("--shuffle-parts", type=int, default=8)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--driver-mem", default="2g")

    args = parser.parse_args()

    if not os.path.isdir(SOURCE_PATH):
        raise FileNotFoundError(
            f"Не найден исходный набор: {SOURCE_PATH}"
        )

    spark = get_spark(
        cores=args.cores,
        shuffle_parts=args.shuffle_parts,
        driver_mem=args.driver_mem,
    )

    try:
        print("=" * 65)
        print("ЭКСПЕРИМЕНТ: ВЛИЯНИЕ PARTITIONING")
        print("=" * 65)

        # 1. Создаём секционированный Parquet
        print("\n[1] Запись секционированного Parquet")

        if not os.path.exists(PARTITIONED_PATH):
            print("Секционированный набор не найден. Создаём его.")

            source = spark.read.parquet(SOURCE_PATH)

            start = time.perf_counter()

            (
                source
                .repartition(4, "event_date")
                .write
                .mode("overwrite")
                .option("compression", "snappy")
                .partitionBy("event_date")
                .parquet(PARTITIONED_PATH)
            )

            write_time = time.perf_counter() - start

            print(f"Запись завершена: {write_time:.3f} с")
        else:
            print("Используем уже созданный секционированный набор.")
            write_time = None

        print(f"Размер: {dir_size(PARTITIONED_PATH):,} байт")
        print(f"Файлов: {count_files(PARTITIONED_PATH)}")

        # 2. Проверяем одинаковость результатов
        print("\n[2] Проверка идентичности Q5")

        base_df = spark.read.parquet(SOURCE_PATH)
        partition_df = spark.read.parquet(PARTITIONED_PATH)

        base_filtered = base_df.filter(
            "event_date = DATE'2025-02-10'"
        )

        partition_filtered = partition_df.filter(
            "event_date = DATE'2025-02-10'"
        )

        base_stats = base_filtered.agg(
            {"amount": "sum"}
        ).first()

        partition_stats = partition_filtered.agg(
            {"amount": "sum"}
        ).first()

        base_count = base_filtered.count()
        partition_count = partition_filtered.count()

        base_sum = base_stats[0]
        partition_sum = partition_stats[0]

        print(f"Обычный Parquet: {base_count} строк")
        print(f"Partitioned Parquet: {partition_count} строк")
        print(f"Сумма amount (обычный): {base_sum}")
        print(f"Сумма amount (секционированный): {partition_sum}")

        assert base_count == partition_count, (
            "Количество строк не совпадает!"
        )

        assert math.isclose(
            float(base_sum),
            float(partition_sum),
            rel_tol=1e-12,
            abs_tol=1e-6,
        ), "Суммы amount существенно различаются!"

        print("Проверка идентичности пройдена.")

        # 3. Строим планы выполнения
        print("\n[3] Планы выполнения запросов")

        get_query_plan(spark, SOURCE_PATH, "unpartitioned")
        get_query_plan(spark, PARTITIONED_PATH, "partitioned")

        # 4. Сравниваем производительность
        print("\n[4] Сравнение производительности")

        raw_rows = []

        raw_rows.extend(
            benchmark_dataset(
                spark,
                "parquet",
                SOURCE_PATH,
                args.repeats,
                args.warmups,
            )
        )

        raw_rows.extend(
            benchmark_dataset(
                spark,
                "parquet_partitioned",
                PARTITIONED_PATH,
                args.repeats,
                args.warmups,
            )
        )

        # 5. Сохраняем результаты
        os.makedirs(RES_DIR, exist_ok=True)

        raw_path = os.path.join(
            RES_DIR, "partition_benchmark_raw.csv"
        )
        save_csv(raw_path, raw_rows)

        summary = []

        groups = {}
        for row in raw_rows:
            key = (row["dataset"], row["query"])
            groups.setdefault(key, []).append(row["time_sec"])

        for (dataset, query), values in groups.items():
            summary.append({
                "dataset": dataset,
                "query": query,
                "repeats": len(values),
                "mean_sec": round(statistics.mean(values), 6),
                "median_sec": round(statistics.median(values), 6),
                "min_sec": round(min(values), 6),
                "max_sec": round(max(values), 6),
            })

        summary_path = os.path.join(
            RES_DIR, "partition_benchmark_summary.csv"
        )
        save_csv(summary_path, summary)

        config = {
            "date": datetime.now().isoformat(timespec="seconds"),
            "spark_version": spark.version,
            "master": spark.sparkContext.master,
            "cores": args.cores,
            "shuffle_partitions": args.shuffle_parts,
            "repeats": args.repeats,
            "warmups": args.warmups,
            "driver_memory": args.driver_mem,
            "rows": N,
            "partition_column": "event_date",
            "partition_count": 90,
            "partition_write_sec": (
                round(write_time, 3) if write_time is not None else None
            ),
        }

        config_path = os.path.join(
            RES_DIR, "partition_benchmark_config.json"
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