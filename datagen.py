import argparse, os, shutil, time, csv
from pyspark.sql import functions as F
from common import *

COUNTRIES  = ["FI", "RU", "DE", "US", "CN", "IN", "BR", "FR", "JP", "KZ"]
CATEGORIES = ["books", "food", "games", "electronics", "clothes", "toys", "sport", "home"]
STATUSES   = ["new", "paid", "shipped", "returned"]
BASE_TS = 1735689600   # 2025-01-01 00:00:00 UTC
DAYS = 90

def generate(spark, n, seed=42):
    """Детерминированная таблица: значения зависят только от id и seed."""
    df = spark.range(n)
    h = lambda salt: F.xxhash64(F.col("id"), F.lit(seed), F.lit(salt))
    pick = lambda salt, arr: F.element_at(
        F.array(*[F.lit(x) for x in arr]),
        (F.pmod(h(salt), F.lit(len(arr))) + 1).cast("int"))
    ts = F.timestamp_seconds(F.lit(BASE_TS) + F.pmod(h(5), F.lit(DAYS * 86400)))
    return df.select(
        "id",
        F.pmod(h(1), F.lit(100000)).cast("int").alias("user_id"),
        pick(2, COUNTRIES).alias("country"),
        pick(3, CATEGORIES).alias("category"),
        pick(4, STATUSES).alias("status"),
        (F.pmod(h(6), F.lit(10)) + 1).cast("int").alias("quantity"),
        (F.pmod(h(7), F.lit(1000000)) / 100.0).alias("amount"),
        ts.alias("event_ts"),
        F.to_date(ts).alias("event_date"),
        F.substring(F.sha2(F.col("id").cast("string"), 256), 1, 32).alias("comment"),
    )

def write_csv(df, path, files):
    (df.repartition(files).write.mode("overwrite")
       .option("header", True).option("timestampFormat", TS_FMT).csv(path))

def write_parquet(df, path, files, codec="snappy"):
    (df.repartition(files).write.mode("overwrite")
       .option("compression", codec).parquet(path))

def checksum(df):
    """Контрольные суммы для проверки идентичности данных в двух форматах."""
    r = df.agg(
        F.count("*").alias("n"),
        F.sum(F.round(F.col("amount") * 100).cast("long")).alias("sum_amount_cents"),
        F.sum("user_id").alias("sum_user"),
        F.sum(F.pmod(F.xxhash64(*df.columns), F.lit(1000003))).alias("hash"),
    ).first()
    return r.asDict()

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", type=int, nargs="+", default=[100_000, 1_000_000, 10_000_000])
    ap.add_argument("--files", type=int, default=8)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--cores", type=int, default=2)
    ap.add_argument("--driver-mem", default="2g")
    a = ap.parse_args()

    spark = get_spark(
        cores=a.cores,
        driver_mem=a.driver_mem
    )
    save_config(spark, {"seed": a.seed, "files": a.files, "sizes": a.sizes})
    rows = []
    for n in a.sizes:
        df = generate(spark, n, a.seed)
        for fmt, writer in (("csv", write_csv), ("parquet", write_parquet)):
            path = f"{DATA_DIR}/{fmt}_{n}"
            shutil.rmtree(path, ignore_errors=True)
            t = time.perf_counter()
            writer(df, path, a.files)
            wt = time.perf_counter() - t
            rows.append(dict(n=n, fmt=fmt, files=count_files(path),
                             size_bytes=dir_size(path), write_sec=round(wt, 3)))
            print(rows[-1])
        # проверка: в обоих форматах записаны одинаковые данные
        c1 = checksum(load(spark, "csv", f"{DATA_DIR}/csv_{n}"))
        c2 = checksum(load(spark, "parquet", f"{DATA_DIR}/parquet_{n}"))
        assert c1 == c2, f"Расхождение данных при N={n}: {c1} vs {c2}"
        print(f"N={n}: проверка идентичности OK {c1}")

    os.makedirs(RES_DIR, exist_ok=True)
    with open(f"{RES_DIR}/sizes.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=rows[0].keys())
        w.writeheader(); w.writerows(rows)
    print("Готово: results/sizes.csv, results/config.json")
    spark.stop()

if __name__ == "__main__":
    main()