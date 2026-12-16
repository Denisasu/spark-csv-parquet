import os, sys, json, platform, io, contextlib
from pyspark.sql import SparkSession
from pyspark.sql.types import *

TS_FMT = "yyyy-MM-dd HH:mm:ss"
DATA_DIR, RES_DIR = "data", "results"

SCHEMA = StructType([
    StructField("id", LongType()),
    StructField("user_id", IntegerType()),
    StructField("country", StringType()),
    StructField("category", StringType()),
    StructField("status", StringType()),
    StructField("quantity", IntegerType()),
    StructField("amount", DoubleType()),
    StructField("event_ts", TimestampType()),
    StructField("event_date", DateType()),
    StructField("comment", StringType()),
])

# Одни и те же SQL-запросы для обоих форматов (таблица называется t)
QUERIES = {
    "Q1_count":            "SELECT COUNT(*) FROM t",
    "Q2_select_2cols":     "SELECT user_id, amount FROM t",
    "Q3_agg_2cols":        "SELECT SUM(amount), AVG(quantity) FROM t",
    "Q4_filter_selective": "SELECT id, user_id, amount FROM t WHERE amount > 9990 AND country = 'FI'",
    "Q5_filter_date":      "SELECT COUNT(*), SUM(amount) FROM t WHERE event_date = DATE'2025-02-10'",
    "Q6_groupby_1key":     "SELECT country, COUNT(*) c, SUM(amount) s, AVG(amount) a FROM t GROUP BY country",
    "Q7_groupby_2keys":    "SELECT country, category, COUNT(*) c, SUM(amount*quantity) rev "
                           "FROM t WHERE status = 'paid' GROUP BY country, category",
    "Q8_select_all":       "SELECT * FROM t",
}

def get_spark(cores=4, shuffle_parts=8, driver_mem="4g"):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    spark = (SparkSession.builder.master(f"local[{cores}]")
             .appName("csv-vs-parquet")
             .config("spark.driver.host", "127.0.0.1")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.driver.memory", driver_mem)
             .config("spark.sql.shuffle.partitions", shuffle_parts)
             .config("spark.sql.adaptive.enabled", "false")   # стабильность замеров
             .config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark

def load(spark, fmt, path, infer=False):
    if fmt == "parquet":
        return spark.read.parquet(path)
    r = spark.read.option("header", True).option("timestampFormat", TS_FMT)
    r = r.option("inferSchema", True) if infer else r.schema(SCHEMA)
    return r.csv(path)

def run_query(spark, sql):
    """Полное выполнение запроса без затрат на вывод: приёмник 'noop'."""
    spark.sql(sql).write.format("noop").mode("overwrite").save()

def dir_size(path):
    """Размер данных на диске, без _SUCCESS и .crc"""
    return sum(os.path.getsize(os.path.join(r, f))
               for r, _, fs in os.walk(path) for f in fs
               if not f.startswith(("_", ".")))

def count_files(path):
    return sum(1 for r, _, fs in os.walk(path) for f in fs
               if not f.startswith(("_", ".")))

def plan_text(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode="formatted")
    return buf.getvalue()

def save_config(spark, extra=None):
    os.makedirs(RES_DIR, exist_ok=True)
    cfg = {
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "aqe": spark.conf.get("spark.sql.adaptive.enabled"),
        "ansi": spark.conf.get("spark.sql.ansi.enabled"),
        "maxPartitionBytes": spark.conf.get("spark.sql.files.maxPartitionBytes"),
        "parquet_codec": spark.conf.get("spark.sql.parquet.compression.codec"),
        "python": platform.python_version(), "os": platform.platform(),
        "cpu_count": os.cpu_count(),
    }
    cfg.update(extra or {})
    with open(f"{RES_DIR}/config.json", "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=2, ensure_ascii=False)