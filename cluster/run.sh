#!/usr/bin/env bash

set -eu

cd "$(dirname "$0")"
umask 077

# Select the available Spark submission command.
if command -v spark4-submit >/dev/null 2>&1; then
    SPARK_SUBMIT="spark4-submit"
elif command -v spark-submit >/dev/null 2>&1; then
    SPARK_SUBMIT="spark-submit"
else
    echo "Spark submission command not found."
    exit 1
fi

case ${1:-check} in

    check)
        python3 --version
        java -version
        "$SPARK_SUBMIT" --version

        if command -v hdfs >/dev/null 2>&1; then
            hdfs getconf -confKey fs.defaultFS || true
        fi

        command -v yarn || true
        df -h .
        exit 0
        ;;

    local)
        opts=(--master 'local[1]')
        export TEST_DATA="file://$PWD/data"
        ;;

    yarn)
        fs=$(hdfs getconf -confKey fs.defaultFS)

        if [[ $fs != hdfs://* ]]; then
            echo "Check HDFS configuration."
            exit 1
        fi

        base="${SPARK_HDFS_BASE:-/tmp/$(id -un)_spark07}"

        root="$base/spark07-$(date +%Y%m%d-%H%M%S)-$$"

        hdfs dfs -mkdir -p "$base"
        hdfs dfs -mkdir "$root"

        opts=(
            --master yarn
            --conf "spark.yarn.stagingDir=${fs%/}${base}"
            --num-executors 1
            --executor-cores 1
            --executor-memory 1g
            --conf spark.dynamicAllocation.enabled=false
        )

        export TEST_DATA="$root/data"

        echo "HDFS directory: $root"
        ;;

    *)
        echo "Usage: bash run.sh {check|local|yarn} [partition]"
        exit 2
        ;;
esac

if [[ -e results ]]; then
    echo "Results directory already exists. Use a fresh project copy."
    exit 1
fi

mkdir results

echo "$TEST_DATA" > results/location.txt

submit() {
    "$SPARK_SUBMIT" \
        "${opts[@]}" \
        --deploy-mode client \
        --driver-memory 1g \
        --conf spark.default.parallelism=2 \
        --conf spark.sql.shuffle.partitions=2 \
        --py-files common.py \
        "$@" \
        --cores 1 \
        --driver-mem 1g
}

# Generate the test dataset.
submit datagen.py \
    --sizes 100000 \
    --files 2

# Compare CSV and Parquet.
submit benchmark.py \
    --sizes 100000 \
    --shuffle-parts 2 \
    --repeats 1 \
    --warmups 0

# Optional partitioning experiment.
if [[ ${2:-} == partition ]]; then
    submit partition_benchmark.py \
        --shuffle-parts 2 \
        --repeats 1 \
        --warmups 0
fi

test -s results/benchmark_summary.csv

echo "OK: results/benchmark_summary.csv"
