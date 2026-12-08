#!/usr/bin/env python3
"""parity_check.py - CEK INTERNAL, bukan bagian deliverable.

Membandingkan processed/ml (hasil Spark) dengan data/ml_dataset.csv (hasil pandas lama).
Jalankan di container Spark:

    # data/ml_dataset.csv sudah tersedia; data/ di-mount ke /opt/spark-data
    docker cp tools/parity_check.py spark-master:/tmp/parity_check.py
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 /tmp/parity_check.py

Output ke terminal saja: tidak di-commit sebagai deliverable, tidak masuk laporan.
"""
import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

NUMERIC = [
    "news_vol_3d", "yt_video_vol_3d", "yt_comment_vol_3d", "yt_views_3d",
    "yt_likes_3d", "yt_orig_comments_3d", "growth_rate_d1_d3",
    "unique_domains_3d", "mean_tone_3d", "peak_value_smoothed",
    "total_news_volume", "days_to_half", "days_to_threshold",
    "days_observed_after_peak",
]
DATES = ["first_seen_date", "peak_date"]
BOOLS = ["left_censored", "censored_half", "censored_threshold", "peak_in_first_3d"]
TOL = 1e-6


def normalize(df):
    cols = [F.col(c).cast("double").alias(c) for c in NUMERIC]
    cols += [F.to_date(F.col(c)).alias(c) for c in DATES]
    cols += [F.lower(F.col(c).cast("string")).alias(c) for c in BOOLS]
    return df.select("tema", "topic", *cols)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default="/opt/spark-data/ml_dataset.csv")
    ap.add_argument("--parquet",
                    default="hdfs://namenode:8020/uas/kelompok2/isu_publik/processed/ml")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("parity-check").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    old = spark.read.option("header", True).csv(args.csv)
    new = spark.read.parquet(args.parquet)

    cols = [c for c in NUMERIC + DATES + BOOLS if c in old.columns and c in new.columns]
    missing = sorted(set(NUMERIC + DATES + BOOLS) - set(cols))
    if missing:
        print(f"[SKIP] kolom tidak ada di salah satu sisi: {missing}")

    a = normalize(old).alias("a")
    b = normalize(new).alias("b")
    joined = a.join(
        b,
        (F.col("a.tema") == F.col("b.tema")) & (F.col("a.topic") == F.col("b.topic")),
        "full_outer",
    )

    joined.cache()
    n = joined.count()
    n_only_a = joined.filter(F.col("a.tema").isNull()).count()
    n_only_b = joined.filter(F.col("b.tema").isNull()).count()

    print(f"rows: spark={new.count()} pandas={old.count()} joined={n} "
          f"only_pandas={n_only_a} only_spark={n_only_b}")

    # Satu pass: hitung semua mismatch sekaligus, bukan satu job per kolom.
    checks = {}
    for c in cols:
        if c in NUMERIC:
            cond = (F.col(f"a.{c}").isNull() != F.col(f"b.{c}").isNull()) | (
                F.abs(F.col(f"a.{c}") - F.col(f"b.{c}")) > TOL
            )
        else:
            cond = F.col(f"a.{c}") != F.col(f"b.{c}")
        checks[c] = F.sum(F.when(cond, 1).otherwise(0)).alias(c)

    bad_row = joined.agg(*checks.values()).first()
    bad_total = 0
    for c in cols:
        bad = bad_row[c] or 0
        bad_total += bad
        if bad:
            print(f"  MISMATCH {c}: {bad} baris")

    ok = bad_total == 0 and n_only_a == 0 and n_only_b == 0
    print("PARITY:", "OK" if ok else f"BEDA ({bad_total} sel)")
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
