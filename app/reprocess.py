#!/usr/bin/env python3
"""reprocess.py - Pembersihan dan pembentukan tabel di PySpark.

Membaca raw JSON dari HDFS, membersihkan, lalu membentuk tiga tabel:
    processed/raw_clean   (semua record bersih)
    processed/daily       (98 topik x 183 hari = 17.934 baris)
    processed/ml          (98 isu x 22 kolom)

Kolom `k_decay` dan `n_waves` sengaja tidak dihitung: keduanya butuh
curve fitting / peak detection non-linear dan tidak dipakai sebagai fitur.

Jalankan dari container Spark:
    spark-submit --master spark://spark-master:7077 /opt/spark-apps/reprocess.py
"""
import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

DEFAULT_BASE = "hdfs://namenode:8020/uas/kelompok2/isu_publik"
EXPECTED_RAW = 107206


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=DEFAULT_BASE)
    ap.add_argument("--start", default="2026-06-01")
    ap.add_argument("--end", default="2026-11-30")
    ap.add_argument("--shuffle-partitions", type=int, default=8)
    return ap.parse_args()


def read_clean(spark, raw_glob, start, end):
    """Tahap 1: baca multiLine JSON, parse tanggal, pecah metrics, buang duplikat."""
    raw = spark.read.option("multiLine", "true").json(raw_glob)

    n_raw = raw.count()
    print(f"[1/3] raw records : {n_raw} (target {EXPECTED_RAW})")
    if n_raw != EXPECTED_RAW:
        print("[WARN] jumlah raw berbeda dari target; cek file di HDFS.")

    clean = (
        raw
        .withColumn("date", F.to_date(F.to_timestamp("published_at", "yyyy-MM-dd'T'HH:mm:ss'Z'")))
        .filter(F.col("date").between(F.lit(start).cast("date"), F.lit(end).cast("date")))
        .withColumn("kind", F.coalesce(F.col("kind"), F.lit("news")))
        .withColumn("tone", F.col("tone").cast("double"))
        .withColumn("m_views", F.coalesce(F.col("metrics.views"), F.lit(0)).cast("long"))
        .withColumn("m_likes", F.coalesce(F.col("metrics.likes"), F.lit(0)).cast("long"))
        .withColumn("m_comments", F.coalesce(F.col("metrics.comments"), F.lit(0)).cast("long"))
        .dropDuplicates(["topic", "url"])
        .select(
            "tema", "topic", "kind", "date", "published_at", "url", "source_domain",
            "title", "snippet", "tone", "m_views", "m_likes", "m_comments",
        )
    )

    clean.persist()
    print(f"[1/3] raw_clean   : {clean.count()} baris")
    for row in clean.groupBy("kind").count().orderBy("kind").collect():
        print(f"       kind={row['kind']:<8} {row['count']}")
    return clean


def build_daily(spark, clean, start, end):
    """Tahap 2: agregasi harian + date spine supaya setiap topik punya 183 hari."""
    topics = clean.select("tema", "topic").distinct()
    days = spark.sql(
        f"SELECT explode(sequence(DATE'{start}', DATE'{end}', INTERVAL 1 DAY)) AS date"
    )
    spine = topics.crossJoin(days)

    agg = (
        clean.groupBy("tema", "topic", "date")
        .agg(
            F.sum(F.when(F.col("kind") == "news", 1).otherwise(0)).alias("news_volume"),
            F.sum(F.when(F.col("kind") == "video", 1).otherwise(0)).alias("video_volume"),
            F.sum(F.when(F.col("kind") == "comment", 1).otherwise(0)).alias("comment_volume"),
            F.countDistinct("source_domain").alias("unique_domains"),
            F.avg("tone").alias("mean_tone"),
            F.sum("m_views").alias("yt_views"),
            F.sum("m_likes").alias("yt_likes"),
        )
    )

    zero_cols = ["news_volume", "video_volume", "comment_volume",
                 "unique_domains", "yt_views", "yt_likes"]
    daily = (
        spine.join(agg, ["tema", "topic", "date"], "left")
        .na.fill(0, subset=zero_cols)
        .withColumn("total_volume",
                    F.col("news_volume") + F.col("video_volume") + F.col("comment_volume"))
        .select(
            "date", "tema", "topic", "news_volume", "video_volume", "comment_volume",
            "total_volume", "unique_domains", "mean_tone", "yt_views", "yt_likes",
        )
        .orderBy("tema", "topic", "date")
    )

    n_days = spark.sql(
        "SELECT DATEDIFF(DATE'{}', DATE'{}') + 1 AS n".format(end, start)
    ).first()["n"]
    print(f"[2/3] daily       : {daily.count()} baris ({topics.count()} topik x {n_days} hari)")
    return daily


def build_features(clean, daily, start):
    """Tahap 3a: fitur fase awal, hari ke-1..3 sejak berita pertama."""
    first_news = (
        clean.filter(F.col("kind") == "news")
        .groupBy("tema", "topic")
        .agg(F.min("date").alias("first_seen_date"))
    )
    win = F.col("date").between(
        F.col("first_seen_date"), F.date_add(F.col("first_seen_date"), 2)
    )

    raw_agg = (
        clean.join(first_news, ["tema", "topic"])
        .filter(win)
        .groupBy("tema", "topic", "first_seen_date")
        .agg(
            F.coalesce(F.sum(F.when(F.col("kind") == "video", 1).otherwise(0)), F.lit(0))
                .alias("yt_video_vol_3d"),
            F.coalesce(F.sum(F.when(F.col("kind") == "comment", 1).otherwise(0)), F.lit(0))
                .alias("yt_comment_vol_3d"),
            F.coalesce(F.sum(F.when(F.col("kind") == "video", F.col("m_views")).otherwise(0)), F.lit(0))
                .alias("yt_views_3d"),
            F.coalesce(F.sum(F.when(F.col("kind").isin("video", "comment"), F.col("m_likes")).otherwise(0)), F.lit(0))
                .alias("yt_likes_3d"),
            F.coalesce(F.sum(F.when(F.col("kind") == "video", F.col("m_comments")).otherwise(0)), F.lit(0))
                .alias("yt_orig_comments_3d"),
            F.countDistinct("source_domain").alias("unique_domains_3d"),
            F.avg("tone").alias("mean_tone_3d"),
        )
    )

    daily_agg = (
        daily.join(first_news, ["tema", "topic"])
        .filter(win)
        .groupBy("tema", "topic", "first_seen_date")
        .agg(
            F.coalesce(F.sum("news_volume"), F.lit(0)).alias("news_vol_3d"),
            F.max(F.when(F.col("date") == F.col("first_seen_date"), F.col("news_volume")))
                .alias("news_d1"),
            F.max(F.when(F.col("date") == F.date_add(F.col("first_seen_date"), 2), F.col("news_volume")))
                .alias("news_d3"),
        )
    )

    return (
        raw_agg.join(daily_agg, ["tema", "topic", "first_seen_date"])
        .withColumn(
            "growth_rate_d1_d3",
            F.round((F.col("news_d3") + 1) / (F.col("news_d1") + 1) - 1, 4),
        )
        .withColumn("left_censored", F.col("first_seen_date") == F.lit(start).cast("date"))
        .drop("news_d1", "news_d3")
    )


def build_targets(daily, start, end):
    """Tahap 3b: target umur isu, murni window function (tanpa UDF).

    Aturan target:
      - rolling mean 3 hari, puncak = kemunculan pertama nilai maksimum
      - jendela aktif mulai 7 hari sebelum puncak global
      - days_to_half   = hari pertama < 50% puncak
      - days_to_threshold = hari pertama dari dua hari berturut-turut < 10% puncak
      - censored_half      = days_to_half tidak ditemukan
      - censored_threshold = days_to_threshold tidak ditemukan
    """
    part = Window.partitionBy("tema", "topic")
    w_roll = part.orderBy("date").rowsBetween(-2, 0)

    sm = daily.withColumn("sm_full", F.avg("news_volume").over(w_roll))
    peak_all = (
        sm.withColumn("rn", F.row_number().over(
            part.orderBy(F.col("sm_full").desc(), F.col("date").asc())))
        .filter("rn = 1")
        .select("tema", "topic", F.col("date").alias("global_peak_date"))
        .withColumn(
            "win_start",
            F.greatest(F.date_sub("global_peak_date", 7), F.lit(start).cast("date")),
        )
    )

    sliced = (
        daily.join(peak_all.select("tema", "topic", "win_start"), ["tema", "topic"])
        .filter(F.col("date") >= F.col("win_start"))
        .withColumn("sm", F.avg("news_volume").over(w_roll))
    )

    peak = (
        sliced.withColumn("rn", F.row_number().over(
            part.orderBy(F.col("sm").desc(), F.col("date").asc())))
        .filter("rn = 1")
        .select(
            "tema", "topic",
            F.col("date").alias("peak_date"),
            F.col("sm").alias("peak_value_smoothed"),
        )
    )

    after = (
        sliced.join(peak.select("tema", "topic", "peak_date", "peak_value_smoothed"), ["tema", "topic"])
        .filter(F.col("date") > F.col("peak_date"))
    )

    half = (
        after.filter(F.col("sm") < 0.5 * F.col("peak_value_smoothed"))
        .groupBy("tema", "topic")
        .agg(F.min("date").alias("half_date"))
    )

    below = (
        after.filter(F.col("sm") < 0.1 * F.col("peak_value_smoothed"))
        .select("tema", "topic", "date")
        .withColumn("next_date", F.lead("date").over(Window.partitionBy("tema", "topic").orderBy("date")))
    )
    thr = (
        below.filter(F.col("next_date") == F.date_add(F.col("date"), 1))
        .groupBy("tema", "topic")
        .agg(F.min("date").alias("thr_date"))
    )

    total = sliced.groupBy("tema", "topic").agg(
        F.sum("news_volume").alias("total_news_volume")
    )

    return (
        peak.join(half, ["tema", "topic"], "left")
        .join(thr, ["tema", "topic"], "left")
        .join(total, ["tema", "topic"], "left")
        .withColumn("days_to_half", F.datediff("half_date", "peak_date").cast("double"))
        .withColumn("censored_half", F.col("days_to_half").isNull())
        .withColumn("days_to_threshold", F.datediff("thr_date", "peak_date").cast("double"))
        .withColumn("censored_threshold", F.col("days_to_threshold").isNull())
        .withColumn("days_observed_after_peak",
                    F.datediff(F.lit(end).cast("date"), "peak_date"))
        .withColumn("peak_value_smoothed", F.round("peak_value_smoothed", 4))
        .drop("half_date", "thr_date")
    )


def assemble_ml(features, targets):
    return (
        features.join(targets, ["tema", "topic"])
        .withColumn(
            "peak_in_first_3d",
            F.col("peak_date").between(
                F.col("first_seen_date"), F.date_add(F.col("first_seen_date"), 2)
            ),
        )
        .select(
            "tema", "topic", "first_seen_date", "left_censored",
            "news_vol_3d", "yt_video_vol_3d", "yt_comment_vol_3d", "yt_views_3d",
            "yt_likes_3d", "yt_orig_comments_3d", "growth_rate_d1_d3",
            "unique_domains_3d", "mean_tone_3d",
            "peak_date", "peak_value_smoothed", "total_news_volume",
            "days_to_half", "censored_half",
            "days_to_threshold", "censored_threshold",
            "days_observed_after_peak", "peak_in_first_3d",
        )
        .orderBy("tema", "topic")
    )


def write_table(df, out_dir, name):
    df.write.mode("overwrite").parquet(f"{out_dir}/{name}")
    # CSV satu part untuk diambil ke laptop (plot/artikel), bukan untuk Spark.
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{out_dir}/{name}_csv")
    print(f"       wrote {out_dir}/{name} (+{name}_csv)")


def main():
    args = parse_args()
    raw_glob = f"{args.base}/raw/*.json"
    out_dir = f"{args.base}/processed"

    spark = (
        SparkSession.builder
        .appName("isu-publik-reprocess")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")   # samakan dengan pandas (tz=UTC)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    clean = read_clean(spark, raw_glob, args.start, args.end)
    daily = build_daily(spark, clean, args.start, args.end)
    features = build_features(clean, daily, args.start)
    targets = build_targets(daily, args.start, args.end)
    ml = assemble_ml(features, targets)

    n_ml = ml.count()
    n_censored_half = ml.filter("censored_half").count()
    n_censored_threshold = ml.filter("censored_threshold").count()
    print(f"[3/3] ml          : {n_ml} isu | "
          f"censored_half={n_censored_half} | censored_threshold={n_censored_threshold}")

    write_table(clean, out_dir, "raw_clean")
    write_table(daily, out_dir, "daily")
    write_table(ml, out_dir, "ml")

    print("Selesai. Cek: hdfs dfs -ls " + out_dir)
    spark.stop()


if __name__ == "__main__":
    main()
