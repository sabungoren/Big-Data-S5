#!/usr/bin/env python3
"""analisis.py - Empat analisis Spark SQL di atas tabel hasil reprocess.py.

Tahap 4 panduan: "Melakukan minimal tiga analisis menggunakan Spark SQL atau
DataFrame API". Semua kueri membaca parquet di HDFS (processed/), bukan CSV
pandas, dan hasilnya ditulis ke output/ sebagai CSV satu part.

Jalankan di container Spark:
    spark-submit --master spark://spark-master:7077 /opt/spark-apps/analisis.py

Untuk screenshot REPL tanpa mengetik ulang SQL (temp view raw_clean/ml dibuat dulu):
    import sys; sys.path.insert(0, "/opt/spark-apps")
    from analisis import QUERIES
    for name, title, sql in QUERIES:
        print(title); spark.sql(sql).show(20, truncate=False)
"""
import argparse

from pyspark.sql import SparkSession

DEFAULT_BASE = "hdfs://namenode:8020/uas/kelompok2/isu_publik"

QUERIES = [
    (
        "1_volume",
        "Analisis 1 - Volume berita per tema per bulan",
        """
        SELECT tema,
               date_format(date, 'yyyy-MM') AS bulan,
               COUNT(*)                     AS berita
        FROM raw_clean
        WHERE kind = 'news'
        GROUP BY tema, date_format(date, 'yyyy-MM')
        ORDER BY tema, bulan
        """,
    ),
    (
        "2_domain",
        "Analisis 2 - Media (news) dan channel YouTube (video/comment) dominan per tema",
        """
        WITH hitung AS (
            SELECT tema, kind, source_domain, COUNT(*) AS jumlah
            FROM raw_clean
            WHERE source_domain IS NOT NULL
            GROUP BY tema, kind, source_domain
        ),
        ranking AS (
            SELECT *,
                   row_number() OVER (
                       PARTITION BY tema, kind
                       ORDER BY jumlah DESC, source_domain
                   ) AS rn
            FROM hitung
        )
        SELECT tema, kind, rn AS peringkat, source_domain, jumlah
        FROM ranking
        WHERE rn <= 5
        ORDER BY tema, kind, rn
        """,
    ),
    (
        "3_umur",
        "Analisis 3 - Statistik umur isu per tema",
        """
        SELECT tema,
               COUNT(*)                                                  AS n_isu,
               SUM(CASE WHEN censored_half THEN 1 ELSE 0 END)            AS n_censored_half,
               ROUND(100.0 * SUM(CASE WHEN censored_half THEN 1 ELSE 0 END)
                     / COUNT(*), 1)                                     AS persen_censored_half,
               SUM(CASE WHEN censored_threshold THEN 1 ELSE 0 END)       AS n_censored_threshold,
               ROUND(100.0 * SUM(CASE WHEN censored_threshold THEN 1 ELSE 0 END)
                     / COUNT(*), 1)                                     AS persen_censored_threshold,
               COUNT(days_to_half)                                       AS n_half,
               ROUND(AVG(days_to_half), 2)                               AS mean_half,
               ROUND(PERCENTILE(days_to_half, 0.5), 2)            AS median_half,
               COUNT(days_to_threshold)                                  AS n_threshold,
               ROUND(AVG(days_to_threshold), 2)                          AS mean_threshold,
               ROUND(PERCENTILE(days_to_threshold, 0.5), 2)       AS median_threshold
        FROM ml
        GROUP BY tema
        ORDER BY tema
        """,
    ),
    (
        "4_tone",
        "Analisis 4 - Tone per tema (mayoritas nol = tidak ada skor sentimen)",
        """
        SELECT tema,
               COUNT(*)                                                 AS n,
               ROUND(AVG(tone), 3)                                      AS mean_all,
               SUM(CASE WHEN tone <> 0 THEN 1 ELSE 0 END)               AS n_nonzero,
               ROUND(100.0 * SUM(CASE WHEN tone <> 0 THEN 1 ELSE 0 END)
                     / COUNT(tone), 1)                                  AS persen_nonzero,
               ROUND(AVG(CASE WHEN tone <> 0 THEN tone END), 3)         AS mean_nonzero
        FROM raw_clean
        GROUP BY tema
        ORDER BY tema
        """,
    ),
]


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=DEFAULT_BASE)
    ap.add_argument("--show-rows", type=int, default=20)
    return ap.parse_args()


def main():
    args = parse_args()
    spark = (
        SparkSession.builder
        .appName("isu-publik-analisis")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    for table in ("raw_clean", "ml"):
        spark.read.parquet(f"{args.base}/processed/{table}").createOrReplaceTempView(table)

    out_dir = f"{args.base}/output"
    for name, title, sql in QUERIES:
        print("=" * 72)
        print(title)
        print(sql.strip())
        print("-" * 72)
        result = spark.sql(sql)
        result.show(args.show_rows, truncate=False)
        # Satu part CSV supaya mudah diambil dengan hdfs dfs -getmerge.
        result.coalesce(1).write.mode("overwrite").option("header", True).csv(
            f"{out_dir}/analisis_{name}"
        )
        print(f"-> {out_dir}/analisis_{name}")

    print("Selesai. Ambil hasil: hdfs dfs -ls " + out_dir)
    spark.stop()


if __name__ == "__main__":
    main()
