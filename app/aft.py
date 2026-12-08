#!/usr/bin/env python3
"""aft.py - AFT Survival Regression untuk umur isu (Spark MLlib).

Target default `days_to_half`, bisa diganti `days_to_threshold` dengan
`--target threshold`:
    duration = <target>                 jika terisi (event terjadi)
             = days_observed_after_peak jika kosong (right-censored)
    censor   = 1 jika event terjadi, 0 jika censored

`days_to_half` = titik tengah peluruhan (50% puncak), sedangkan
`days_to_threshold` = akhir peluruhan (2 hari berturut-turut <10% puncak).
Threshold lebih dekat ke "isu selesai", tetapi lebih banyak censored.

Konvensi Spark MLlib: censor=1 berarti event terjadi (uncensored), censor=0
berarti censored. Beberapa isu censored punya days_observed_after_peak=0;
karena AFT mensyaratkan duration > 0, nilai itu diganti batas bawah 0,5 hari.

Evaluasi memakai 5 lipatan per isu (setiap baris = satu isu). Metrik:
C-index Harrell, RMSE/MAE pada isu yang event-nya terjadi, dan pembanding
prediksi konstan (median Kaplan-Meier).

Jalankan di container Spark:
    spark-submit --master spark://spark-master:7077 \
        --driver-memory 512m /opt/spark-apps/aft.py \
        --target threshold

Hasil CSV satu part ke <base>/output/aft{suffix}_*; plot dibuat
tools/aft_plot.py.
"""
import argparse
import math

from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.regression import AFTSurvivalRegression
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

DEFAULT_BASE = "hdfs://namenode:8020/uas/kelompok2/isu_publik"
SEED = 42
N_FOLDS = 5
EPS = 0.5
MEDIAN_UDF = F.udf(lambda v: float(v[0]) if v is not None else None, DoubleType())

# Model sengaja ringkas: 98 isu tidak cukup untuk 11 fitur + dummy tema
# (CV-nya meledak: prediksi sampai 1e93). Empat fitur ini stabil dan terbaik
# pada uji 5 lipatan. views/video/growth berkorelasi dengan volume/likes.
# Dibuang: peak_date, peak_value_smoothed, total_news_volume, k_decay,
# n_waves, yt_comment_vol_3d.
NUMERIC = ["log_news", "log_domains", "mean_tone_3d", "log_likes"]
TARGETS = {
    "half": "days_to_half",
    "threshold": "days_to_threshold",
}


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=DEFAULT_BASE)
    ap.add_argument("--target", choices=sorted(TARGETS), default="half",
                    help="target survival: half (50%% puncak) atau "
                         "threshold (2 hari <10%% puncak)")
    ap.add_argument("--suffix", default=None,
                    help="akhiran nama output; default otomatis per target")
    return ap.parse_args()


def write_csv(df, path):
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(path)


def km_rows(durations, events):
    """Kaplan-Meier: baris (time, survival, at_risk, events)."""
    rows = [(0.0, 1.0, len(durations), 0)]
    surv = 1.0
    for t in sorted({d for d, e in zip(durations, events) if e == 1}):
        at_risk = sum(1 for d in durations if d >= t)
        deaths = sum(1 for d, e in zip(durations, events) if d == t and e == 1)
        surv *= 1.0 - deaths / at_risk
        rows.append((float(t), surv, at_risk, deaths))
    return rows


def km_median(rows):
    for t, s, _, _ in rows:
        if s <= 0.5:
            return t
    return float("nan")


def c_index(rows):
    """Harrell's C dari baris (duration, censor, prediction).

    Pasangan comparable: waktu lebih pendek dan event-nya terjadi. Waktu
    kembar dilewati. Prediksi duration lebih kecil = risiko lebih tinggi.
    """
    num = den = 0.0
    n = len(rows)
    for i in range(n):
        ti, ci, pi = rows[i]
        for j in range(i + 1, n):
            tj, cj, pj = rows[j]
            if ti == tj:
                continue
            if ti < tj and ci == 1:
                pass
            elif tj < ti and cj == 1:
                ti, tj, ci, cj, pi, pj = tj, ti, cj, ci, pj, pi
            else:
                continue
            den += 1
            if pi < pj:
                num += 1
            elif pi == pj:
                num += 0.5
    return (num / den if den else float("nan")), int(den)


def main():
    args = parse_args()
    target = TARGETS[args.target]
    suffix = args.suffix
    if suffix is None:
        suffix = "" if args.target == "half" else f"_{args.target}"
    spark = (
        SparkSession.builder
        .appName("isu-publik-aft")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    ml = spark.read.parquet(f"{args.base}/processed/ml")
    n_zero = ml.filter(
        F.col(target).isNull()
        & (F.coalesce(F.col("days_observed_after_peak"), F.lit(0)) <= 0)
    ).count()

    data = (
        ml.withColumn(
            "duration",
            F.coalesce(F.col(target),
                       F.col("days_observed_after_peak"), F.lit(EPS)),
        )
        .withColumn("duration", F.when(F.col("duration") <= 0, F.lit(EPS))
                    .otherwise(F.col("duration")))
        .withColumn("censor", F.when(F.col(target).isNotNull(), 1.0)
                    .otherwise(0.0))
        .withColumn("log_news", F.log1p("news_vol_3d"))
        .withColumn("log_domains", F.log1p("unique_domains_3d"))
        .withColumn("log_likes", F.log1p("yt_likes_3d"))
        .select("tema", "topic", "duration", "censor",
                F.col(target).alias("event_days"),
                "days_observed_after_peak", *NUMERIC)
    )

    n_data = data.count()
    n_event = data.filter(F.col("censor") == 1).count()
    print(f"[data] target={target} isu={n_data} event={n_event} "
          f"censored={n_data - n_event} (duration 0 -> {EPS}: {n_zero})")

    asm_num = VectorAssembler(inputCols=NUMERIC, outputCol="num_vec")
    scaler = StandardScaler(inputCol="num_vec", outputCol="num_scaled",
                            withMean=True, withStd=True)
    aft = AFTSurvivalRegression(featuresCol="num_scaled", labelCol="duration",
                                censorCol="censor", maxIter=200,
                                quantileProbabilities=[0.5],
                                quantilesCol="quantiles")

    pipeline = Pipeline(stages=[asm_num, scaler, aft])

    # 5 lipatan per isu: satu baris = satu isu, tidak ada isu yang muncul
    # di latih dan uji sekaligus.
    folds = data.randomSplit([1.0 / N_FOLDS] * N_FOLDS, seed=SEED)
    oof = []
    for k in range(N_FOLDS):
        valid = folds[k]
        train = None
        for j in range(N_FOLDS):
            if j == k:
                continue
            train = folds[j] if train is None else train.unionByName(folds[j])
        model = pipeline.fit(train)
        pred = model.transform(valid).select(
            "tema", "topic", "duration", "censor", "event_days",
            "days_observed_after_peak", "prediction",
            MEDIAN_UDF("quantiles").alias("prediction_median"),
        )
        oof.extend(pred.collect())
        print(f"[fold {k + 1}] latih={train.count()} uji={valid.count()}")

    # Metrik out-of-fold.
    rows = [(r["duration"], int(r["censor"]), float(r["prediction"]))
            for r in oof]
    cidx, n_pairs = c_index(rows)
    unc = [(r["duration"], float(r["prediction"]),
            float(r["prediction_median"])) for r in oof
           if int(r["censor"]) == 1]

    def err_col(idx, bulat=False):
        vals = [max(1.0, round(r[idx])) if bulat else r[idx] for r in unc]
        rmse = (sum((r[0] - v) ** 2 for r, v in zip(unc, vals)) / len(unc)) ** 0.5
        mae = sum(abs(r[0] - v) for r, v in zip(unc, vals)) / len(unc)
        return rmse, mae

    rmse, mae = err_col(1)
    rmse_med, mae_med = err_col(2)
    rmse_bulat, mae_bulat = err_col(2, bulat=True)
    print(f"[metrik] C-index={cidx:.3f} (pasangan={n_pairs})")
    print(f"  mean   : RMSE={rmse:.3f} MAE={mae:.3f}")
    print(f"  median : RMSE={rmse_med:.3f} MAE={mae_med:.3f}")
    print(f"  median bulat: RMSE={rmse_bulat:.3f} MAE={mae_bulat:.3f}")

    # Kaplan-Meier keseluruhan + per tema, dipakai sebagai baseline.
    all_rows = data.select("tema", "duration", "censor").collect()
    km_all = km_rows([r["duration"] for r in all_rows],
                     [int(r["censor"]) for r in all_rows])
    baseline = km_median(km_all)
    if baseline != baseline:  # NaN
        baseline = float(sorted(r["duration"] for r in all_rows
                                if int(r["censor"]) == 1)[
            len([r for r in all_rows if int(r["censor"]) == 1]) // 2])
    rmse_b = (sum((a - baseline) ** 2 for a, _, _ in unc) / len(unc)) ** 0.5
    mae_b = sum(abs(a - baseline) for a, _, _ in unc) / len(unc)

    km_out = []
    km_medians = {}
    for tema in sorted({r["tema"] for r in all_rows}):
        d = [r["duration"] for r in all_rows if r["tema"] == tema]
        e = [int(r["censor"]) for r in all_rows if r["tema"] == tema]
        kr = km_rows(d, e)
        km_medians[tema] = km_median(kr)
        km_out.extend((tema, t, s, a, ev) for t, s, a, ev in kr)

    out = f"{args.base}/output"

    metrik = [
        ("n_isu", float(n_data)),
        ("n_event", float(n_event)),
        ("n_censored", float(n_data - n_event)),
        ("n_duration_diubah_0_ke_eps", float(n_zero)),
        ("c_index_oof", cidx),
        ("n_pasangan_c_index", float(n_pairs)),
        ("rmse_mean", rmse),
        ("mae_mean", mae),
        ("rmse_median", rmse_med),
        ("mae_median", mae_med),
        ("rmse_median_bulat", rmse_bulat),
        ("mae_median_bulat", mae_bulat),
        ("median_km_baseline", float(baseline)),
        ("rmse_baseline", rmse_b),
        ("mae_baseline", mae_b),
        ("c_index_baseline", 0.5),
        ("n_folds", float(N_FOLDS)),
        ("seed", float(SEED)),
    ]
    for tema, med in km_medians.items():
        metrik.append((f"median_km_{tema}", float(med)))

    write_csv(spark.createDataFrame(metrik, ["metrik", "nilai"]),
              f"{out}/aft{suffix}_metrics")

    pred_df = spark.createDataFrame(
        [(r["tema"], r["topic"], float(r["duration"]), int(r["censor"]),
          float(r["event_days"]) if r["event_days"] is not None else None,
          float(r["days_observed_after_peak"])
          if r["days_observed_after_peak"] is not None else None,
          float(r["prediction"]), float(r["prediction_median"]))
         for r in oof],
        ["tema", "topic", "duration", "censor", "event_days",
         "days_observed_after_peak", "prediction", "prediction_median"],
    )
    write_csv(pred_df, f"{out}/aft{suffix}_predictions")

    write_csv(spark.createDataFrame(km_out, ["tema", "time", "survival",
                                             "at_risk", "events"]),
              f"{out}/aft{suffix}_km")

    # Koefisien model final (fit semua data). Fitur numerik sudah distandarkan,
    # jadi koefisien dibaca per satu simpangan baku.
    final = pipeline.fit(data)
    coef = list(final.stages[-1].coefficients)
    names = list(NUMERIC)
    coef_df = spark.createDataFrame(
        [(n, float(c), float(math.exp(c)))
         for n, c in zip(names, coef)],
        ["fitur", "koefisien", "exp_koefisien"],
    )
    write_csv(coef_df, f"{out}/aft{suffix}_coefficients")

    print(f"Selesai. Hasil di {out}/aft{suffix}_*")
    spark.stop()


if __name__ == "__main__":
    main()
