#!/usr/bin/env python3
"""naive_bayes.py - Klasifikasi tema berita dengan Spark MLlib.

Alur:
    raw_clean (kind='news')
      -> buang URL kembar (artikel yang masuk beberapa topik sekaligus)
      -> teks = title + snippet
      -> Tokenizer -> HashingTF -> IDF -> NaiveBayes

Split 80/20 (seed=42). Metrik: accuracy, macro-F1, precision/recall per tema,
confusion matrix, dan tabel topik dengan akurasi terendah. Ditambah eksperimen
skala latih 25/50/100% (data uji tetap) untuk melihat pengaruh jumlah data.

Jalankan di container Spark:
    spark-submit --master spark://spark-master:7077 \
        --driver-memory 512m /opt/spark-apps/naive_bayes.py

Hasil ditulis sebagai CSV satu part ke <base>/output/nb_* agar mudah diambil
dengan hdfs dfs -getmerge. Plot dibuat lokal oleh tools/nb_plot.py.
"""
import argparse
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import NaiveBayes
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import HashingTF, IDF, StringIndexer, Tokenizer
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

DEFAULT_BASE = "hdfs://namenode:8020/uas/kelompok2/isu_publik"
NUM_FEATURES = 1 << 18
SEED = 42


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=DEFAULT_BASE)
    ap.add_argument("--fractions", default="0.25,0.5,1.0",
                    help="fraksi data latih untuk eksperimen skala")
    return ap.parse_args()


def macro_scores(confusion, n_labels):
    """Hitung precision/recall/F1 per label dari baris (label, prediction, count)."""
    tp = {c: 0 for c in range(n_labels)}
    fp = {c: 0 for c in range(n_labels)}
    fn = {c: 0 for c in range(n_labels)}
    support = {c: 0 for c in range(n_labels)}
    for row in confusion:
        lab, pred, n = int(row["label"]), int(row["prediction"]), row["count"]
        support[lab] += n
        if lab == pred:
            tp[lab] += n
        else:
            fp[pred] += n
            fn[lab] += n

    rows, f1s = [], []
    for c in range(n_labels):
        p = tp[c] / (tp[c] + fp[c]) if tp[c] + fp[c] else 0.0
        r = tp[c] / (tp[c] + fn[c]) if tp[c] + fn[c] else 0.0
        f1 = 2 * p * r / (p + r) if p + r else 0.0
        rows.append((c, p, r, f1, support[c]))
        f1s.append(f1)
    return rows, sum(f1s) / len(f1s)


def write_csv(df, path):
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(path)


def main():
    args = parse_args()
    spark = (
        SparkSession.builder
        .appName("isu-publik-naive-bayes")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = spark.read.parquet(f"{args.base}/processed/raw_clean")
    news = raw.filter(F.col("kind") == "news")

    # Artikel yang URL-nya muncul di lebih dari satu topik punya label tema
    # ganda. Buang semuanya (bukan pilih salah satu) supaya label uji bersih
    # dan tidak ada kebocoran antar-split.
    per_url = F.count("*").over(Window.partitionBy("url"))
    data = (
        news.withColumn("n_url", per_url)
        .filter(F.col("n_url") == 1)
        .withColumn("text", F.trim(F.concat_ws(
            " ", F.coalesce(F.col("title"), F.lit("")),
            F.coalesce(F.col("snippet"), F.lit("")),
        )))
        .filter(F.length("text") > 0)
        .select("tema", "topic", "url", "text")
        .cache()
    )

    n_data = data.count()
    dist = data.groupBy("tema").count().orderBy(F.desc("count")).collect()
    n_mayoritas = dist[0]["count"]
    baseline = n_mayoritas / n_data
    print(f"[data] berita unik = {n_data}; mayoritas {dist[0]['tema']} "
          f"{n_mayoritas} ({baseline:.1%})")

    indexer = StringIndexer(inputCol="tema", outputCol="label").fit(data)
    labels = list(indexer.labels)
    indexed = indexer.transform(data).cache()
    indexed.count()
    data.unpersist()

    train, test = indexed.randomSplit([0.8, 0.2], seed=SEED)
    train.cache()
    test.cache()
    n_train, n_test = train.count(), test.count()
    indexed.unpersist()
    print(f"[split] latih={n_train} uji={n_test} seed={SEED}")

    tokenizer = Tokenizer(inputCol="text", outputCol="words")
    hashing = HashingTF(inputCol="words", outputCol="rawFeatures",
                        numFeatures=NUM_FEATURES)
    idf = IDF(inputCol="rawFeatures", outputCol="features", minDocFreq=2)
    nb = NaiveBayes(smoothing=1.0, modelType="multinomial", labelCol="label",
                    featuresCol="features", predictionCol="prediction")

    t0 = time.time()
    model = Pipeline(stages=[tokenizer, hashing, idf, nb]).fit(train)
    train_seconds = time.time() - t0

    t0 = time.time()
    pred = model.transform(test).cache()
    predict_seconds = time.time() - t0

    acc = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy"
    ).evaluate(pred)

    confusion = (
        pred.groupBy("label", "prediction").count()
        .orderBy("label", "prediction").collect()
    )
    per_class, macro_f1 = macro_scores(confusion, len(labels))

    print(f"[nb] accuracy={acc:.4f} macro-F1={macro_f1:.4f} "
          f"baseline={baseline:.4f}")
    for c, p, r, f1, sup in per_class:
        print(f"  {labels[c]:<10} P={p:.3f} R={r:.3f} F1={f1:.3f} n={sup}")

    out = f"{args.base}/output"

    # 1) metrik ringkas
    metrik = spark.createDataFrame(
        [
            ("n_data", float(n_data)),
            ("n_train", float(n_train)),
            ("n_test", float(n_test)),
            ("baseline_mayoritas", baseline),
            ("accuracy", acc),
            ("macro_f1", macro_f1),
            ("train_seconds", train_seconds),
            ("predict_seconds", predict_seconds),
            ("num_features", float(NUM_FEATURES)),
            ("smoothing", 1.0),
        ],
        ["metrik", "nilai"],
    )
    write_csv(metrik, f"{out}/nb_metrics")

    # 2) precision/recall/F1 per tema
    per_class_df = spark.createDataFrame(
        [(labels[c], float(p), float(r), float(f1), int(sup))
         for c, p, r, f1, sup in per_class],
        ["tema", "precision", "recall", "f1", "support"],
    )
    write_csv(per_class_df, f"{out}/nb_per_tema")

    # 3) confusion matrix dengan nama tema (mudah diplot lokal)
    conf_df = spark.createDataFrame(
        [(labels[int(row["label"])], labels[int(row["prediction"])],
          int(row["count"])) for row in confusion],
        ["tema_asli", "tema_prediksi", "jumlah"],
    )
    write_csv(conf_df, f"{out}/nb_confusion")

    # 4) topik dengan akurasi terendah (minimal 10 berita uji)
    topik = (
        pred.withColumn("benar", F.when(F.col("label") == F.col("prediction"), 1)
                        .otherwise(0))
        .groupBy("topic", "tema")
        .agg(F.count("*").alias("n_uji"),
             F.round(F.avg("benar"), 3).alias("akurasi"))
        .filter(F.col("n_uji") >= 10)
        .orderBy("akurasi", F.desc("n_uji"))
        .limit(20)
    )
    write_csv(topik, f"{out}/nb_topik_salah")

    # 5) eksperimen skala latih: 25/50/100%, data uji sama
    skala = []
    for frac in [float(x) for x in args.fractions.split(",") if x.strip()]:
        subset = train if frac >= 1.0 else train.sample(False, frac, seed=SEED)
        n_sub = subset.count()
        t0 = time.time()
        m = Pipeline(stages=[tokenizer, hashing, idf, nb]).fit(subset)
        secs = time.time() - t0
        p = m.transform(test)
        a = MulticlassClassificationEvaluator(
            labelCol="label", predictionCol="prediction", metricName="accuracy"
        ).evaluate(p)
        crows = p.groupBy("label", "prediction").count().collect()
        _, mf1 = macro_scores(crows, len(labels))
        skala.append((frac, n_sub, n_test, a, mf1, secs))
        print(f"[skala] fraksi={frac:.2f} latih={n_sub} "
              f"acc={a:.4f} macro-F1={mf1:.4f} waktu={secs:.1f}s")

    skala_df = spark.createDataFrame(
        [(f, int(n), int(nt), a, m, s) for f, n, nt, a, m, s in skala],
        ["fraksi_latih", "n_latih", "n_uji", "accuracy", "macro_f1",
         "waktu_detik"],
    )
    write_csv(skala_df, f"{out}/nb_skala")

    print(f"Selesai. Hasil di {out}/nb_*")
    spark.stop()


if __name__ == "__main__":
    main()
