#!/usr/bin/env python3
"""nb_plot.py - Gambar confusion matrix Naive Bayes dari CSV Spark.

Container Spark tidak memuat matplotlib, jadi plot dibuat di host setelah CSV
diambil dari HDFS:

    docker exec -u hadoop namenode /opt/hadoop/bin/hdfs dfs -getmerge \
        /uas/kelompok2/isu_publik/output/nb_confusion /tmp/nb_confusion.csv
    docker cp namenode:/tmp/nb_confusion.csv data/nb/nb_confusion.csv
    python tools/nb_plot.py

Default input  : data/nb/nb_confusion.csv
Default output : assets/nb_confusion.png
"""
import argparse
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--confusion",
                    default=os.path.join(ROOT, "data", "nb", "nb_confusion.csv"))
    ap.add_argument("--out",
                    default=os.path.join(ROOT, "assets", "nb_confusion.png"))
    return ap.parse_args()


def main():
    args = parse_args()
    df = pd.read_csv(args.confusion)
    pivot = df.pivot_table(index="tema_asli", columns="tema_prediksi",
                           values="jumlah", aggfunc="sum", fill_value=0)
    order = ["Bencana", "Ekonomi", "Hiburan", "Politik", "Teknologi"]
    order = [t for t in order if t in pivot.index]
    pivot = pivot.reindex(index=order, columns=order, fill_value=0)

    fig, ax = plt.subplots(figsize=(6.4, 5.2))
    im = ax.imshow(pivot.values, cmap="Blues")
    ax.set_xticks(range(len(order)), order, rotation=30, ha="right")
    ax.set_yticks(range(len(order)), order)
    ax.set_xlabel("Prediksi")
    ax.set_ylabel("Tema asli")
    ax.set_title("Confusion matrix Naive Bayes (data uji 20%)")

    vmax = pivot.values.max()
    for i in range(len(order)):
        for j in range(len(order)):
            v = int(pivot.values[i, j])
            ax.text(j, i, f"{v:,}".replace(",", "."), ha="center", va="center",
                    fontsize=9,
                    color="white" if v > vmax * 0.55 else "black")

    fig.colorbar(im, ax=ax, fraction=0.046, pad=0.04)
    fig.tight_layout()
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    fig.savefig(args.out, dpi=160)
    print(f"confusion tersimpan di {args.out}")


if __name__ == "__main__":
    main()
