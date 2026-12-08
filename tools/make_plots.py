#!/usr/bin/env python3
"""make_plots.py - Gambar 4 plot validasi dari output Spark.

Input adalah CSV hasil `reprocess.py` yang sudah diambil dari HDFS.
Pakai -getmerge (tanpa glob, aman dari ekspansi shell host):

    docker exec -u hadoop namenode /opt/hadoop/bin/hdfs dfs -getmerge \
        /uas/kelompok2/isu_publik/processed/daily_csv /tmp/daily.csv
    docker cp namenode:/tmp/daily.csv data/daily.csv
    docker exec -u hadoop namenode /opt/hadoop/bin/hdfs dfs -getmerge \
        /uas/kelompok2/isu_publik/processed/ml_csv /tmp/ml.csv
    docker cp namenode:/tmp/ml.csv data/ml.csv

Alternatif: `hdfs dfs -cat '.../part-*.csv'` (glob WAJIB dikutip, kalau tidak
di-expand shell host lebih dulu dan gagal/keliru).

Jalankan lokal (butuh pandas + matplotlib), dari folder mana pun:
    python tools/make_plots.py
    cd tools && python make_plots.py
    python tools/make_plots.py --daily /path/ke/daily.csv --ml /path/ke/ml.csv --out-dir /path/out

Default path dihitung dari lokasi skrip (root repo), bukan dari current directory.
"""
import argparse
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

# Anchor ke root repo (folder induk tools/), bukan ke current working directory,
# supaya skrip tetap benar walau dijalankan dari dalam tools/.
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--daily", default=os.path.join(ROOT, "data", "daily.csv"))
    ap.add_argument("--ml", default=os.path.join(ROOT, "data", "ml.csv"))
    ap.add_argument("--out-dir", default=os.path.join(ROOT, "assets"))
    ap.add_argument("--prefix", default="plot-")
    return ap.parse_args()


def load_inputs(daily_path, ml_path):
    for path in (daily_path, ml_path):
        if not os.path.isfile(path):
            raise SystemExit(
                f"File tidak ditemukan: {path}\n"
                "Ambil dulu dari HDFS (-getmerge + docker cp), atau lewatkan "
                "--daily/--ml dengan path eksplisit."
            )
    daily = pd.read_csv(daily_path)
    ml = pd.read_csv(ml_path)

    for col in ("censored_half", "censored_threshold", "left_censored", "peak_in_first_3d"):
        if col in ml.columns:
            ml[col] = ml[col].astype(str).str.lower().isin(["true", "1", "1.0"])

    ml["days_to_half"] = pd.to_numeric(ml["days_to_half"], errors="coerce")
    ml["days_to_threshold"] = pd.to_numeric(ml["days_to_threshold"], errors="coerce")
    ml["days_observed_after_peak"] = pd.to_numeric(
        ml["days_observed_after_peak"], errors="coerce"
    )
    return daily, ml


def make_lifespan_boxplot(ml, out_path):
    temas = sorted(ml["tema"].unique())
    df = ml.assign(
        lifespan=ml["days_to_threshold"].fillna(ml["days_observed_after_peak"])
    )
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.boxplot([df.loc[df.tema == t, "lifespan"] for t in temas], showmeans=True)
    ax.set_xticks(range(1, len(temas) + 1))
    ax.set_xticklabels(temas)
    ax.set_ylabel("Hari sejak puncak s.d. <10% puncak (censored_threshold = batas bawah)")
    ax.set_title("Distribusi umur isu per tema (berdasarkan deret berita)")
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def make_threshold_hist(ml, out_path):
    temas = sorted(ml["tema"].unique())
    fig, axes = plt.subplots(
        1, len(temas), figsize=(3.2 * len(temas), 3.5), sharey=True, squeeze=False
    )
    for ax, t in zip(axes[0], temas):
        d = ml.loc[(ml.tema == t) & ~ml.censored_threshold, "days_to_threshold"].dropna()
        ax.hist(d, bins=10, color="#4C72B0")
        ax.set_title(f"{t} (n={len(d)})")
        ax.set_xlabel("days_to_threshold")
    axes[0][0].set_ylabel("Jumlah isu")
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def make_censored_share(ml, out_path):
    temas = sorted(ml["tema"].unique())
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.bar(
        temas,
        ml.groupby("tema")["censored_threshold"].mean().reindex(temas).values,
        color="#DD8452",
    )
    ax.set_ylabel("Proporsi censored_threshold")
    ax.set_ylim(0, 1)
    ax.set_title("Isu belum meluruh s.d. 30 Nov 2026")
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def make_volume_composition(daily, out_path):
    temas = sorted(daily["tema"].unique())
    tot = (
        daily.groupby("tema")[["news_volume", "video_volume", "comment_volume"]]
        .sum()
        .reindex(temas)
    )
    fig, ax = plt.subplots(figsize=(7, 4.5))
    tot.plot(kind="bar", stacked=True, ax=ax)
    ax.set_ylabel("Jumlah baris")
    ax.set_title("Komposisi data per tema (news / video / comment)")
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def main():
    args = parse_args()
    daily, ml = load_inputs(args.daily, args.ml)
    os.makedirs(args.out_dir, exist_ok=True)
    p = args.prefix

    make_volume_composition(daily, os.path.join(args.out_dir, p + "row_composition_per_tema.png"))
    make_censored_share(ml, os.path.join(args.out_dir, p + "censored_share_per_tema.png"))
    make_threshold_hist(ml, os.path.join(args.out_dir, p + "days_to_threshold_hist_per_tema.png"))
    make_lifespan_boxplot(ml, os.path.join(args.out_dir, p + "lifespan_boxplot_per_tema.png"))

    print(f"input daily = {args.daily}")
    print(f"input ml    = {args.ml}")
    print(f"daily={len(daily)} baris, ml={len(ml)} isu")
    print(f"censored_half={int(ml['censored_half'].sum())}, "
          f"censored_threshold={int(ml['censored_threshold'].sum())}")
    print(f"plot tersimpan di {args.out_dir}/{p}*.png")


if __name__ == "__main__":
    main()
