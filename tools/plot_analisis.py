#!/usr/bin/env python3
"""plot_analisis.py - Gambar untuk empat hasil analisis Spark SQL.

Membaca CSV hasil app/analisis.py dari data/analisis/ lalu menulis PNG ke
assets/plot-analisis-*.png.

Ambil CSV dari HDFS (sekali):

    for n in 1_volume 2_domain 3_umur 4_tone; do
      docker exec -u hadoop namenode /opt/hadoop/bin/hdfs dfs -getmerge \
        /uas/kelompok2/isu_publik/output/analisis_$n /tmp/analisis_$n.csv
      docker cp namenode:/tmp/analisis_$n.csv data/analisis/analisis_$n.csv
    done

Jalankan dari folder mana pun:
    python tools/plot_analisis.py
    python tools/plot_analisis.py --dir /path/csv --out-dir /path/gambar
"""
import argparse
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMAS = ["Bencana", "Ekonomi", "Hiburan", "Politik", "Teknologi"]
WARNA = {
    "Bencana": "#d1495b",
    "Ekonomi": "#00798c",
    "Hiburan": "#edae49",
    "Politik": "#30638e",
    "Teknologi": "#6a994e",
}
BULAN = {
    "2026-06": "Jun", "2026-07": "Jul", "2026-08": "Agu",
    "2026-09": "Sep", "2026-10": "Okt", "2026-11": "Nov",
}


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default=os.path.join(ROOT, "data", "analisis"))
    ap.add_argument("--out-dir", default=os.path.join(ROOT, "assets"))
    ap.add_argument("--prefix", default="plot-analisis-")
    return ap.parse_args()


def baca(path):
    df = pd.read_csv(path)
    df.columns = [c.strip() for c in df.columns]
    return df


def angka(n):
    return f"{int(n):,}".replace(",", ".")


def rapikan(ax):
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)


def plot_volume(df, path):
    p = (df.pivot(index="bulan", columns="tema", values="berita")
           .reindex(columns=TEMAS))
    x = np.arange(len(p))
    fig, ax = plt.subplots(figsize=(9, 5))
    for t in TEMAS:
        ax.plot(x, p[t].values, marker="o", linewidth=2, markersize=5,
                color=WARNA[t], label=t)
        ax.annotate(angka(p[t].values[-1]), (x[-1], p[t].values[-1]),
                    xytext=(6, 0), textcoords="offset points",
                    fontsize=8, color=WARNA[t], va="center")
    ax.set_xticks(x, [BULAN.get(b, b) for b in p.index])
    ax.set_xlim(-0.2, len(p) - 0.55)
    ax.set_xlabel("Bulan")
    ax.set_ylabel("Jumlah berita")
    ax.set_title("Volume berita per tema per bulan (Jun–Nov 2026)")
    ax.grid(axis="y", alpha=0.3)
    ax.legend(frameon=False, ncol=5, loc="upper left")
    rapikan(ax)
    fig.tight_layout()
    fig.savefig(path, dpi=160)
    plt.close(fig)


def _topik_bar(ax, labels, values, color, title):
    y = np.arange(len(labels))[::-1]
    ax.barh(y, values, color=color, height=0.65)
    ax.set_yticks(y, labels)
    ax.set_title(title, fontsize=9.5, loc="left")
    ax.tick_params(axis="y", labelsize=8)
    ax.grid(axis="x", alpha=0.3)
    rapikan(ax)
    for yi, v in zip(y, values):
        ax.text(v, yi, " " + angka(v), va="center", fontsize=7.5)


def plot_domain(df, path):
    news = df[df["kind"] == "news"]
    yt = df[df["kind"].isin(["video", "comment"])]
    yt = (yt.groupby(["tema", "source_domain"], as_index=False)["jumlah"].sum())

    fig, axes = plt.subplots(len(TEMAS), 2, figsize=(12, 13),
                             constrained_layout=True)
    for i, t in enumerate(TEMAS):
        ax = axes[i, 0]
        d = (news[news.tema == t].nlargest(5, "jumlah")
             .sort_values("jumlah"))
        _topik_bar(ax, [s[:26] for s in d.source_domain], d.jumlah.values,
                   "#4c78a8", f"{t} — media berita (berita)")

        ax = axes[i, 1]
        d = (yt[yt.tema == t].nlargest(5, "jumlah")
             .sort_values("jumlah"))
        _topik_bar(ax, [s[:26] for s in d.source_domain], d.jumlah.values,
                   "#f58518", f"{t} — channel YouTube (video + komentar)")

    fig.suptitle("Media berita dan channel YouTube dominan per tema",
                 fontsize=13)
    fig.savefig(path, dpi=160)
    plt.close(fig)


def plot_umur(df, path):
    d = df.set_index("tema").reindex(TEMAS).reset_index()
    x = np.arange(len(d))
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.8),
                                   constrained_layout=True)

    w = 0.38
    b1 = ax1.bar(x - w / 2, d.n_censored_half, w,
                 label="censored_half (<50% puncak)", color="#e09f3e")
    b2 = ax1.bar(x + w / 2, d.n_censored_threshold, w,
                 label="censored_threshold (<10% puncak)", color="#9e2a2b")
    ax1.bar_label(b1, fontsize=8, padding=2)
    ax1.bar_label(b2, fontsize=8, padding=2)
    ax1.set_xticks(x, d.tema, rotation=20, ha="right")
    ax1.set_ylabel("Jumlah isu")
    ax1.set_title("Isu censored per tema", loc="left")
    ax1.grid(axis="y", alpha=0.3)
    ax1.legend(frameon=False, fontsize=8)
    rapikan(ax1)

    y = np.arange(len(d))[::-1]
    ax2.hlines(y, d.median_half, d.median_threshold,
               color="#bbbbbb", linewidth=2, zorder=1)
    ax2.scatter(d.median_half, y, s=55, color="#e09f3e", zorder=2,
                label="median days_to_half")
    ax2.scatter(d.median_threshold, y, s=55, color="#9e2a2b", zorder=2,
                label="median days_to_threshold")
    for yi, a, b in zip(y, d.median_half, d.median_threshold):
        # Label half di bawah, threshold di atas, supaya tetap terbaca
        # ketika nilainya sama (mis. Teknologi 3,0 vs 3,0).
        ax2.text(a, yi - 0.20, f"{a:.1f}", ha="center", fontsize=7.5,
                 color="#9c5b00")
        ax2.text(b, yi + 0.20, f"{b:.1f}", ha="center", fontsize=7.5,
                 color="#9e2a2b")
    ax2.set_yticks(y, d.tema)
    ax2.set_xlabel("Hari sejak puncak")
    ax2.set_title("Median umur isu per tema", loc="left")
    ax2.grid(axis="x", alpha=0.3)
    ax2.legend(frameon=False, fontsize=8, loc="lower right")
    rapikan(ax2)

    fig.suptitle("Umur isu per tema (censored = belum mencapai ambang)")
    fig.savefig(path, dpi=160)
    plt.close(fig)


def plot_tone(df, path):
    d = df.set_index("tema").reindex(TEMAS).reset_index()
    y = np.arange(len(d))[::-1]
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.8),
                                   constrained_layout=True)

    h = 0.38
    ax1.barh(y + h / 2, d.mean_all, h, label="mean_all", color="#9ecae1")
    ax1.barh(y - h / 2, d.mean_nonzero, h, label="mean_nonzero",
             color="#08519c")
    ax1.axvline(0, color="#444444", linewidth=0.8)
    ax1.set_yticks(y, d.tema)
    ax1.set_xlabel("Skor tone")
    ax1.set_title("Rata-rata tone per tema", loc="left")
    ax1.grid(axis="x", alpha=0.3)
    ax1.legend(frameon=False, fontsize=8)
    rapikan(ax1)
    for yi, a, b in zip(y, d.mean_all, d.mean_nonzero):
        ax1.text(a, yi + h / 2, f" {a:.2f}", va="center", fontsize=7.5)
        ax1.text(b, yi - h / 2, f" {b:.2f}", va="center", fontsize=7.5)

    b = ax2.barh(y, d.persen_nonzero, 0.55, color="#41ab5d")
    ax2.bar_label(b, fmt="%.1f%%", fontsize=8, padding=2)
    ax2.set_yticks(y, d.tema)
    ax2.set_xlabel("Berita dengan tone ≠ 0 (%)")
    ax2.set_xlim(0, max(d.persen_nonzero) * 1.25)
    ax2.set_title("Proporsi berita berskor sentimen", loc="left")
    ax2.grid(axis="x", alpha=0.3)
    rapikan(ax2)

    fig.suptitle("Tone per tema (mayoritas 0 = tidak ada skor sentimen)")
    fig.savefig(path, dpi=160)
    plt.close(fig)


def main():
    args = parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    p = args.prefix

    f1 = os.path.join(args.dir, "analisis_1_volume.csv")
    f2 = os.path.join(args.dir, "analisis_2_domain.csv")
    f3 = os.path.join(args.dir, "analisis_3_umur.csv")
    f4 = os.path.join(args.dir, "analisis_4_tone.csv")

    plot_volume(baca(f1), os.path.join(args.out_dir, p + "1-volume.png"))
    plot_domain(baca(f2), os.path.join(args.out_dir, p + "2-domain.png"))
    plot_umur(baca(f3), os.path.join(args.out_dir, p + "3-umur.png"))
    plot_tone(baca(f4), os.path.join(args.out_dir, p + "4-tone.png"))

    print("plot tersimpan:")
    for n in ("1-volume", "2-domain", "3-umur", "4-tone"):
        print("  " + os.path.join(args.out_dir, p + n + ".png"))


if __name__ == "__main__":
    main()
