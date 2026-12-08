#!/usr/bin/env python3
"""aft_plot.py - Plot hasil AFT: Kaplan-Meier, conditional survival, dan
prediksi vs aktual.

Input CSV dari HDFS (output/aft_* atau output/aft_threshold_*):

    for n in metrics km predictions; do
      docker exec -u hadoop namenode /opt/hadoop/bin/hdfs dfs -getmerge \
        /uas/kelompok2/isu_publik/output/aft_$n /tmp/aft_$n.csv
      docker cp namenode:/tmp/aft_$n.csv data/aft/aft_$n.csv
    done

Jalankan dari folder mana pun:
    python tools/aft_plot.py
    python tools/aft_plot.py --target threshold
"""
import argparse
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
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


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default=os.path.join(ROOT, "data", "aft"))
    ap.add_argument("--out-dir", default=os.path.join(ROOT, "assets"))
    ap.add_argument("--target", choices=["half", "threshold"], default="half")
    ap.add_argument("--suffix", default=None,
                    help="akhiran nama CSV; default otomatis per target")
    ap.add_argument("--out-prefix", default=None,
                    help="prefix nama PNG; default otomatis per target")
    ap.add_argument("--target-label", default=None,
                    help="label target di judul plot")
    return ap.parse_args()


def baca_metrik(path):
    d = pd.read_csv(path)
    return dict(zip(d.metrik, d.nilai))


def plot_km(km, metrik, path, target_label):
    fig, ax = plt.subplots(figsize=(8.6, 5))
    for t in TEMAS:
        d = km[km.tema == t].sort_values("time")
        if d.empty:
            continue
        ax.step(d.time, d.survival, where="post", color=WARNA[t],
                linewidth=2, label=t)
    ax.axhline(0.5, color="#888888", linestyle="--", linewidth=0.9)
    ax.set_xlabel("Hari sejak puncak")
    ax.set_ylabel("S(t) — peluang belum event")
    ax.set_ylim(0, 1.02)
    ax.set_xlim(0, max(km.time.max(), 1) + 1)
    ax.set_title(f"Kaplan–Meier umur isu per tema ({target_label})")
    ax.grid(alpha=0.3)
    ax.legend(frameon=False, ncol=5, loc="upper right", fontsize=8)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    meds = [f"{t} {metrik[f'median_km_{t}']:.0f}"
            for t in TEMAS if f"median_km_{t}" in metrik
            and metrik[f"median_km_{t}"] == metrik[f"median_km_{t}"]]
    ax.text(0.01, 0.03,
            "Median KM (hari): " + " · ".join(meds),
            transform=ax.transAxes, fontsize=8, color="#555555",
            bbox=dict(facecolor="white", edgecolor="none", alpha=0.85,
                      pad=2.0))
    fig.tight_layout()
    fig.savefig(path, dpi=160)
    plt.close(fig)


def km_curve(durations, censors):
    """Kaplan-Meier sederhana: daftar (time, S(t), at_risk, events)."""
    times = sorted({d for d, c in zip(durations, censors) if c == 1})
    n = len(durations)
    s = 1.0
    rows = [(0.0, 1.0, n, 0)]
    for t in times:
        at_risk = sum(1 for d in durations if d >= t)
        ev = sum(1 for d, c in zip(durations, censors)
                 if d == t and c == 1)
        s *= 1.0 - ev / at_risk
        rows.append((float(t), s, at_risk, ev))
    return rows


def conditional_survival(pred, starts=(0, 1, 2, 3), horizons=(1, 2),
                         kmax=6):
    """S(t+k)/S(t): peluang masih aktif k hari lagi, diberikan aktif t hari.

    Mengembalikan (tabel, kurva). Tabel berisi baris per (grup, t);
    kurva hanya untuk gabungan semua tema.
    """
    import numpy as np

    def rows_for(d):
        return km_curve(d.duration.tolist(), d.censor.tolist())

    def surv(rows, t):
        v = 1.0
        for time, s, _, _ in rows:
            if time <= t:
                v = s
        return v

    tabel = []
    grup = [("Semua", pred)] + [(t, pred[pred.tema == t]) for t in TEMAS]
    for nama, d in grup:
        if d.empty:
            continue
        rows = rows_for(d)
        for t0 in starts:
            s0 = surv(rows, t0)
            n_risk = int((d.duration > t0).sum())
            if s0 <= 0 or n_risk == 0:
                continue
            rec = {"grup": nama, "t": t0, "n_at_risk": n_risk,
                   "S_t": s0}
            for k in horizons:
                rec[f"surv_plus_{k}"] = surv(rows, t0 + k) / s0
            tabel.append(rec)

    rows = rows_for(pred)
    kurva = {}
    for t0 in starts:
        s0 = surv(rows, t0)
        if s0 <= 0:
            continue
        kurva[t0] = [surv(rows, t0 + k) / s0 for k in range(kmax + 1)]
    return pd.DataFrame(tabel), kurva


def plot_conditional(kurva, pred, path, target_label):
    import numpy as np

    warna = plt.cm.viridis(np.linspace(0.15, 0.72, len(kurva)))
    fig, ax = plt.subplots(figsize=(8.6, 5))
    for (t0, ys), c in zip(sorted(kurva.items()), warna):
        n = int((pred.duration > t0).sum())
        ax.step(range(len(ys)), ys, where="post", color=c, linewidth=2,
                label=f"t={t0} hari (n={n})")
    ax.axhline(0.5, color="#888888", linestyle="--", linewidth=0.9)
    ax.set_xlabel("Tambahan hari (k)")
    ax.set_ylabel("P(masih aktif k hari lagi | aktif t hari)")
    ax.set_ylim(0, 1.02)
    ax.set_xlim(0, 6.2)
    ax.set_title(f"Conditional survival setelah puncak ({target_label})")
    ax.grid(alpha=0.3)
    ax.legend(frameon=False, ncol=4, fontsize=8, loc="upper right")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.text(0.01, 0.03,
            "Garis putus-putus = peluang 50%",
            transform=ax.transAxes, fontsize=8, color="#555555",
            bbox=dict(facecolor="white", edgecolor="none", alpha=0.85,
                      pad=2.0))
    fig.tight_layout()
    fig.savefig(path, dpi=160)
    plt.close(fig)


def plot_prediksi(pred, metrik, path, target_label):
    """Scatter aktual vs prediksi, dengan panel zoom agar titik padat terbaca."""
    import numpy as np

    unc = pred[pred.censor == 1].copy()
    # Jitter horizontal kecil karena durasi aktual diskrit (hari integer),
    # supaya titik yang menumpuk tetap terlihat jumlahnya.
    rng = np.random.default_rng(42)
    jitter = pd.Series(rng.uniform(-0.18, 0.18, len(unc)), index=unc.index)

    fig, axes = plt.subplots(1, 2, figsize=(11.2, 5.0),
                             gridspec_kw={"width_ratios": [2.1, 1]})

    for ax in axes:
        for t in TEMAS:
            d = unc[unc.tema == t]
            if d.empty:
                continue
            ax.scatter(d["duration"] + jitter.loc[d.index], d["prediction_median"],
                       s=28, alpha=0.7, color=WARNA[t], label=t,
                       edgecolor="white", linewidth=0.4)
        ax.grid(alpha=0.25)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)
        ax.set_xlabel("Durasi aktual (hari)")
        ax.set_ylabel("Prediksi median AFT (hari)")

    # Panel kiri: zoom ke area tempat sebagian besar titik berada.
    zoom = 6.5
    axes[0].plot([0, zoom], [0, zoom], color="#666666", linestyle="--",
                 linewidth=1, label="prediksi = aktual")
    axes[0].set_xlim(0, zoom)
    axes[0].set_ylim(0, zoom)
    n_zoom = int(((unc["duration"] <= 6) & (unc["prediction_median"] <= 6)).sum())
    axes[0].set_title(f"Zoom 0–6 hari ({n_zoom}/{len(unc)} isu)")
    axes[0].legend(frameon=False, fontsize=8, loc="upper left", ncol=2)

    # Panel kanan: semua data termasuk outlier.
    lim = max(unc.duration.max(), unc.prediction_median.max()) + 1
    axes[1].plot([0, lim], [0, lim], color="#666666", linestyle="--",
                 linewidth=1)
    axes[1].set_xlim(0, lim)
    axes[1].set_ylim(0, lim)
    axes[1].set_title("Semua data (dengan outlier)")

    c = metrik.get("c_index_oof", float("nan"))
    r = metrik.get("rmse_median", float("nan"))
    m = metrik.get("mae_median", float("nan"))
    fig.suptitle(f"Prediksi vs aktual ({target_label}) — "
                 f"C-index={c:.3f} · RMSE={r:.2f} · MAE={m:.2f}",
                 fontsize=10)
    fig.tight_layout()
    fig.savefig(path, dpi=160)
    plt.close(fig)


def main():
    args = parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    suffix = args.suffix
    if suffix is None:
        suffix = "" if args.target == "half" else f"_{args.target}"
    out_prefix = args.out_prefix
    if out_prefix is None:
        out_prefix = "plot-aft" if args.target == "half" else f"plot-aft-{args.target}"
    target_label = args.target_label
    if target_label is None:
        target_label = ("days_to_half" if args.target == "half"
                        else "days_to_threshold")

    metrik = baca_metrik(os.path.join(args.dir, f"aft{suffix}_metrics.csv"))
    km = pd.read_csv(os.path.join(args.dir, f"aft{suffix}_km.csv"))
    pred = pd.read_csv(os.path.join(args.dir, f"aft{suffix}_predictions.csv"))

    p1 = os.path.join(args.out_dir, f"{out_prefix}-km.png")
    p2 = os.path.join(args.out_dir, f"{out_prefix}-prediksi.png")
    p3 = os.path.join(args.out_dir, f"{out_prefix}-conditional.png")
    plot_km(km, metrik, p1, target_label)
    plot_prediksi(pred, metrik, p2, target_label)

    tabel, kurva = conditional_survival(pred)
    csv_path = os.path.join(args.dir, f"aft{suffix}_conditional.csv")
    tabel.to_csv(csv_path, index=False)
    plot_conditional(kurva, pred, p3, target_label)

    print("plot tersimpan:")
    print("  " + p1)
    print("  " + p2)
    print("  " + p3)
    print("tabel conditional:")
    print("  " + csv_path)


if __name__ == "__main__":
    main()
