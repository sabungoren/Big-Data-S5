#!/usr/bin/env python3
"""2_build_ml_dataset.py - Time series harian (news/video/comment), target y dari deret NEWS, prediktor X fase awal.

Contoh:
  python 2_build_ml_dataset.py
  python 2_build_ml_dataset.py --raw-dir raw_data_test --out-dir out_test
"""
import argparse
import glob
import json
import os
import warnings

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy.optimize import curve_fit
from scipy.signal import find_peaks

START_DAY = pd.Timestamp("2026-06-01")
END_DAY = pd.Timestamp("2026-11-30")
FULL_IDX = pd.date_range(START_DAY, END_DAY, freq="D")
KINDS = ["news", "video", "comment"]


def load_raw(raw_dir):
    rows = []
    for p in sorted(glob.glob(os.path.join(raw_dir, "*.json"))):
        try:
            with open(p, encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, ValueError):
            print(f"[WARN] lewati file rusak: {p}")
            continue
        if isinstance(data, list):
            rows.extend(data)
    df = pd.DataFrame(rows)
    if df.empty:
        raise SystemExit(f"Tidak ada data di {raw_dir}/*.json - jalankan 1_scrape_news.py dulu.")
    df["published_at"] = pd.to_datetime(df["published_at"], format="mixed", utc=True, errors="coerce")
    n_bad = int(df["published_at"].isna().sum())
    if n_bad:
        print(f"[WARN] {n_bad} record dibuang (published_at tidak valid)")
    df = df.dropna(subset=["published_at"]).copy()
    df["date"] = df["published_at"].dt.tz_convert("UTC").dt.tz_localize(None).dt.normalize()
    df = df[(df["date"] >= START_DAY) & (df["date"] <= END_DAY)].copy()
    df["tone"] = pd.to_numeric(df["tone"], errors="coerce")
    df["kind"] = df["kind"].fillna("news") if "kind" in df else "news"
    met = df["metrics"] if "metrics" in df else pd.Series([{}] * len(df), index=df.index)
    for k in ("views", "likes", "comments"):
        df[f"m_{k}"] = pd.to_numeric(met.map(lambda m, k=k: m.get(k, 0) if isinstance(m, dict) else 0),
                                     errors="coerce").fillna(0)
    df = df.drop_duplicates(subset=["topic", "url"]).reset_index(drop=True)
    vc = df["kind"].value_counts()
    print(f"Total baris mentah: {len(df)} (news={vc.get('news', 0)}, video={vc.get('video', 0)}, "
          f"comment={vc.get('comment', 0)})")
    if len(df) < 50000:
        print("[PERHATIAN] total baris < 50.000 - tambah topik/sumber atau jalankan ulang scraping.")
    return df


def build_daily(df):
    out = {}
    for (tema, topic), g in df.groupby(["tema", "topic"]):
        a = (g.groupby(["date", "kind"]).size().unstack(fill_value=0)
             .reindex(columns=KINDS, fill_value=0).reindex(FULL_IDX, fill_value=0))
        a.columns = [f"{k}_volume" for k in KINDS]
        a["total_volume"] = a.sum(axis=1)
        o = g.groupby("date").agg(unique_domains=("source_domain", "nunique"), mean_tone=("tone", "mean"),
                                  yt_views=("m_views", "sum"), yt_likes=("m_likes", "sum")).reindex(FULL_IDX)
        a = a.join(o)
        for c in ("unique_domains", "yt_views", "yt_likes"):
            a[c] = a[c].fillna(0).astype(int)
        a.index.name = "date"
        a.insert(0, "topic", topic)
        a.insert(0, "tema", tema)
        out[topic] = a
    return out


def _decay(t, base, amp, k):
    return base + amp * np.exp(-k * t)


def fit_k_decay(y):
    y = np.asarray(y, dtype=float)
    if len(y) < 4 or np.ptp(y) <= 0:
        return np.nan
    t = np.arange(len(y), dtype=float)
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            popt, _ = curve_fit(_decay, t, y, p0=(y.min(), y[0] - y.min(), 0.1),
                                bounds=([0, 0, 0], [np.inf, np.inf, 5.0]), maxfev=5000)
        return float(popt[2])
    except (RuntimeError, ValueError):
        return np.nan


def extract_targets(vol):
    """vol: Series volume harian NEWS. Jendela aktif: peak-7 hari s.d. 30 Nov, rolling mean 3 hari."""
    sm_full = vol.rolling(3, min_periods=1).mean()
    win_start = max(sm_full.idxmax() - pd.Timedelta(days=7), START_DAY)
    raw = vol.loc[win_start:END_DAY]
    sm = raw.rolling(3, min_periods=1).mean()
    peak_date, peak = sm.idxmax(), float(sm.max())
    pos = sm.index.get_loc(peak_date)
    after = sm.values[pos + 1:]

    below_half = np.where(after < 0.5 * peak)[0]
    days_to_half = float(below_half[0] + 1) if len(below_half) else np.nan
    days_to_thr = np.nan
    below = after < 0.1 * peak
    for i in range(len(below) - 1):
        if below[i] and below[i + 1]:
            days_to_thr = float(i + 1)
            break

    peaks, _ = find_peaks(sm.values, prominence=max(0.1 * peak, 1e-9))
    if len(peaks) == 0:
        peaks = np.array([pos])
    return {
        "peak_date": peak_date.date().isoformat(), "peak_value_smoothed": round(peak, 4),
        "total_news_volume": int(raw.sum()), "days_to_half": days_to_half,
        "days_to_threshold": days_to_thr, "censored": bool(np.isnan(days_to_thr)),
        "days_observed_after_peak": int(len(after)),
        "k_decay": fit_k_decay(sm.values[peaks[-1]:]), "n_waves": int(len(peaks)),
    }


def extract_features(g, a, first):
    """Fase awal: hari ke-1..3 sejak berita pertama isu muncul (first = tanggal berita pertama)."""
    days = pd.date_range(first, periods=3, freq="D")
    news = a["news_volume"].reindex(days).fillna(0).astype(float).values
    w = g[g["date"].isin(days)]
    k = w["kind"]
    return {
        "first_seen_date": first.date().isoformat(),
        "left_censored": bool(first == START_DAY),        # isu sudah berjalan sebelum 1 Jun 2026
        "news_vol_3d": int(news.sum()),
        "yt_video_vol_3d": int((k == "video").sum()),
        "yt_comment_vol_3d": int((k == "comment").sum()),
        "yt_views_3d": int(w.loc[k == "video", "m_views"].sum()),
        "yt_likes_3d": int(w.loc[k.isin(["video", "comment"]), "m_likes"].sum()),
        "yt_orig_comments_3d": int(w.loc[k == "video", "m_comments"].sum()),
        "growth_rate_d1_d3": round((news[2] + 1) / (news[0] + 1) - 1, 4),   # +1 agar d1=0 aman
        "unique_domains_3d": int(w["source_domain"].nunique()),             # media + channel YouTube
        "mean_tone_3d": float(w["tone"].mean()) if w["tone"].notna().any() else np.nan,
    }


def make_plots(ml, plot_dir):
    os.makedirs(plot_dir, exist_ok=True)
    temas = sorted(ml["tema"].unique())
    ml = ml.assign(lifespan=ml["days_to_threshold"].fillna(ml["days_observed_after_peak"]))

    fig, ax = plt.subplots(figsize=(8, 5))
    ax.boxplot([ml.loc[ml.tema == t, "lifespan"] for t in temas], showmeans=True)
    ax.set_xticks(range(1, len(temas) + 1))
    ax.set_xticklabels(temas)
    ax.set_ylabel("Hari sejak puncak s.d. <10% puncak (censored = batas bawah)")
    ax.set_title("Distribusi umur isu per tema (berdasarkan deret berita)")
    fig.tight_layout()
    fig.savefig(os.path.join(plot_dir, "lifespan_boxplot_per_tema.png"), dpi=150)
    plt.close(fig)

    fig, axes = plt.subplots(1, len(temas), figsize=(3.2 * len(temas), 3.5), sharey=True, squeeze=False)
    for ax, t in zip(axes[0], temas):
        d = ml.loc[(ml.tema == t) & ~ml.censored, "days_to_threshold"].dropna()
        ax.hist(d, bins=10, color="#4C72B0")
        ax.set_title(f"{t} (n={len(d)})")
        ax.set_xlabel("days_to_threshold")
    axes[0][0].set_ylabel("Jumlah isu")
    fig.tight_layout()
    fig.savefig(os.path.join(plot_dir, "days_to_threshold_hist_per_tema.png"), dpi=150)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(6, 4))
    ax.bar(temas, ml.groupby("tema")["censored"].mean().reindex(temas).values, color="#DD8452")
    ax.set_ylabel("Proporsi censored")
    ax.set_ylim(0, 1)
    ax.set_title("Isu belum meluruh s.d. 30 Nov 2026")
    fig.tight_layout()
    fig.savefig(os.path.join(plot_dir, "censored_share_per_tema.png"), dpi=150)
    plt.close(fig)


def make_volume_plot(daily, plot_dir):
    tot = daily.groupby(["tema"])[[f"{k}_volume" for k in KINDS]].sum().reindex(sorted(daily["tema"].unique()))
    fig, ax = plt.subplots(figsize=(7, 4.5))
    tot.plot(kind="bar", stacked=True, ax=ax)
    ax.set_ylabel("Jumlah baris")
    ax.set_title("Komposisi data per tema (news / video / comment)")
    fig.tight_layout()
    fig.savefig(os.path.join(plot_dir, "row_composition_per_tema.png"), dpi=150)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", default="./raw_data")
    ap.add_argument("--out-dir", default=".")
    ap.add_argument("--plot-dir", default=None)
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    plot_dir = args.plot_dir or os.path.join(args.out_dir, "plots")

    df = load_raw(args.raw_dir)
    series = build_daily(df)
    daily = pd.concat([a.reset_index() for a in series.values()], ignore_index=True)
    daily.to_csv(os.path.join(args.out_dir, "daily_timeseries.csv"), index=False, date_format="%Y-%m-%d")
    print(f"daily_timeseries.csv: {len(daily)} baris, {len(series)} topik")

    rows = []
    for (tema, topic), g in df.groupby(["tema", "topic"]):
        a = series[topic]
        news = a["news_volume"]
        if news.sum() == 0:
            print(f"[SKIP] {topic}: tidak ada berita, target tidak dapat dihitung")
            continue
        first = g.loc[g["kind"] == "news", "date"].min()
        row = {"tema": tema, "topic": topic}
        row.update(extract_features(g, a, first))
        row.update(extract_targets(news))
        row["peak_in_first_3d"] = bool(first <= pd.Timestamp(row["peak_date"]) <= first + pd.Timedelta(days=2))
        rows.append(row)
    ml = pd.DataFrame(rows)
    ml.to_csv(os.path.join(args.out_dir, "ml_dataset.csv"), index=False)
    print(f"ml_dataset.csv: {len(ml)} isu | censored={int(ml['censored'].sum())} | "
          f"left_censored={int(ml['left_censored'].sum())}")
    make_plots(ml, plot_dir)
    make_volume_plot(daily, plot_dir)
    print(f"Plot tersimpan di {plot_dir}")


if __name__ == "__main__":
    main()