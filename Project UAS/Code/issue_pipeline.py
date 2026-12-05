#!/usr/bin/env python3
# """
# Pipeline: dataset crawl (JSON) -> data bersih -> deret waktu harian -> metrik umur isu -> prediksi peluruhan -> grafik.

# Pemakaian:
#     python issue_pipeline.py --input ./data --output ./out
#     python issue_pipeline.py --input ./data --output ./out --threshold 0.1 --horizon 30

# Input : file 'jinwoo_crawl_dataset_<Topik>.json' (atau pola lain via --pattern)
# Output: cleaned_dataset.csv.gz, daily_timeseries.csv, episode_summary.csv, forecast.csv, plots/*.png
# """
import argparse
import glob
import json
import os
import re

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from scipy.optimize import curve_fit
from scipy.signal import find_peaks

URL_RE = re.compile(r"https?://\S+|www\.\S+")
MENTION_RE = re.compile(r"@\w+")
VIDEO_SUFFIX_RE = re.compile(r"\s*\[Pada Video:.*?\]\s*$", re.S)
WS_RE = re.compile(r"\s+")


# ---------------------------------------------------------------- 1. LOAD
def kind_of(rec):
    if rec.get("platform") == "News":
        return "news"
    author = rec.get("author_or_source") or ""
    return "comment" if author.startswith("YouTube Komentar") else "video"


def load(input_dir, pattern):
    rows = []
    for path in sorted(glob.glob(os.path.join(input_dir, pattern))):
        topic = os.path.basename(path).replace("jinwoo_crawl_dataset_", "").replace(".json", "")
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        for r in data:
            m = r.get("metrics") or {}
            rd = r.get("raw_data") or {}
            rows.append({
                "topic": topic,
                "id": r.get("id"),
                "content_hash": r.get("content_hash"),
                "kind": kind_of(r),
                "title": r.get("title") or "",
                "content": r.get("content") or "",
                "author": r.get("author_or_source"),
                "url": r.get("canonical_url") or r.get("url"),
                "video_id": rd.get("video_id"),
                "published_at": r.get("published_at"),
                "collected_at": r.get("collected_at"),
                "views": m.get("views", 0),
                "likes": m.get("likes", 0),
                "comments": m.get("comments", 0),
                "sentiment_tone": m.get("sentiment_tone", 0.0),
            })
    if not rows:
        raise SystemExit(f"Tidak ada file cocok di {input_dir!r} dengan pola {pattern!r}")
    return pd.DataFrame(rows)


# --------------------------------------------------------------- 2. CLEAN
def clean_text(s):
    s = VIDEO_SUFFIX_RE.sub("", s)
    s = URL_RE.sub(" ", s)
    s = MENTION_RE.sub(" ", s)
    return WS_RE.sub(" ", s).strip()


def clean(df):
    n0 = len(df)
    df = df.copy()
    df["published_at"] = pd.to_datetime(df["published_at"], format="mixed", utc=True, errors="coerce")
    df = df.dropna(subset=["published_at"])

    # buang record GDELT yang hanya berisi metadata GKG (bukan teks)
    df = df[~df["content"].str.startswith("GDELT Master GKG")]

    # duplikat: id/hash sama (termasuk antar-topik) dan teks komentar identik dalam satu topik
    df = df.drop_duplicates(subset=["topic", "id"]).drop_duplicates(subset=["topic", "content_hash"])
    df["text"] = df["content"].map(clean_text)
    df["lang_guess"] = np.where(
        df["text"].str.contains(r"\b(?:yang|dan|di|ini|itu|untuk|dengan|tidak|dari|gak|nggak)\b", case=False, regex=True),
        "id", "other")
    df = df[df["text"].str.split().str.len() >= 3]
    df = df.drop_duplicates(subset=["topic", "kind", "text"])
    print(f"[clean] {n0} -> {len(df)} record")
    return df


# ------------------------------------------------------- 3. DAILY SERIES
WEIGHTS = {"comment": 1.0, "video": 1.0, "news": 1.0}  # ubah jika ingin membobot jenis konten


def daily_series(df):
    df = df.copy()
    df["date"] = df["published_at"].dt.tz_convert(None).dt.floor("D")
    last_day = pd.to_datetime(df["collected_at"], format="mixed", utc=True).max().tz_convert(None).floor("D")
    df = df[df["date"] < last_day]  # hari terakhir crawl belum lengkap
    df["w"] = df["kind"].map(WEIGHTS)

    out = []
    for topic, g in df.groupby("topic"):
        # fokus ke periode aktif: mulai 14 hari sebelum puncak pertama yang jelas
        counts = g.groupby(["date", "kind"])["w"].sum().unstack(fill_value=0)
        counts["total"] = counts.sum(axis=1)
        idx = pd.date_range(counts.index.min(), last_day - pd.Timedelta(days=1))
        counts = counts.reindex(idx, fill_value=0)
        counts.index.name = "date"
        counts.insert(0, "topic", topic)
        out.append(counts.reset_index())
    return pd.concat(out, ignore_index=True), last_day


def active_window(s, lookback=14):
    """Potong deret ke periode aktif: mulai `lookback` hari sebelum puncak."""
    peak = s.idxmax()
    return s[s.index >= peak - pd.Timedelta(days=lookback)]


# ------------------------------------------------------ 4. EPISODE METRIC
def first_below(after, level, min_run=2):
    """Hari pertama setelah puncak ketika nilai < level selama min_run hari berturut-turut."""
    below = (after < level).astype(int)
    run = below.rolling(min_run).sum() == min_run
    hit = run[run].index
    if len(hit) == 0:
        return None
    return hit[0] - pd.Timedelta(days=min_run - 1)


def episode_metrics(ts, threshold):
    rows = []
    for topic, g in ts.groupby("topic"):
        s = active_window(g.set_index("date")["total"].astype(float))
        s_smooth = s.rolling(3, center=True, min_periods=1).mean()
        peak_day = s_smooth.idxmax()
        peak = s_smooth.max()
        after = s_smooth[s_smooth.index > peak_day]

        half_day = first_below(after, peak * 0.5, 1)
        end_day = first_below(after, peak * threshold)
        rows.append({
            "topic": topic,
            "start": s.index.min().date(),
            "peak_date": peak_day.date(),
            "peak_value_smoothed": round(peak, 1),
            "total_volume": int(s.sum()),
            "days_to_half": (half_day - peak_day).days if half_day is not None else None,
            "days_to_threshold": (end_day - peak_day).days if end_day is not None else None,
            "censored": end_day is None,      # True = isu belum selesai pada akhir data
            "last_vs_peak": round(s_smooth.iloc[-1] / peak, 2),
        })
    return pd.DataFrame(rows)


# ------------------------------------------------------- 5. DECAY FORECAST
MIN_FIT_DAYS = 4  # minimal jumlah hari (termasuk puncak) pada gelombang terakhir agar bisa difit


def decay(t, base, amp, k):
    return base + amp * np.exp(-k * t)


def latest_wave_start(s_smooth, global_peak):
    """Puncak gelombang terakhir: puncak lokal dengan prominence >= 15% puncak global."""
    padded = np.append(s_smooth.values, 0.0)  # padding agar puncak di ujung data tetap terdeteksi
    peaks, _ = find_peaks(padded, prominence=0.15 * global_peak, distance=3)
    peaks = peaks[peaks < len(s_smooth)]
    if len(peaks) == 0:
        return s_smooth.idxmax(), 1
    return s_smooth.index[peaks[-1]], len(peaks)


def fit_decay(seg):
    t = np.arange(len(seg))
    y = seg.values.astype(float)
    tail = y[-3:].mean()
    p0 = [min(tail, y[0]), max(y[0] - tail, 1.0), 0.3]
    hi_base = max(y.min(), 1.0)  # baseline tidak boleh melebihi nilai terendah pada segmen
    bounds = ([0, 0, 1e-4], [hi_base, max(y.max() * 2, 2), 5])
    p0[0] = min(p0[0], hi_base)
    popt, _ = curve_fit(decay, t, y, p0=p0, bounds=bounds, maxfev=20000)
    return popt, y - decay(t, *popt), bounds


def forecast(ts, threshold, horizon, n_boot=300, seed=0):
    rng = np.random.default_rng(seed)
    out, info = [], []
    for topic, g in ts.groupby("topic"):
        s = active_window(g.set_index("date")["total"].astype(float))
        s_smooth = s.rolling(3, center=True, min_periods=1).mean()
        global_peak = s_smooth.max()
        wave_peak_day, n_waves = latest_wave_start(s_smooth, global_peak)
        seg = s[s.index >= wave_peak_day]
        row = {"topic": topic, "n_waves": n_waves, "fit_from": wave_peak_day.date(),
               "k_decay": None, "baseline": None, "pred_end_date": None, "note": ""}

        if len(seg) < MIN_FIT_DAYS:
            row["note"] = f"gelombang terbaru baru {len(seg)} hari, belum cukup untuk prediksi"
            info.append(row)
            continue
        try:
            popt, resid, bounds = fit_decay(seg)
        except Exception as e:
            row["note"] = f"gagal fit: {e}"
            info.append(row)
            continue

        n_obs = len(seg)
        t_all = np.arange(n_obs, n_obs + 365)
        mean_all = decay(t_all, *popt)
        t_h = t_all[:horizon]

        sims = []
        for _ in range(n_boot):
            y_b = np.clip(decay(np.arange(n_obs), *popt) + rng.choice(resid, size=n_obs), 0, None)
            try:
                pb, *_ = curve_fit(decay, np.arange(n_obs), y_b, p0=popt, bounds=bounds, maxfev=5000)
                sims.append(decay(t_h, *pb))
            except Exception:
                continue
        sims = np.array(sims) if sims else mean_all[None, :horizon]
        lo, hi = np.percentile(sims, [10, 90], axis=0)

        for i, t in enumerate(t_h):
            d = seg.index[-1] + pd.Timedelta(days=i + 1)
            out.append({"topic": topic, "date": d, "pred": mean_all[i], "p10": lo[i], "p90": hi[i]})

        level = global_peak * threshold
        below = np.where(mean_all < level)[0]
        row.update({"k_decay": round(float(popt[2]), 3), "baseline": round(float(popt[0]), 1)})
        if s_smooth.iloc[-1] < level:
            row["note"] = "sudah di bawah ambang pada data terakhir (lihat days_to_threshold)"
        elif len(below):
            row["pred_end_date"] = (seg.index[-1] + pd.Timedelta(days=int(below[0]) + 1)).date()
        else:
            row["note"] = "baseline hasil fit di atas ambang: isu belum 'selesai' menurut definisi ini"
        info.append(row)
    return pd.DataFrame(out), pd.DataFrame(info)


# ------------------------------------------------------------- 6. PLOTS
def make_plots(ts, fc, summary, outdir):
    os.makedirs(outdir, exist_ok=True)
    fig, ax = plt.subplots(figsize=(11, 5))
    for topic, g in ts.groupby("topic"):
        s = active_window(g.set_index("date")["total"].astype(float))
        ax.plot(s.index, s / s.max(), label=topic)
    ax.set(title="Intensitas harian relatif (puncak = 1)", ylabel="intensitas / puncak")
    ax.legend(); ax.grid(alpha=.3); fig.autofmt_xdate()
    fig.savefig(os.path.join(outdir, "all_topics_normalized.png"), dpi=150, bbox_inches="tight")
    plt.close(fig)

    for topic, g in ts.groupby("topic"):
        s = active_window(g.set_index("date")["total"].astype(float))
        fig, ax = plt.subplots(figsize=(11, 5))
        bottom = np.zeros(len(s))
        gg = g.set_index("date").reindex(s.index)
        for kind in ("comment", "video", "news"):
            if kind in gg:
                ax.bar(s.index, gg[kind].values, bottom=bottom, label=kind, width=0.9)
                bottom += gg[kind].values
        f = fc[fc.topic == topic] if len(fc) else fc.iloc[0:0]
        if len(f):
            ax.plot(f["date"], f["pred"], "k--", label="prediksi")
            ax.fill_between(f["date"], f["p10"], f["p90"], color="gray", alpha=.25, label="rentang 10–90%")
        r = summary[summary.topic == topic]
        if len(r):
            ax.axvline(pd.Timestamp(r.iloc[0]["peak_date"]), color="red", ls=":", label="puncak")
        ax.set(title=f"{topic}: record per hari (data crawl) dan prediksi peluruhan", ylabel="jumlah record")
        ax.legend(); ax.grid(alpha=.3); fig.autofmt_xdate()
        fig.savefig(os.path.join(outdir, f"{topic}.png"), dpi=150, bbox_inches="tight")
        plt.close(fig)


# ---------------------------------------------------------------- MAIN
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default=".")
    ap.add_argument("--output", default="./out")
    ap.add_argument("--pattern", default="jinwoo_crawl_dataset_*.json")
    ap.add_argument("--threshold", type=float, default=0.1, help="isu dianggap selesai saat < threshold x puncak")
    ap.add_argument("--horizon", type=int, default=30, help="jumlah hari prediksi ke depan")
    a = ap.parse_args()
    os.makedirs(a.output, exist_ok=True)

    df = clean(load(a.input, a.pattern))
    df.drop(columns=["content"]).to_csv(os.path.join(a.output, "cleaned_dataset.csv.gz"), index=False)

    ts, last_day = daily_series(df)
    ts.to_csv(os.path.join(a.output, "daily_timeseries.csv"), index=False)

    summary = episode_metrics(ts, a.threshold)
    fc, fit_info = forecast(ts, a.threshold, a.horizon)
    summary = summary.merge(fit_info, on="topic", how="left")
    summary.to_csv(os.path.join(a.output, "episode_summary.csv"), index=False)
    fc.to_csv(os.path.join(a.output, "forecast.csv"), index=False)

    make_plots(ts, fc, summary, os.path.join(a.output, "plots"))
    print(f"[done] data sampai {last_day.date()} (hari itu dikecualikan). Hasil di {a.output}/")
    print(summary.to_string(index=False))


if __name__ == "__main__":
    main()