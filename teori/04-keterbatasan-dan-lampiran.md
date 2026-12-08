# 18. Keterbatasan dan ancaman validitas
> Bagian dari dokumentasi proyek. Daftar isi: [README.md](README.md).


### 18.1 Data

| Keterbatasan | Dampak |
|---|---|
| Berita = agenda redaksi | Bukan seluruh atensi publik |
| YouTube jarang | 11/98 isu punya video di 3 hari pertama |
| Komentar awal selalu 0 | Fitur komentar tidak berguna |
| Tone berbasis leksikon | Banyak 0; bahasa Inggris tidak terdeteksi |
| 100 topik dipilih manual | Tidak mewakili semua isu Indonesia |
| 6 bulan saja | Tidak menangkap siklus tahunan |
| `LOW_DATA` 9 topik | Estimasi tidak stabil |

### 18.2 Metode

| Keterbatasan | Dampak |
|---|---|
| Definisi puncak subjektif | Target bisa berubah jika smoothing/ambang diubah |
| `days_to_threshold` sensitif derau | 39 censored, banyak karena volume kecil |
| n = 98 | Model tidak stabil |
| Censoring | RMSE/MAE terbatas |
| `left_censored` 25 isu | Isu mungkin sudah berjalan sebelum Juni |
| `first_seen_date` bukan awal isu | Total masa hidup dari first_seen tidak valid; median `days_to_peak` ~119 hari |
| Puncak belum diketahui saat prediksi | "3 hari setelah puncak" tidak actionable untuk isu baru |
| Fitur 3 hari vs target dari puncak | Mismatch waktu |
| Tema tumpang tindih | NB bisa salah klasifikasi |
| Label manual | Subjektif |

### 18.3 Evaluasi

| Keterbatasan | Dampak |
|---|---|
| Random split bisa menguntungkan | Dedup dan group by issue wajib |
| Temporal drift | Model Juni–September bisa tidak cocok Oktober–November |
| Tidak ada data eksternal | Tidak bisa uji generalisasi ke tahun lain |
| Metrik tunggal menyesatkan | Laporkan beberapa metrik |

---

## 19. Deliverables, status, dan checklist

| Komponen | Bobot | Status | Bukti |
|---|---:|---|---|
| Dataset | 10% | ✅ | `raw_data/`, `crawl_audit.csv`, dokumen ini |
| HDFS & Spark | 20% | ✅ | `assets/01`–`06`, `app/reprocess.py`, `app/analisis.py`, 4 analisis + plot |
| Spark MLlib | 20% | 🟡 | AFT ✅ (`app/aft.py`, `data/aft/`, `assets/plot-aft-*.png`); NB kode siap tetapi belum berhasil dijalankan |
| Eksperimen | 20% | 🟡 | Skala data tertanam di kode NB, belum dijalankan |
| Artikel | 15% | 🟡 | `artikel-draft.typ` sudah berstruktur 8 bagian (draf); `laporan.typ` menyimpan log langkah + screenshot |
| Presentasi | 15% | 🟡 | Belum ada slide |
| Pembagian kontribusi | wajib | 🟡 | Belum ditulis |

### 19.1 Yang sudah selesai

- Pengumpulan 107.206 record.
- Audit kualitas 100 topik.
- Upload HDFS.
- Pembacaan HDFS dengan Spark.
- Reprocess ke `raw_clean`, `daily`, `ml`.
- 4 analisis Spark SQL (kode, eksekusi, screenshot, CSV).
- 4 plot validasi + 4 plot analisis.
- Rename `censored` → `censored_half` + `censored_threshold`.
- Kode Naive Bayes disiapkan (`app/naive_bayes.py`); job sempat dicoba tetapi kena OOM.
- AFT Survival dijalankan (`app/aft.py`): C-index 0,704, RMSE/MAE median
  2,43/1,28, baseline median 3 hari.
- CSV AFT di `data/aft/`, plot `assets/plot-aft-km.png` dan
  `assets/plot-aft-prediksi.png`.
- AFT disisipkan ke `laporan.typ` (log).
- Draf artikel 8 bagian: `artikel-draft.typ` (judul, abstrak, metode, hasil,
  kesimpulan, pustaka).
- Conditional survival diturunkan dari KM: `data/aft/aft_conditional.csv`,
  `assets/plot-aft-conditional.png`.
- Dokumentasi ini.

### 19.2 Yang belum selesai

- Menjalankan Naive Bayes dan mengambil output `nb_*` dari HDFS (job sempat OOM).
- Membuat `assets/nb_confusion.png`.
- Menjalankan eksperimen skala data.
- Artikel 8 bagian.
- Slide presentasi.
- Pembagian kontribusi.

---

## 20. Troubleshooting

| Masalah | Penyebab | Solusi |
|---|---|---|
| `Initial job has not accepted any resources` | Worker belum terdaftar | `docker compose ps`; restart `spark-worker-1`; cek UI master `:8080` dan worker `:8081` |
| Spark tidak bisa menulis HDFS | Izin user | `hdfs dfs -chmod -R 777 /uas/kelompok2/isu_publik` |
| JSON terbaca null | Array JSON | `.option("multiLine", "true")` |
| Jumlah baris beda | Filter tanggal/dedup | Cek `published_at`, duplikat `(topic,url)` |
| `getmerge` gagal | Memakai glob | Pakai path direktori, bukan `part-*.csv` |
| CSV kosong | Path salah | Cek `hdfs dfs -ls` |
| `pandas` tidak ada di host | Environment | Jalankan di container/venv |
| Spark lambat | Partisi terlalu banyak/sedikit | Atur `spark.sql.shuffle.partitions` |
| UI Spark tidak terbuka | Port | Buka `http://localhost:4040` saat job jalan |
| Docker berat | Resource | Tutup container lain, beri RAM cukup |

---

## 21. Glosarium

| Istilah | Arti sederhana |
|---|---|
| **Censored** | Belum selesai diamati; hanya tahu "minimal X" |
| **Right-censored** | Peristiwa belum terjadi sampai pengamatan berakhir |
| **Left-censored** | Peristiwa mungkin sudah terjadi sebelum pengamatan mulai |
| **Naive Bayes** | Menebak kelas dari kata-kata, dengan asumsi kata independen |
| **AFT** | Model yang memprediksi waktu sampai peristiwa |
| **Survival function** | Peluang bertahan melewati waktu tertentu |
| **C-index** | Skor urutan; 0,5 acak, 1,0 sempurna |
| **Macro-F1** | Rata-rata F1 per kelas, semua kelas setara |
| **TF-IDF** | Mengubah kata menjadi angka kepentingan |
| **Baseline** | Tebakan sederhana sebagai pembanding |
| **Peak** | Titik volume tertinggi |
| **Smoothed** | Dihaluskan dengan rata-rata bergerak |
| **Parquet** | Format tabel kolumnar untuk Spark |
| **Out-of-fold** | Prediksi dari model yang tidak melihat data itu saat latihan |
| **Data leakage** | Informasi masa depan masuk ke fitur |
| **HDFS** | Sistem file terdistribusi Hadoop |
| **Spark SQL** | Query SQL di atas data Spark |
| **MLlib** | Library machine learning Spark |

---

## 22. Decision log

| Keputusan | Alasan |
|---|---|
| GDELT tidak dipakai | Arsip ±3 bulan; irisan Juni–Juli kosong |
| Target pindah ke survival | 39 threshold / 12 half censored; regresi biasa bias |
| NB ditambahkan | n besar, sesuai topik #4, metrik jelas |
| Rencana awal NB dulu | Menguji konsistensi label tema untuk AFT |
| AFT dikerjakan lebih dulu | Job NB kena OOM; AFT hanya 98 baris dan aman |
| `censor = 1` untuk event di Spark | Konvensi MLlib; kebalikan sebagian library lain |
| Fitur AFT diringkas jadi 4 | 11 fitur + dummy tema tidak stabil (prediksi 1e93) |
| Durasi 0 → 0,5 hari | AFT mensyaratkan duration > 0; 6 isu censored terdampak |
| Tidak filter keras dengan NB | Mengubah distribusi dan target |
| Revisi label lewat mapping | Data mentah tetap utuh |
| Satu eksperimen | Beban realistis, tetap memenuhi rubrik |
| `days_to_half` target utama | 86 teramati vs 59; lebih stabil |
| `censored` dipecah | Censoring menempel pada peristiwa, bukan isu |
| `yt_comment_vol_3d` dibuang | Selalu 0 |
| `peak_*`, `total_news_volume` dibuang dari fitur | Bocor jawaban |
| Tidak memakai semua ablasi | Waktu terbatas |
| Conditional survival ditambahkan | Melengkapi AFT: sisa peluang setelah bertahan t hari; dihitung dari KM, bukan model baru |

---

## 23. Lampiran

### 23.1 Inventaris file

| Path | Isi |
|---|---|
| `raw_data/*.json` | 99 file, 107.206 record |
| `crawl_audit.csv` | 100 topik, status kualitas |
| `data/ml.csv` | 98 isu, 22 kolom (Spark) |
| `data/daily.csv` | 17.934 baris (Spark) |
| `app/reprocess.py` | PySpark: bersihkan + bentuk tabel |
| `app/analisis.py` | 4 query Spark SQL |
| `app/naive_bayes.py` | Kode NB + eksperimen skala (belum berhasil dijalankan, OOM) |
| `app/aft.py` | AFT Survival: 5 lipatan, metrik, koefisien, KM |
| `app/scrapper.py` | Scraper |
| `tools/make_plots.py` | 4 plot validasi |
| `tools/plot_analisis.py` | 4 plot hasil analisis SQL |
| `tools/aft_plot.py` | Plot KM + prediksi vs aktual AFT |
| `tools/nb_plot.py` | Confusion matrix NB (setelah NB dijalankan) |
| `data/analisis/*.csv` | CSV hasil 4 analisis |
| `data/aft/*.csv` | CSV hasil AFT (metrics, coefficients, km, predictions) |
| `data/nb/` | Akan berisi CSV NB (belum ada) |
| `assets/01-running.png` | Bukti Docker |
| `assets/02-cp.png` | Bukti copy data |
| `assets/03-upload.png` | Bukti upload HDFS |
| `assets/04-test-spark-read.*` | Bukti Spark baca HDFS |
| `assets/05-reprocessing.*` | Bukti reprocess |
| `assets/06-analisis-1..4.png` | Bukti 4 analisis Spark SQL |
| `assets/plot-*.png` | 4 plot validasi dataset |
| `assets/plot-analisis-*.png` | 4 plot hasil analisis SQL |
| `assets/plot-aft-km.png` | Kurva Kaplan–Meier umur isu per tema |
| `assets/plot-aft-prediksi.png` | Prediksi median AFT vs durasi aktual |
| `assets/nb_confusion.png` | Akan dibuat setelah NB jalan (belum ada) |
| `teori/cara_baca_plot.md` | Interpretasi plot |
| `laporan.typ` | Log langkah praktikum + screenshot |
| `artikel-draft.typ` | Draf artikel 8 bagian |

### 23.2 Cheat sheet perintah

```bash
# Docker
docker compose up -d
docker compose ps

# Copy
docker cp raw_data namenode:/tmp/raw_data
docker cp crawl_audit.csv namenode:/tmp

# HDFS
docker exec -u hadoop namenode hdfs dfs -ls /uas/kelompok2/isu_publik/raw
docker exec -u hadoop namenode hdfs dfs -du -h -s /uas/kelompok2/isu_publik/raw
docker exec -u hadoop namenode hdfs dfs -count /uas/kelompok2/isu_publik/raw
docker exec -u hadoop namenode hdfs dfs -chmod -R 777 /uas/kelompok2/isu_publik

# Spark
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/spark-apps/reprocess.py

# Ambil CSV
docker exec -u hadoop namenode /opt/hadoop/bin/hdfs dfs -getmerge \
  /uas/kelompok2/isu_publik/processed/ml_csv /tmp/ml.csv
docker cp namenode:/tmp/ml.csv data/ml.csv

# Analisis
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/spark-apps/analisis.py

mkdir -p data/analisis data/nb
for n in 1_volume 2_domain 3_umur 4_tone; do
  docker exec -u hadoop namenode /opt/hadoop/bin/hdfs dfs -getmerge \
    /uas/kelompok2/isu_publik/output/analisis_$n /tmp/analisis_$n.csv
  docker cp namenode:/tmp/analisis_$n.csv data/analisis/analisis_$n.csv
done
python tools/plot_analisis.py

# AFT Survival
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --driver-memory 512m \
  --executor-memory 1g /opt/spark-apps/aft.py

mkdir -p data/aft
for n in metrics coefficients km predictions; do
  docker exec -u hadoop namenode /opt/hadoop/bin/hdfs dfs -getmerge \
    /uas/kelompok2/isu_publik/output/aft_$n /tmp/aft_$n.csv
  docker cp namenode:/tmp/aft_$n.csv data/aft/aft_$n.csv
done
python tools/aft_plot.py

# Naive Bayes (belum berhasil dijalankan; sempat OOM)
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --driver-memory 512m \
  /opt/spark-apps/naive_bayes.py

docker exec -u hadoop namenode /opt/hadoop/bin/hdfs dfs -getmerge \
  /uas/kelompok2/isu_publik/output/nb_confusion /tmp/nb_confusion.csv
docker cp namenode:/tmp/nb_confusion.csv data/nb/nb_confusion.csv
python tools/nb_plot.py

# Plot validasi
python tools/make_plots.py
```

### 23.3 Contoh baris data

**`data/daily.csv`:**

```csv
date,tema,topic,news_volume,video_volume,comment_volume,total_volume,unique_domains,mean_tone,yt_views,yt_likes
2026-06-01,Bencana,Bandung_Barat,0,0,0,0,0,,0,0
```

**`data/ml.csv`:**

```csv
tema,topic,first_seen_date,left_censored,news_vol_3d,...
Bencana,Bandung_Barat,2026-06-09,false,2,...
```

### 23.4 Template tabel pemetaan

```csv
topic,tema_asli,tema_efektif,alasan
Contoh_Topik,Politik,Ekonomi,"Liputan didominasi harga dan inflasi"
```

### 23.5 FAQ

**Kenapa 98 isu, bukan 100?**
Dua topik kosong: `Polemik_Tapera` (JSON kosong) dan `Kakek_Kerupuk` (tidak ada file).

**Kenapa 99 file JSON?**
Satu topik tidak punya file, satu topik punya file kosong.

**Kenapa ada dua target umur?**
Karena "turun setengah" dan "benar-benar sepi" adalah dua peristiwa berbeda.

**Kenapa censored dipisah?**
Karena isu bisa sudah lewat 50% tetapi belum lewat 10%. Satu flag untuk dua target akan salah untuk 27 isu.

**Apakah isu censored dibuang?**
Tidak. Isu censored tetap dilatih dengan `censor = 0` (event tidak/belum
terjadi), bukan dibuang.

**Apakah NB dikerjakan dulu?**
Rencananya begitu, untuk mengaudit konsistensi label tema yang dipakai AFT.
Namun job NB kena OOM, jadi AFT yang lebih kecil dikerjakan lebih dulu. NB
tetap direncanakan sebagai audit label.

**Apakah NB memfilter data?**
Tidak. NB hanya audit; filter keras dilarang.

**Kenapa tone banyak 0?**
Karena leksikon tidak menemukan kata positif/negatif, bukan karena netral.

**Kenapa C-index, bukan accuracy?**
Karena target berupa waktu dan ada censoring; accuracy tidak cocok.

**Kenapa hasil bisa moderat?**
Karena sinyal 3 hari pertama memang tipis. Itu temuan, bukan kegagalan.

**Kenapa tidak memakai semua fitur?**
Karena n=98; terlalu banyak fitur membuat model tidak stabil dan mudah bocor.

**Kenapa HDFS/Spark wajib?**
Karena panduan menilai arsitektur terdistribusi, bukan hanya hasil model.

---

## 24. Penutup

Proyek ini bukan tentang mengejar akurasi setinggi mungkin. Proyek ini tentang:

1. Mengumpulkan data yang cukup besar dan mendokumentasikannya dengan jujur.
2. Memindahkan pengolahan ke **HDFS + Spark**.
3. Melakukan analisis deskriptif yang bisa dipertanggungjawabkan.
4. Menguji dua hal berbeda: **klasifikasi tema** (NB) dan **prediksi umur** (AFT).
5. Menjelaskan keterbatasan tanpa bersembunyi di balik angka.

Kalau hasil NB atau AFT nanti moderat, dokumen ini sudah menyiapkan cara menjelaskannya: **bandingkan dengan baseline, sebutkan n dan censoring, jelaskan kenapa sinyalnya tipis, dan jangan mengklaim lebih dari yang data izinkan.**
