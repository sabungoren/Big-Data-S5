# 0. Cara membaca dokumen ini
> Bagian dari dokumentasi proyek. Daftar isi: [README.md](README.md).


Dokumen ini menjelaskan **seluruh proyek dari awal sampai rencana akhir**, bukan hanya hasil akhir. Tujuannya agar tidak ada ambiguitas: setiap angka, istilah, kolom, keputusan, dan langkah dijelaskan.

Label status yang dipakai:

| Label | Arti |
|---|---|
| ✅ | Sudah dikerjakan dan ada buktinya |
| 🟡 | Sudah dirancang, belum dijalankan, atau masih rencana |
| ⚠️ | Keterbatasan yang harus disebut di laporan |
| ❌ | Sengaja tidak dilakukan |

Naive Bayes sudah punya kode (`app/naive_bayes.py`) tetapi **belum berhasil dijalankan** (job sempat kena OOM). AFT sudah dijalankan dan hasilnya nyata di bagian 14: C-index 0,704, RMSE median 2,43, MAE median 1,28. Angka NB di bagian 13 masih perkiraan; angka AFT adalah hasil sebenarnya.

---

## 1. Ringkasan eksekutif

Proyek ini mempelajari **siklus hidup isu publik di Indonesia**: seberapa lama sebuah isu menjadi perhatian media dan warganet, lalu apakah awal kemunculan isu bisa memberi petunjuk tentang akhirnya.

Data dikumpulkan dari **berita daring dan YouTube** untuk **100 topik** dalam **5 tema** selama **1 Juni–30 November 2026**. Totalnya **107.206 record**:

| Jenis | Jumlah |
|---|---:|
| Berita | 76.454 |
| Video YouTube | 1.030 |
| Komentar YouTube | 29.722 |
| **Total** | **107.206** |

Data mentah disimpan di **HDFS**, dibersihkan dan diolah dengan **Apache Spark**, lalu dianalisis dengan **Spark SQL**. Tahap pemodelan memakai Spark MLlib:

1. **Naive Bayes** untuk menguji apakah tema berita bisa dikenali dari teksnya (n = 76.454) — 🟡 belum berhasil dijalankan.
2. **AFT Survival Regression** untuk memprediksi umur isu, termasuk isu yang belum selesai (n = 98) — ✅ sudah dijalankan.

Hasil akhir akan berupa artikel, tabel metrik, grafik, dan presentasi. Yang dinilai bukan hanya angka, tetapi juga **kejujuran menjelaskan keterbatasan**.

---

## 2. Latar belakang dan pertanyaan penelitian

### 2.1 Masalah

Isu publik tidak muncul selamanya. Ada isu yang meledak lalu hilang dalam beberapa hari, ada yang bertahan berminggu-minggu. Kalau pola ini bisa dipahami, ada manfaat praktis:

- Media bisa memperkirakan kapan isu perlu terus diliput.
- Publik bisa membedakan isu yang benar-benar penting dari isu yang hanya ramai sesaat.
- Peneliti bisa mengukur **atensi publik** secara kuantitatif, bukan hanya dari kesan.

### 2.2 Tiga pertanyaan penelitian

| Kode | Pertanyaan | Sifat |
|---|---|---|
| **RQ1** | Seperti apa pola volume, tema, media, dan tone isu publik selama Juni–November 2026? | Deskriptif |
| **RQ2** | Apakah tema sebuah berita bisa dikenali dari judul dan ringkasannya? | Klasifikasi |
| **RQ3** | Berapa lama sebuah isu akan bertahan, dan apakah 3 hari pertama bisa memberi petunjuk? | Prediksi |

### 2.3 Tiga tingkat tujuan

| Tingkat | Pertanyaan | Metode | Output |
|---|---|---|---|
| **Deskriptif** | Pola atensi seperti apa yang muncul? | Spark SQL, agregasi, plot | Tabel & grafik volume, tema, media, tone |
| **Klasifikasi** | Tema berita bisa dikenali dari teks? | Naive Bayes | Prediksi tema + skor |
| **Prediksi** | Berapa lama isu bertahan? | AFT Survival | Prediksi umur + ketidakpastian |

### 2.4 Batasan ruang lingkup

- Hanya **5 tema**: Politik, Ekonomi, Hiburan, Bencana, Teknologi.
- Hanya **100 topik** yang dipilih manual, bukan seluruh isu Indonesia.
- Hanya **6 bulan** (Juni–November 2026).
- Data berita mencerminkan **agenda redaksi media**, bukan seluruh opini publik.
- YouTube hanya pelengkap, bukan sumber utama.

---

## 3. Dataset dan proses pengumpulan

### 3.1 Sumber data

| Sumber | Jenis | Cara | Catatan |
|---|---|---|---|
| Google News RSS | Berita | RSS + scraping | Tanpa API key; jeda antar-request |
| Bing News RSS | Berita | RSS | Cadangan jika Google minim |
| Portal berita (Detik, Kompas, Antara) | Berita | Scraping HTML | Mengikuti batas akses wajar |
| YouTube | Video & komentar | `scrapetube` + `youtube-comment-downloader` | Tanpa API key resmi |

**Penting:** data diambil lewat scraping, bukan API resmi. Ini harus ditulis apa adanya di laporan, termasuk risikonya: struktur halaman bisa berubah, dan tidak semua komentar berhasil diambil.

### 3.2 Daftar topik

`topics.txt` berisi 100 baris dengan format:

```
Tema | slug_topik | kata_kunci_pencarian
```

Contoh:

```
Politik | KUHAP_Baru | rancangan KUHAP baru
Teknologi | AI_Deepfake | deepfake AI Indonesia
```

- `Tema` = salah satu dari 5 tema.
- `slug_topik` = nama file dan nama topik di seluruh tabel.
- `kata_kunci` = query yang dikirim ke mesin pencari.

### 3.3 Hasil pengumpulan

| Item | Jumlah |
|---|---:|
| Topik di `topics.txt` | 100 |
| File JSON di `raw_data/` | 99 |
| Topik yang bisa dipakai | **98** |
| Topik kosong | 2 |
| Record mentah | **107.206** |

Dua topik kosong:

| Topik | Kondisi |
|---|---|
| `Polemik_Tapera` | File JSON ada, tetapi isinya array kosong |
| `Kakek_Kerupuk` | File JSON tidak dibuat sama sekali |

Karena itu **99 file JSON** untuk **100 topik**: satu topik tidak punya file, satu topik punya file kosong. Setelah pengolahan, hanya **98 isu** yang masuk tabel ML karena isu tanpa berita dilewati.

### 3.4 Audit kualitas

`crawl_audit.csv` berisi 100 baris, satu per topik.

| Status | Jumlah |
|---|---:|
| `OK` | 91 |
| `LOW_DATA` | 9 |

Sembilan topik `LOW_DATA`:

| Tema | Topik | Total record | Hari aktif |
|---|---|---:|---:|
| Politik | `Polemik_Tapera` | 0 | 0 |
| Politik | `Sengketa_Pilkada` | 6 | 6 |
| Politik | `Impor_Beras` | 7 | 6 |
| Politik | `Prabowo_Belanda` | 24 | 18 |
| Politik | `Penangkapan_Penghasut` | 4 | 4 |
| Bencana | `Pengungsian_Sorong` | 4 | 3 |
| Hiburan | `Perceraian_Artis` | 17 | 16 |
| Teknologi | `Food_Fest` | 4 | 4 |
| Teknologi | `Kakek_Kerupuk` | 0 | 0 |

Aturan status:

- `LOW_DATA` jika total record < 25 **atau** hari aktif < 4.
- `OK` jika kedua syarat terpenuhi.

`LOW_DATA` **tidak otomatis dibuang**. Topik dengan sedikit data tetap dipakai kalau punya berita, tetapi keterbatasannya disebut.

### 3.5 Distribusi data per tema

| Tema | Berita | Video | Komentar | Total | Isu |
|---|---:|---:|---:|---:|---:|
| Hiburan | 32.551 | 249 | 10.160 | 42.960 | 20 |
| Ekonomi | 20.729 | 232 | 5.437 | 26.398 | 20 |
| Politik | 9.996 | 210 | 8.105 | 18.311 | 19 |
| Bencana | 9.597 | 211 | 3.511 | 13.319 | 20 |
| Teknologi | 3.581 | 128 | 2.509 | 6.218 | 19 |
| **Total** | **76.454** | **1.030** | **29.722** | **107.206** | **98** |

**Baseline kelas mayoritas untuk NB:**

```
32.551 / 76.454 = 0,4257 ≈ 42,6%
```

Artinya, model yang selalu menebak "Hiburan" sudah benar 42,6%. Naive Bayes harus **di atas angka ini** agar dianggap punya sinyal.

### 3.6 Kenapa GDELT tidak dipakai

GDELT sempat dipertimbangkan sebagai sumber berita tambahan, tetapi **tidak dipakai** karena:

- Arsip GDELT yang tersedia hanya sekitar **3 bulan terakhir**.
- Irisan dengan rentang proyek (Juni–Juli 2026) menghasilkan **0 baris**.
- Kalau dipaksakan, data akan timpang: 3 bulan awal dan 3 bulan akhir punya cakupan berbeda.

Keputusan ini dicatat agar tidak diulang.

---

## 4. Arsitektur sistem

### 4.1 Gambaran besar

```
raw_data/*.json
      │
      ▼
HDFS  /uas/kelompok2/isu_publik/raw
      │
      ▼
Apache Spark
  ├── baca & bersihkan        → processed/raw_clean
  ├── agregasi harian         → processed/daily
  └── fitur + target per isu  → processed/ml
      │
      ├── Spark SQL            → output/analisis_1..4
      │
      ▼
Spark MLlib
  ├── Naive Bayes             → klasifikasi tema berita
  └── AFT Survival            → prediksi umur isu
      │
      ▼
Evaluasi + satu eksperimen
      │
      ▼
Artikel + presentasi
```

### 4.2 Komponen Docker

| Container | Image | Fungsi |
|---|---|---|
| `namenode` | `apache/hadoop:3.4.3` | Metadata HDFS |
| `datanode1` | `apache/hadoop:3.4.3` | Penyimpanan blok HDFS |
| `spark-master` | `bigdata-spark-mllib:3.5.6` | Master Spark |
| `spark-worker-1` | `bigdata-spark-mllib:3.5.6` | Worker Spark |

Versi dari log:

- Spark **3.5.6**
- Java **11.0.27**
- Hadoop **3.4.3**

### 4.3 Path HDFS yang dipakai

```
/uas/kelompok2/isu_publik/raw          → 99 file JSON
/uas/kelompok2/isu_publik/processed    → raw_clean, daily, ml, crawl_audit.csv
/uas/kelompok2/isu_publik/output       → hasil analisis Spark SQL
```

Setiap tabel di `processed/` punya dua bentuk:

- **Parquet** (`raw_clean`, `daily`, `ml`) untuk dibaca Spark.
- **CSV satu part** (`raw_clean_csv`, `daily_csv`, `ml_csv`) untuk diambil ke laptop.

---

## 5. Skema data mentah

### 5.1 Bentuk file

Setiap file `raw_data/<Topik>.json` berisi **array JSON**. Satu elemen = satu record. Karena itu Spark wajib membaca dengan:

```python
spark.read.option("multiLine", "true").json(".../raw/*.json")
```

Tanpa `multiLine`, Spark akan salah membaca array.

### 5.2 Semua field record mentah

Ada **14 field** (13 field wajib + `video_id` untuk YouTube):

| Field | Arti | Contoh | Catatan |
|---|---|---|---|
| `tema` | Kategori topik | `Teknologi` | 5 tema |
| `topic` | Nama isu (slug) | `AI_Deepfake` | Sama untuk semua record isu |
| `kind` | Jenis record | `news` / `video` / `comment` | Menentukan arti `metrics` |
| `id` | ID record | `6de9ca453576c6de` | MD5 URL, dipotong 16 karakter |
| `content_hash` | Sidik jari isi | `29d045c3...` | Untuk dedup lintas sumber |
| `source_domain` | Sumber | `kompas.com` | YouTube: nama channel |
| `title` | Judul | `Polemik Penggunaan AI...` | Maks. 300 karakter |
| `snippet` | Ringkasan/deskripsi | teks pendek | Maks. 500 karakter |
| `url` | Tautan | `https://...` | Sudah dibersihkan dari pelacak |
| `published_at` | Waktu terbit | `2026-06-03T07:00:00Z` | UTC |
| `collected_at` | Waktu di-scrape | `2026-12-05T10:42:06Z` | UTC |
| `tone` | Skor nada | `0.0` | −10 sampai +10 |
| `metrics` | Statistik interaksi | `{views, likes, comments}` | Lihat di bawah |
| `video_id` | ID video YouTube | `1qy6CL6WP7I` | Hanya `video` dan `comment` |

### 5.3 Isi `metrics`

| Sub-field | Berita | Video | Komentar |
|---|---|---|---|
| `views` | 0 | jumlah tayangan | 0 |
| `likes` | 0 | jumlah like video | jumlah vote komentar |
| `comments` | 0 | jumlah komentar di video | 0 |

### 5.4 Cara `tone` dihitung

`tone` **bukan** analisis sentimen dengan AI. Rumusnya sederhana:

```
tone = 100 × (jumlah kata positif − jumlah kata negatif) / jumlah kata
```

Lalu dibatasi ke rentang **−10 sampai +10**.

Konsekuensi:

- `0.0` sering berarti **tidak ada kata yang cocok di leksikon**, bukan "netral".
- Banyak record YouTube berbahasa Inggris bernilai 0 karena leksikonnya Indonesia.
- Tone hanya indikator kasar, bukan kebenaran sentiment analysis.

### 5.5 Deduplikasi

Dua lapis:

1. **URL** — URL yang sama tidak dicatat dua kali.
2. **`content_hash`** — untuk berita: hash dari `domain|judul ternormalisasi`; untuk video: `yt|video_id`; untuk komentar: `ytc|comment_id`.

Saat Spark, dedup juga dilakukan pada `(topic, url)`.

### 5.6 Contoh record

**Berita:**

```json
{
  "tema": "Teknologi",
  "topic": "AI_Deepfake",
  "kind": "news",
  "id": "6de9ca453576c6de",
  "content_hash": "29d045c3...",
  "source_domain": "kompas.com",
  "title": "Polemik Penggunaan AI di Pemerintahan...",
  "snippet": "Polemik Penggunaan AI di Pemerintahan...",
  "url": "https://news.google.com/rss/articles/...",
  "published_at": "2026-06-03T07:00:00Z",
  "collected_at": "2026-12-05T10:42:06Z",
  "tone": 0.0,
  "metrics": {"views": 0, "likes": 0, "comments": 0}
}
```

**Video:**

```json
{
  "kind": "video",
  "source_domain": "Jim Browning",
  "title": "Unmasking the deepfake scammers",
  "metrics": {"views": 532071, "likes": 27009, "comments": 2200},
  "video_id": "1qy6CL6WP7I"
}
```

**Komentar:**

```json
{
  "kind": "comment",
  "source_domain": "Jim Browning",
  "title": "I'll fed you up with my doubts",
  "snippet": "",
  "metrics": {"views": 0, "likes": 3200, "comments": 0},
  "video_id": "1qy6CL6WP7I"
}
```

---

## 6. Pipeline HDFS dan Spark

Bagian ini mengikuti `laporan.typ` (log langkah) dan bukti di `assets/`.

### 6.1 Jalankan Docker

```bash
docker compose up -d
docker compose ps
```

Bukti: `assets/01-running.png`.

Yang harus terlihat: `namenode`, `datanode1`, `spark-master`, `spark-worker-1` berstatus `Up`.

### 6.2 Copy dataset ke container

```bash
docker cp raw_data namenode:/tmp/raw_data
docker cp crawl_audit.csv namenode:/tmp
```

Bukti: `assets/02-cp.png`.

### 6.3 Upload ke HDFS

```bash
docker exec -u hadoop namenode bash -lc '
  H=/opt/hadoop/bin/hdfs
  $H dfs -mkdir -p /uas/kelompok2/isu_publik/raw \
      /uas/kelompok2/isu_publik/processed \
      /uas/kelompok2/isu_publik/output
  $H dfs -put -f /tmp/raw_data/*.json /uas/kelompok2/isu_publik/raw
  $H dfs -put -f /tmp/crawl_audit.csv /uas/kelompok2/isu_publik/processed
'

docker exec -u hadoop namenode hdfs dfs -ls /uas/kelompok2/isu_publik/raw | head -n 5
docker exec -u hadoop namenode hdfs dfs -du -h -s /uas/kelompok2/isu_publik/raw
docker exec -u hadoop namenode hdfs dfs -count /uas/kelompok2/isu_publik/raw
```

Bukti: `assets/03-upload.png`.

Output yang diharapkan: 99 file JSON di HDFS.

### 6.4 Test Spark membaca HDFS

```bash
docker exec -it spark-master /opt/spark/bin/pyspark --master spark://spark-master:7077
```

Di REPL:

```python
df = spark.read.option("multiLine", "true").json(
    "hdfs://namenode:8020/uas/kelompok2/isu_publik/raw/*.json"
)
df.printSchema()
df.count(), df.groupBy("kind").count().collect()
```

Bukti: `assets/04-test-spark-read.png` dan `assets/04-test-spark-read.log`.

Hasil nyata:

```
107206
[Row(kind='news', count=76454),
 Row(kind='comment', count=29722),
 Row(kind='video', count=1030)]
```

Schema yang terbaca:

```
collected_at: string
content_hash: string
id: string
kind: string
metrics: struct<comments: long, likes: long, views: long>
published_at: string
snippet: string
source_domain: string
tema: string
title: string
tone: double
topic: string
url: string
video_id: string
```

### 6.5 Izin tulis

```bash
docker exec -u hadoop namenode hdfs dfs -chmod -R 777 /uas/kelompok2/isu_publik
```

Alasan: HDFS dibuat oleh user `hadoop`, sedangkan Spark berjalan sebagai user `spark`. Tanpa izin, Spark tidak bisa menulis hasil.

### 6.6 Jalankan reprocess

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark-apps/reprocess.py
```

Bukti: `assets/05-reprocessing.png`, `assets/05-reprocessing-2.png`, `assets/05-reprocessing.log`.

Output nyata:

```
[1/3] raw records : 107206 (target 107206)
[1/3] raw_clean   : 107206 baris
       kind=comment  29722
       kind=news     76454
       kind=video    1030
[2/3] daily       : 17934 baris (98 topik x 183 hari)
[3/3] ml          : 98 isu | censored_half=12 | censored_threshold=39
       wrote .../processed/raw_clean (+raw_clean_csv)
       wrote .../processed/daily (+daily_csv)
       wrote .../processed/ml (+ml_csv)
```

### 6.7 Ambil CSV ke laptop

```bash
docker exec -u hadoop namenode /opt/hadoop/bin/hdfs dfs -getmerge \
    /uas/kelompok2/isu_publik/processed/ml_csv /tmp/ml.csv
docker cp namenode:/tmp/ml.csv data/ml.csv

docker exec -u hadoop namenode /opt/hadoop/bin/hdfs dfs -getmerge \
    /uas/kelompok2/isu_publik/processed/daily_csv /tmp/daily.csv
docker cp namenode:/tmp/daily.csv data/daily.csv
```

Catatan: `-getmerge` memakai **path direktori**, bukan glob `part-*.csv`. Kalau memakai glob, shell host bisa meng-expand lebih dulu dan gagal.

### 6.8 Jalankan empat analisis Spark SQL

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark-apps/analisis.py
```

Hasil ditulis ke:

```
/uas/kelompok2/isu_publik/output/analisis_1_volume
/uas/kelompok2/isu_publik/output/analisis_2_domain
/uas/kelompok2/isu_publik/output/analisis_3_umur
/uas/kelompok2/isu_publik/output/analisis_4_tone
```

Bukti: `assets/06-analisis-1.png` sampai `assets/06-analisis-4.png`.

### 6.9 Ambil CSV analisis dan buat plot

```bash
mkdir -p data/analisis data/nb

for n in 1_volume 2_domain 3_umur 4_tone; do
  docker exec -u hadoop namenode /opt/hadoop/bin/hdfs dfs -getmerge \
    /uas/kelompok2/isu_publik/output/analisis_$n /tmp/analisis_$n.csv
  docker cp namenode:/tmp/analisis_$n.csv data/analisis/analisis_$n.csv
done

python tools/plot_analisis.py
```

Output plot: `assets/plot-analisis-1-volume.png`, `plot-analisis-2-domain.png`, `plot-analisis-3-umur.png`, `plot-analisis-4-tone.png`.

---
