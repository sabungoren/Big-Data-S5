# 7. Pembersihan dan pembentukan tabel
> Bagian dari dokumentasi proyek. Daftar isi: [README.md](README.md).


Kode utama: `app/reprocess.py` (PySpark). Semua tahap berjalan di Spark dan membaca/menulis HDFS.

### 7.1 `read_clean` — data mentah menjadi bersih

Langkah:

1. Baca JSON dengan `multiLine = true`.
2. Hitung jumlah record; target **107.206**.
3. Parse `published_at` menjadi tanggal.
4. Filter **1 Juni–30 November 2026**.
5. Isi `kind` kosong dengan `news`.
6. Cast `tone` ke `double`.
7. Pecah `metrics` menjadi `m_views`, `m_likes`, `m_comments`.
8. Buang duplikat `(topic, url)`.
9. Pilih 13 kolom.

Hasil: `raw_clean` = **107.206 baris**.

Kolom `raw_clean`:

```
tema, topic, kind, date, published_at, url, source_domain,
title, snippet, tone, m_views, m_likes, m_comments
```

Field yang dibuang: `id`, `content_hash`, `collected_at`, `video_id`. Dedup tetap dilakukan, tetapi kolomnya tidak disimpan.

### 7.2 `build_daily` — agregasi harian

Untuk setiap topik, dibuat **183 baris** (1 Juni–30 November 2026), termasuk hari tanpa record.

Agregasi:

| Kolom | Rumus |
|---|---|
| `news_volume` | jumlah record `kind = news` |
| `video_volume` | jumlah record `kind = video` |
| `comment_volume` | jumlah record `kind = comment` |
| `total_volume` | news + video + comment |
| `unique_domains` | jumlah `source_domain` unik |
| `mean_tone` | rata-rata `tone` |
| `yt_views` | jumlah `m_views` |
| `yt_likes` | jumlah `m_likes` |

Hari kosong diisi 0 untuk kolom volume; `mean_tone` tetap **kosong** (null) karena tidak ada record.

Hasil: `daily` = **17.934 baris** = 98 topik × 183 hari.

### 7.3 `build_features` — fitur 3 hari pertama

Untuk setiap topik:

1. Cari `first_seen_date` = tanggal berita pertama.
2. Ambil window **hari ke-1 sampai hari ke-3** sejak tanggal itu.
3. Hitung fitur dari window tersebut.

| Fitur | Rumus |
|---|---|
| `news_vol_3d` | jumlah berita hari 1–3 |
| `yt_video_vol_3d` | jumlah video hari 1–3 |
| `yt_comment_vol_3d` | jumlah record komentar hari 1–3 |
| `yt_views_3d` | jumlah `m_views` video hari 1–3 |
| `yt_likes_3d` | jumlah `m_likes` video + komentar hari 1–3 |
| `yt_orig_comments_3d` | jumlah `metrics.comments` video hari 1–3 |
| `growth_rate_d1_d3` | `(news_d3 + 1) / (news_d1 + 1) − 1` |
| `unique_domains_3d` | jumlah `source_domain` unik hari 1–3 |
| `mean_tone_3d` | rata-rata `tone` hari 1–3 |
| `left_censored` | `true` jika `first_seen_date` = 1 Juni 2026 |

`+1` pada `growth_rate_d1_d3` supaya tidak terjadi pembagian nol.

`left_censored` = isu sudah ada sejak hari pertama pengamatan, sehingga mungkin **sudah berjalan sebelum 1 Juni**. Ada **25 isu** seperti ini.

### 7.4 `build_targets` — umur isu

Semua target dihitung dari **deret berita**, bukan video/komentar.

#### Langkah 1 — rata-rata bergerak 3 hari

```
sm_full(t) = rata-rata news_volume(t−2 .. t)
```

#### Langkah 2 — puncak global

Cari nilai maksimum `sm_full`. Tanggalnya = `global_peak_date`.

#### Langkah 3 — jendela aktif

```
win_start = max(global_peak_date − 7 hari, 1 Juni 2026)
```

Jendela aktif = `win_start` sampai 30 November 2026.

#### Langkah 4 — puncak di jendela aktif

Hitung ulang rata-rata bergerak 3 hari di jendela aktif, lalu cari maksimumnya.

| Field | Arti |
|---|---|
| `peak_date` | tanggal puncak |
| `peak_value_smoothed` | nilai puncak setelah smoothing |
| `total_news_volume` | total berita dari `win_start` sampai 30 November |
| `days_to_half` | hari pertama setelah puncak dengan `sm < 50%` puncak |
| `days_to_threshold` | hari pertama dari **2 hari berturut-turut** dengan `sm < 10%` puncak |
| `days_observed_after_peak` | jumlah hari dari puncak sampai 30 November |
| `censored_half` | `true` jika `days_to_half` kosong |
| `censored_threshold` | `true` jika `days_to_threshold` kosong |

**Penting:** umur dihitung **dari puncak**, bukan dari berita pertama.

Contoh:

```
Berita pertama : 2 Juni
Puncak         : 30 September
days_to_half   : 5
```

Artinya: 5 hari **setelah 30 September**, bukan 5 hari setelah 2 Juni.

#### Mengapa target bukan total masa hidup dari `first_seen_date`

Judul proyek menyebut "siklus hidup", tetapi total masa hidup **tidak bisa**
dihitung langsung sebagai `days_to_peak + days_to_half`. `first_seen_date`
adalah tanggal berita pertama yang ditemukan crawler, bukan awal isu yang
sebenarnya. Sebanyak 86 dari 98 isu punya `first_seen_date` di Juni 2026,
sementara puncaknya tersebar September–November; 25 isu bahkan
`left_censored`. Akibatnya median `days_to_peak` sekitar 119 hari—bahkan 105
hari untuk isu yang tidak left-censored—dan angka itu lebih mencerminkan awal
jendela crawling serta latar pemberitaan yang tipis, bukan umur isu.

Karena itu target yang dipakai adalah **fase peluruhan setelah puncak**:
`days_to_half` untuk titik tengah (50% puncak) dan `days_to_threshold` untuk
akhir peluruhan (2 hari berturut-turut <10% puncak). Untuk membuatnya lebih
mudah dibaca, hasil retrospektif dapat diterjemahkan menjadi tanggal absolut:

```
perkiraan tanggal turun 50% = peak_date + days_to_half
perkiraan tanggal selesai   = peak_date + days_to_threshold
```

atau, untuk prediksi, `peak_date + prediction_median`.

Keterbatasan ini juga berarti "3 hari setelah puncak" belum actionable untuk
isu baru: puncak belum diketahui saat prediksi dibuat. Untuk monitoring,
pertanyaan yang lebih tepat adalah peluang isu masih aktif beberapa hari lagi
(conditional survival). Implementasinya sudah ada di `tools/aft_plot.py`,
tetapi tetap bersyarat pada waktu sejak puncak, bukan sejak `first_seen_date`.
Memprediksi kapan puncak terjadi memerlukan model terpisah dengan target
`days_to_peak`; fitur 3 hari pertama kemungkinan lemah karena 90 dari 98 isu
mencapai puncak setelah 3 hari pertama, dan definisi puncak itu sendiri
subjektif.

Rekomendasi penulisan: judul akhir yang dipakai adalah *"Siklus Hidup Isu
Publik Indonesia: Peluruhan Atensi dan Peluang Bertahan Setelah Puncak"*.
Dengan judul itu, "siklus hidup" dibaca sebagai dua fase: menuju puncak
(deskriptif, dengan 25 isu left-censored) dan pasca-puncak (dimodelkan dengan
AFT, lalu dibaca bersyarat lewat conditional survival). Fase pertama tidak
diklaim sebagai prediksi.

#### Langkah 5 — `peak_in_first_3d`

`true` jika `peak_date` berada di antara `first_seen_date` dan `first_seen_date + 2 hari`.

### 7.5 `assemble_ml` — tabel akhir

Menggabungkan fitur dan target, lalu menyimpan 98 baris.

Kolom tabel ML (Spark, 22 kolom):

```
tema, topic, first_seen_date, left_censored,
news_vol_3d, yt_video_vol_3d, yt_comment_vol_3d, yt_views_3d,
yt_likes_3d, yt_orig_comments_3d, growth_rate_d1_d3,
unique_domains_3d, mean_tone_3d,
peak_date, peak_value_smoothed, total_news_volume,
days_to_half, censored_half,
days_to_threshold, censored_threshold,
days_observed_after_peak, peak_in_first_3d
```

---

## 8. Kamus data lengkap

### 8.1 `raw_data/*.json` — 14 field

Lihat bagian 5.2. Ringkasnya:

| Field | Peran |
|---|---|
| `tema`, `topic`, `kind` | identitas |
| `id`, `content_hash` | ID & dedup |
| `source_domain`, `url` | sumber |
| `title`, `snippet` | teks |
| `published_at`, `collected_at` | waktu |
| `tone` | skor nada |
| `metrics` | views/likes/comments |
| `video_id` | ID YouTube |

### 8.2 `processed/raw_clean` — 13 kolom

| Field | Arti |
|---|---|
| `tema`, `topic`, `kind` | identitas |
| `date` | tanggal (dari `published_at`) |
| `published_at` | waktu terbit lengkap |
| `url` | tautan |
| `source_domain` | sumber |
| `title`, `snippet` | teks |
| `tone` | skor nada |
| `m_views`, `m_likes`, `m_comments` | metrics yang dipecah |

### 8.3 `data/daily.csv` — 11 kolom

| Field | Arti |
|---|---|
| `date` | tanggal (183 hari) |
| `tema`, `topic` | identitas |
| `news_volume` | jumlah berita hari itu |
| `video_volume` | jumlah video hari itu |
| `comment_volume` | jumlah komentar hari itu |
| `total_volume` | jumlah semua record |
| `unique_domains` | sumber unik hari itu |
| `mean_tone` | rata-rata tone; kosong jika tidak ada record |
| `yt_views` | total views video |
| `yt_likes` | total like video + vote komentar |

### 8.4 `data/ml.csv` — 22 kolom

| Field | Arti | Peran |
|---|---|---|
| `tema` | kategori | fitur/analisis |
| `topic` | nama isu | identitas, **bukan fitur** |
| `first_seen_date` | tanggal berita pertama | split temporal, **bukan fitur** |
| `left_censored` | isu sudah ada sebelum 1 Juni | fitur opsional |
| `news_vol_3d` | berita hari 1–3 | fitur |
| `yt_video_vol_3d` | video hari 1–3 | fitur |
| `yt_comment_vol_3d` | record komentar hari 1–3 | **selalu 0**, jangan dipakai |
| `yt_views_3d` | views video hari 1–3 | fitur |
| `yt_likes_3d` | like video + vote komentar hari 1–3 | fitur |
| `yt_orig_comments_3d` | jumlah komentar di halaman video | fitur |
| `growth_rate_d1_d3` | pertumbuhan berita hari 1→3 | fitur |
| `unique_domains_3d` | sumber unik hari 1–3 | fitur |
| `mean_tone_3d` | rata-rata tone hari 1–3 | fitur |
| `peak_date` | tanggal puncak | **bukan fitur** (bocor) |
| `peak_value_smoothed` | nilai puncak | **bukan fitur** (bocor) |
| `total_news_volume` | total berita jendela aktif | **bukan fitur** (bocor) |
| `days_to_half` | umur sampai <50% puncak | target utama |
| `censored_half` | `days_to_half` kosong? | status target half |
| `days_to_threshold` | umur sampai 2 hari <10% puncak | target sekunder |
| `censored_threshold` | `days_to_threshold` kosong? | status target threshold |
| `days_observed_after_peak` | lama pengamatan setelah puncak | untuk duration censored |
| `peak_in_first_3d` | puncak di hari 1–3? | **bukan fitur** (turunan target) |

### 8.5 `crawl_audit.csv` — 11 kolom

| Field | Arti |
|---|---|
| `tema`, `topic` | identitas |
| `news_records` | jumlah berita |
| `yt_video_records` | jumlah video |
| `yt_comment_records` | jumlah komentar |
| `total_records` | jumlah semua |
| `min_date`, `max_date` | rentang tanggal record |
| `active_days` | jumlah tanggal berbeda yang ada record |
| `cross_topic_duplicate_urls` | URL yang muncul di topik lain |
| `status` | `OK` / `LOW_DATA` |

### 8.6 `topics.txt` — 3 bagian

```
Tema | slug_topik | kata_kunci
```

### 8.7 Konvensi nama kolom

| Pola | Arti |
|---|---|
| `_3d` | 3 hari pertama sejak berita pertama |
| `_vol` | jumlah record |
| `yt_` | dari YouTube |
| `smoothed` | rata-rata bergerak 3 hari |
| `censored_half` | target half belum teramati |
| `censored_threshold` | target threshold belum teramati |
| `left_censored` | isu sudah berjalan sebelum awal pengamatan |

---

## 9. Target umur dan censoring

Ini bagian paling penting dan paling sering membingungkan.

### 9.1 Dua peristiwa, dua target

| Target | Peristiwa | Teramati |
|---|---|---:|
| `days_to_half` | volume turun di bawah **50%** puncak | 86 |
| `days_to_threshold` | volume **2 hari berturut-turut** di bawah **10%** puncak | 59 |

Keduanya mengukur hal berbeda:

- **Half** = "kapan isu kehilangan setengah atensinya".
- **Threshold** = "kapan isu benar-benar sepi".

### 9.2 Censoring itu menempel pada peristiwa, bukan pada isu

Isu bisa **sudah melewati 50%** tetapi **belum melewati 10%**. Karena itu satu flag tidak cukup.

Tabel silang nyata:

| | `days_to_threshold` terisi | `days_to_threshold` kosong |
|---|---:|---:|
| **`days_to_half` terisi** | 59 | **27** |
| **`days_to_half` kosong** | 0 | 12 |

Angka penting:

- `censored_half` = **12 isu**.
- `censored_threshold` = **39 isu**.
- **27 isu punya `days_to_half` pasti, tetapi akan salah jika memakai flag threshold.**

### 9.3 Kenapa `censored_half` dan `censored_threshold` harus dipisah

Kalau memakai `censored_threshold` untuk model half:

| Isu | `days_to_half` | `days_to_threshold` | `days_observed_after_peak` | Flag threshold |
|---|---|---:|---:|---|
| `Daya_Beli` | **9** | kosong | 25 | `true` |

Model akan diberi:

```
duration = 25
censor   = 1
```

Padahal kenyataannya:

```
duration = 9
censor   = 0
```

Itu bukan hanya salah flag — **nilai targetnya juga salah**. Ada 27 isu seperti ini.

Kesimpulan:

> **Satu model = satu target = satu flag.** Jangan mencampur target half dengan flag threshold.

### 9.4 Kenapa tidak digabung saja

| Cara menggabung | Masalah |
|---|---|
| `min(half, threshold)` | Hampir selalu half; threshold tidak terpakai |
| `max(half, threshold)` | Definisi "selesai" berbeda antar-isu |
| Rata-rata | 50% dan 10% adalah peristiwa berbeda, bukan dua pengukuran hal sama |
| Tumpuk 2 baris per isu | Satu isu muncul dua kali → data latih/uji bocor |
| Pakai threshold saja | Konsisten, tetapi hanya 59 teramati dan 39 censored |
| Pakai half saja | Konsisten, 86 teramati dan 12 censored |

Yang konsisten hanya dua pilihan terakhir. Proyek ini memilih **half sebagai target utama** karena lebih kuat secara statistik.

### 9.5 Contoh isu censored

| Isu | Puncak | Hari teramati setelah puncak | Jenis |
|---|---|---:|---|
| `Banjir_Rob` | 30 Nov | 0 | terlalu muda |
| `Bandung_Barat` | 27 Nov | 3 | terlalu muda |
| `Nintendo_Switch` | 6 Nov | **24** | benar-benar panjang |

`Nintendo_Switch` bukan "data kurang": ia diamati 24 hari setelah puncak dan tetap belum turun 50%. Ini bukti isu panjang. Kalau dibuang, model kehilangan contoh paling berharga.

### 9.6 Aturan membentuk `duration` dan `censor`

Untuk target `days_to_half`:

```
duration = days_to_half             jika terisi
         = days_observed_after_peak jika kosong

censor   = 1 jika days_to_half terisi   (event terjadi)
         = 0 jika days_to_half kosong   (right-censored)
```

Untuk target `days_to_threshold`:

```
duration = days_to_threshold        jika terisi
         = days_observed_after_peak jika kosong

censor   = 1 jika days_to_threshold terisi   (event terjadi)
         = 0 jika days_to_threshold kosong   (right-censored)
```

Di Spark MLlib, `censor = 1.0` berarti **event terjadi** dan `censor = 0.0`
berarti right-censored. Ini kebalikan dari sebagian library survival lain
(mis. `lifelines`), jadi jangan tertukar. Implementasi `app/aft.py` memakai
konvensi Spark ini.

### 9.7 Arti "belum selesai" dalam prediksi dan evaluasi

| Pertanyaan | Butuh isu selesai? |
|---|---|
| "Prediksi 8 hari, kenyataan 10 hari" (selisih pasti) | ✅ Ya |
| "Mana yang lebih lama: A atau B?" (urutan) | ❌ Tidak, C-index bisa |
| "Masih aktif di hari ke-14?" | ❌ Tidak, isu censored yang teramati ≥14 hari punya jawaban |

Prinsip:

- **Melatih** memakai semua isu, termasuk censored, dengan flag.
- **Menguji RMSE/MAE** hanya pada isu selesai.
- **Menguji C-index** memakai semua isu yang bisa dibandingkan.
- **Melaporkan isu censored** sebagai perkiraan + ketidakpastian, bukan "akurat".

### 9.8 Jangan membuang isu censored

Isu panjang lebih mungkin censored. Kalau dibuang:

```
data latih hanya isu pendek
        ↓
model belajar "isu biasanya cepat selesai"
        ↓
prediksi untuk isu baru terlalu pendek
```

Itu kebalikan dari yang dibutuhkan.

---

## 10. Empat analisis Spark SQL

Kode: `app/analisis.py`. Semua membaca Parquet di HDFS, bukan CSV. Hasil ditulis ke `output/`.

### 10.1 Analisis 1 — volume berita per tema per bulan

Pertanyaan: kapan setiap tema paling ramai?

SQL ringkas:

```sql
SELECT tema,
       date_format(date, 'yyyy-MM') AS bulan,
       COUNT(*) AS berita
FROM raw_clean
WHERE kind = 'news'
GROUP BY tema, date_format(date, 'yyyy-MM')
ORDER BY tema, bulan
```

Output: `output/analisis_1_volume/`.

Cara membaca:

- Bulan dengan batang tertinggi = puncak atensi tema.
- Bandingkan antar tema: apakah ramai bersamaan atau bergantian?
- Ingat: ini **jumlah berita**, bukan jumlah isu.

### 10.2 Analisis 2 — media dan channel dominan

Pertanyaan: media mana yang paling banyak meliput tiap tema? Channel YouTube mana yang paling aktif?

SQL ringkas:

```sql
WITH hitung AS (
  SELECT tema, kind, source_domain, COUNT(*) AS jumlah
  FROM raw_clean
  WHERE source_domain IS NOT NULL
  GROUP BY tema, kind, source_domain
),
ranking AS (
  SELECT *, row_number() OVER (
    PARTITION BY tema, kind ORDER BY jumlah DESC, source_domain
  ) AS rn
  FROM hitung
)
SELECT tema, kind, rn AS peringkat, source_domain, jumlah
FROM ranking
WHERE rn <= 5
ORDER BY tema, kind, rn
```

Output: `output/analisis_2_domain/`.

Cara membaca:

- `kind = news` → media massa.
- `kind = video` / `comment` → channel YouTube.
- Dominasi satu sumber bisa berarti bias liputan.

### 10.3 Analisis 3 — statistik umur isu per tema

Pertanyaan: tema mana yang isunya paling panjang?

SQL ringkas:

```sql
SELECT tema,
       COUNT(*) AS n_isu,
       SUM(CASE WHEN censored_half THEN 1 ELSE 0 END) AS n_censored_half,
       SUM(CASE WHEN censored_threshold THEN 1 ELSE 0 END) AS n_censored_threshold,
       COUNT(days_to_half) AS n_half,
       ROUND(AVG(days_to_half), 2) AS mean_half,
       ROUND(PERCENTILE(days_to_half, 0.5), 2) AS median_half,
       COUNT(days_to_threshold) AS n_threshold,
       ROUND(AVG(days_to_threshold), 2) AS mean_threshold,
       ROUND(PERCENTILE(days_to_threshold, 0.5), 2) AS median_threshold
FROM ml
GROUP BY tema
ORDER BY tema
```

Output: `output/analisis_3_umur/`.

Cara membaca:

- `n_half` = jumlah isu yang umur half-nya teramati.
- `median_half` = umur tengah; lebih tahan outlier daripada mean.
- `n_censored_half` = isu yang belum turun 50%.
- Jangan membandingkan median antar tema tanpa melihat `n` dan censoring.

### 10.4 Analisis 4 — tone per tema

Pertanyaan: tema mana yang pemberitaannya paling negatif?

SQL ringkas:

```sql
SELECT tema,
       COUNT(*) AS n,
       ROUND(AVG(tone), 3) AS mean_all,
       SUM(CASE WHEN tone <> 0 THEN 1 ELSE 0 END) AS n_nonzero,
       ROUND(100.0 * SUM(CASE WHEN tone <> 0 THEN 1 ELSE 0 END)
             / COUNT(tone), 1) AS persen_nonzero,
       ROUND(AVG(CASE WHEN tone <> 0 THEN tone END), 3) AS mean_nonzero
FROM raw_clean
GROUP BY tema
ORDER BY tema
```

Output: `output/analisis_4_tone/`.

Cara membaca:

- `mean_all` rendah bisa berarti banyak tone 0, bukan berita netral.
- `mean_nonzero` lebih jujur untuk melihat arah tone.
- `persen_nonzero` menunjukkan seberapa banyak teks yang benar-benar kena leksikon.

**Status:** ✅ kode, eksekusi, tangkapan layar (`assets/06-analisis-1.png` sampai `06-analisis-4.png`), dan plot (`assets/plot-analisis-*.png`) sudah ada. CSV hasil ada di `data/analisis/`.

---

## 11. Visualisasi dan cara membaca plot

Ada dua kelompok plot:

1. **Empat plot validasi dataset** di `assets/plot-*.png` (dibuat `tools/make_plots.py`). Penjelasan lengkap ada di [`cara_baca_plot.md`](cara_baca_plot.md).
2. **Empat plot hasil analisis SQL** di `assets/plot-analisis-*.png` (dibuat `tools/plot_analisis.py`).

### 11.1 Komposisi data per tema

File: `row_composition_per_tema.png`.

- Batang bertumpuk: berita + video + komentar.
- Hiburan mendominasi (>42.000 baris), Teknologi paling sedikit (~6.200).
- Menunjukkan bahwa dataset benar-benar menggabungkan media dan YouTube.

### 11.2 Proporsi isu belum meluruh

File: `censored_share_per_tema.png`.

- Memakai definisi **threshold 10%** → `censored_threshold`.
- Ekonomi ~70%, Teknologi ~53%, Politik ~10%.
- Artinya: isu ekonomi cenderung panjang/terus bergulir; isu politik cepat digantikan.

### 11.3 Histogram umur isu

File: `days_to_threshold_hist_per_tema.png`.

- Hanya isu yang **selesai** (n = 59).
- Distribusi miring ke kanan: mayoritas 3–7 hari, ekor panjang sampai 20–44 hari.
- Ekonomi hanya n=6 karena 70% censored.

### 11.4 Boxplot umur per tema

File: `lifespan_boxplot_per_tema.png`.

- Kotak = 50% data tengah; garis oranye = median; segitiga hijau = mean.
- Mean selalu di atas median → ditarik outlier viral.
- Outlier: Hiburan ~74 hari, Ekonomi ~58 hari, Politik ~44 hari.
- Isu censored dimasukkan sebagai **batas bawah**, bukan angka final.

**Peringatan:** jangan membaca plot 4 sebagai "umur pasti" untuk isu censored. Nilainya adalah minimal.

### 11.5 Empat plot hasil analisis SQL

| File | Isi | Cara membaca |
|---|---|---|
| `plot-analisis-1-volume.png` | volume berita per tema per bulan | lihat bulan ramai tiap tema |
| `plot-analisis-2-domain.png` | media/channel dominan per tema | lihat konsentrasi sumber |
| `plot-analisis-3-umur.png` | statistik umur per tema | bandingkan median dan censoring |
| `plot-analisis-4-tone.png` | tone per tema | lihat `mean_nonzero`, bukan hanya `mean_all` |

Plot ini dibuat dari CSV di `data/analisis/`, bukan langsung dari HDFS, supaya mudah diperiksa dan diulang.

---

## 12. Baseline dan filosofi evaluasi

Baseline adalah **tebakan bodoh** sebagai pembanding. Tanpa baseline, model bisa terlihat bagus padahal tidak berguna.

| Model | Baseline | Kenapa |
|---|---|---|
| Naive Bayes | Selalu tebak "Hiburan" → **42,6%** | Kelas mayoritas |
| AFT | Selalu tebak **median** (3 hari) | Tidak perlu belajar apa pun |
| AFT | **C-index 0,5** | Setara lempar koin |

| Tanpa baseline | Dengan baseline |
|---|---|
| "Akurasi NB 43%!" | "Tebakan bodoh saja 42,6%, jadi NB hampir tidak berguna" |
| "C-index 0,55!" | "Tebakan median saja 0,50, jadi model hanya sedikit lebih baik" |

**Aturan:** kalau model tidak mengalahkan baseline, itu **temuan sah**, bukan kegagalan yang harus disembunyikan.

---
