# 13. Naive Bayes (🟡 kode siap, job sempat OOM)
> Bagian dari dokumentasi proyek. Daftar isi: [README.md](README.md).


Kode sudah disiapkan di `app/naive_bayes.py` (231 baris). Job pernah dicoba di
cluster tetapi **gagal karena kehabisan memori** (exit 137/OOM), sehingga belum
ada output `nb_*` di HDFS dan belum ada `data/nb/` atau `assets/nb_confusion.png`.
Semua angka hasil di bagian ini adalah **perkiraan/rencana**, bukan hasil nyata.

### 13.1 Apa itu Naive Bayes

Naive Bayes adalah klasifikasi probabilistik berbasis **Teorema Bayes**:

```
P(C | D) ∝ P(C) × P(w₁ | C) × P(w₂ | C) × ... × P(wₙ | C)
```

- `C` = kelas/tema.
- `D` = dokumen (judul + snippet).
- `wᵢ` = kata.
- `P(C)` = prior kelas.
- `P(wᵢ | C)` = peluang kata muncul di kelas itu.

Disebut **naive** karena menganggap semua kata **independen** padahal kenyataannya tidak. Meskipun asumsi ini salah, NB sering bekerja baik untuk klasifikasi teks.

### 13.2 Kenapa cocok untuk proyek ini

| Alasan | Penjelasan |
|---|---|
| Data teks besar | 76.454 berita, cukup untuk estimasi probabilitas kata |
| Cepat & ringan | Cocok untuk Spark MLlib dan iterasi cepat |
| Tahan data kecil per kelas | Teknologi hanya 3.581 berita, tetap bisa dilatih |
| Interpretable | Bisa dilihat kata mana yang menandakan tema |
| Baseline kuat | Sering sulit dikalahkan model sederhana lain |
| Sesuai panduan | Termasuk algoritma MLlib yang diakui |

### 13.3 Data dan label

- Sumber: `raw_clean` dengan `kind = news`.
- Jumlah: **76.454 berita**.
- Label: `tema` (5 kelas).
- Distribusi:

| Tema | Berita | Proporsi |
|---|---:|---:|
| Hiburan | 32.551 | 42,6% |
| Ekonomi | 20.729 | 27,1% |
| Politik | 9.996 | 13,1% |
| Bencana | 9.597 | 12,6% |
| Teknologi | 3.581 | 4,7% |

Kelas tidak seimbang. Karena itu **macro-F1** wajib dilaporkan, bukan hanya accuracy.

### 13.4 Fitur dan praproses

**Dipakai:**

- `title`
- `snippet`
- Gabungan keduanya menjadi satu kolom teks.

**Dibuang:**

| Field | Kenapa |
|---|---|
| `topic` | Mengandung kata yang mirip tema → bocor |
| `source_domain` | Domain tertentu condong ke satu tema → bocor |
| `url` | Bisa mengandung nama topik |
| `published_at` | Bisa jadi shortcut waktu, bukan isi |
| `metrics` | Tidak relevan untuk tema |
| `id`, `content_hash` | Identitas, bukan isi |

**Pipeline di `app/naive_bayes.py`:**

```
Tokenizer
  → HashingTF (2^18 = 262.144 fitur)
  → IDF (minDocFreq = 2)
  → NaiveBayes (multinomial, smoothing = 1.0)
```

Catatan: kode memakai **TF-IDF**, bukan count mentah. Secara teori NB multinomial lebih cocok dengan count, tetapi TF-IDF sering memberi hasil setara/lebih baik pada teks pendek. Jika ingin membandingkan, buat varian tanpa `IDF` sebagai baseline mini.

### 13.5 Pembagian data

- **80% latih, 20% uji** dengan `randomSplit([0.8, 0.2], seed=42)`.
- Belum stratified; proporsi kelas mengikuti data. Ini keterbatasan yang harus disebut.
- **Dedup URL sebelum split.** Artikel yang URL-nya muncul di lebih dari satu topik dibuang semuanya, supaya label tidak ganda dan tidak bocor antar-split.

### 13.6 Output yang diharapkan

**a. Tabel prediksi per berita**

| Judul | Tema asli | Tebakan | Keyakinan |
|---|---|---|---|
| "Harga beras naik lagi..." | Ekonomi | Ekonomi | 0,91 |
| "Timnas menang di final..." | Hiburan | Hiburan | 0,88 |
| "Korupsi dana bansos..." | Politik | Politik | 0,76 |

**b. Tabel metrik**

| Metrik | Arti |
|---|---|
| Accuracy | persentase tebakan benar |
| Macro-F1 | rata-rata F1 per tema, semua kelas dihitung setara |
| Weighted-F1 | rata-rata F1 dengan bobot jumlah data |
| Precision/recall per kelas | kualitas per tema |
| Confusion matrix | tebakan vs kenyataan |

**c. Confusion matrix**

| Kenyataan \ Tebakan | Politik | Ekonomi | Hiburan |
|---|---:|---:|---:|
| Politik | 850 | 120 | 30 |
| Ekonomi | 90 | 1.200 | 40 |
| Hiburan | 20 | 30 | 2.500 |

(Di atas hanya ilustrasi format, bukan hasil nyata.)

**d. Artefak yang akan dihasilkan `app/naive_bayes.py`**

| Output HDFS | Isi |
|---|---|
| `output/nb_metrics` | n data, n latih, n uji, baseline, accuracy, macro-F1, waktu latih/prediksi |
| `output/nb_per_tema` | precision, recall, F1, support per tema |
| `output/nb_confusion` | matriks kebingungan dengan nama tema |
| `output/nb_topik_salah` | 20 topik dengan akurasi terendah (minimal 10 berita uji) |
| `output/nb_skala` | eksperimen 25/50/100% data latih |

Plot lokal: `assets/nb_confusion.png` (dibuat `tools/nb_plot.py` dari `data/nb/nb_confusion.csv`).

### 13.7 Cara membaca hasil

| Hasil | Arti | Tindakan |
|---|---|---|
| Accuracy ≈ 42,6% | Tidak ada sinyal / model lemah | Coba Logistic Regression |
| 43–60% | Sinyal lemah | Periksa fitur & label |
| 60–75% | Wajar | Laporkan macro-F1 |
| >75% | Bagus | Curigai kebocoran/duplikat, cek ulang |
| Macro-F1 rendah | Kelas minoritas kalah | Laporkan per kelas, coba class weight |
| Politik ↔ Ekonomi sering tertukar | Tema tumpang tindih | Jelaskan, jangan dipaksa |

**Perkiraan hasil (🟡 bukan hasil nyata):** accuracy **60–80%**, macro-F1 **0,50–0,75**. Angka ini bisa jauh berbeda; yang penting adalah perbandingan dengan baseline dan penjelasan kesalahannya.

### 13.8 NB sebagai audit label, bukan penghapus data

NB **tidak** dipakai untuk:

- menghapus berita,
- mengganti label secara otomatis,
- memfilter data AFT.

NB dipakai untuk:

- mengukur apakah label `tema` konsisten dengan isi teks,
- menemukan topik yang sering salah,
- memberi bahan revisi lewat **tabel pemetaan**.

Cara memakai hasil NB secara aman:

1. Latih NB dengan cross-validation.
2. Ambil **out-of-fold prediction** (prediksi untuk data yang tidak dilihat saat latihan).
3. Hitung **agreement** (setuju/tidak) dan **entropy** (seberapa ragu).
4. Topik dengan ketidaksesuaian tinggi diperiksa manusia.
5. Kalau label topik perlu diubah, catat di `topic_theme_map.csv`, **jangan edit JSON**.

`agreement` dan `entropy` boleh dicoba sebagai fitur tambahan AFT, tetapi **opsional** dan harus dilaporkan sebagai eksperimen.

### 13.9 Keterbatasan NB

- Tema bisa tumpang tindih (Politik vs Ekonomi).
- Judul pendek, snippet sering sama dengan judul.
- Label dibuat manusia → subjektif.
- Kelas tidak seimbang.
- Split acak belum stratified, sehingga proporsi kelas di data uji bisa sedikit bergeser.
- Domain dan topik harus dibuang, sehingga sinyal berkurang.
- TF-IDF pada teks pendek bisa menghasilkan vektor renggang; `minDocFreq=2` membantu.
- NB menguji **tema**, bukan `topic` spesifik. Ia tidak tahu apakah berita benar-benar tentang "Banjir Sumatera".

### 13.10 Status implementasi

| Item | Status |
|---|---|
| Kode `app/naive_bayes.py` | ✅ ada (231 baris) |
| Pipeline Tokenizer → HashingTF → IDF → NB | ✅ ada |
| Split 80/20 seed 42 | ✅ ada |
| Metrik accuracy/macro-F1/per tema/confusion | ✅ ada |
| Eksperimen skala 25/50/100% | ✅ tertanam di kode |
| Eksekusi di Spark | 🟡 belum |
| Output `nb_*` di HDFS | 🟡 belum |
| `assets/nb_confusion.png` | 🟡 belum |

---

## 14. AFT Survival Regression (✅ sudah dijalankan)

Kode: `app/aft.py`. Plot: `tools/aft_plot.py`. Hasil nyata ada di HDFS
`output/aft_*`, CSV lokal `data/aft/`, serta gambar `assets/plot-aft-km.png`
dan `assets/plot-aft-prediksi.png`. Bagian ini menjelaskan teori sekaligus
hasil yang benar-benar diperoleh.

### 14.1 Apa itu survival analysis

Survival analysis mempelajari **waktu sampai suatu peristiwa terjadi**:

```
T = waktu sampai isu turun di bawah 50% puncak
```

Masalah utama: tidak semua isu diamati sampai peristiwanya terjadi. Sebagian **censored**: kita hanya tahu "minimal X hari", bukan umur pastinya.

### 14.2 Kenapa regresi biasa tidak cocok

| Masalah | Akibat |
|---|---|
| Isu censored dibuang | Data latih bias ke isu pendek |
| Isu censored dianggap 0 | Target salah total |
| Isu censored dianggap = hari teramati | Model terlalu percaya diri |
| OLS mengabaikan "≥" | Melanggar struktur data |

Survival analysis dirancang khusus untuk informasi "belum terjadi".

### 14.3 Apa itu AFT

**Accelerated Failure Time** memodelkan log waktu:

```
log(T) = β₀ + β₁X₁ + ... + βₖXₖ + σ·ε
```

- `T` = umur isu.
- `X` = fitur 3 hari pertama.
- `β` = koefisien.
- `σ` = skala.
- `ε` = distribusi error (mis. Weibull, log-normal, log-logistic).

Interpretasi koefisien:

```
exp(βⱼ) = rasio waktu
```

Contoh: `exp(β) = 1,2` berarti fitur itu menambah umur sekitar 20%, bukan 1,2 hari.

AFT dipilih karena:

- Menangani **right-censoring** secara eksplisit.
- Memberi prediksi waktu, bukan hanya hazard.
- Ada di **Spark MLlib** (`AFTSurvivalRegression`).
- Lebih mudah dijelaskan daripada Cox proportional hazards untuk pemula.

### 14.4 Dua target

| Target | Peristiwa | Teramati | Censored | Peran |
|---|---|---:|---:|---|
| `days_to_half` | <50% puncak | 86 | 12 | **utama** |
| `days_to_threshold` | 2 hari <10% puncak | 59 | 39 | sekunder |

Alasan half menjadi utama:

- 86 peristiwa vs 59 → lebih banyak informasi.
- Hanya 12 censored vs 39.
- Ambang 50% lebih stabil daripada 10% saat volume kecil.

Contoh masalah threshold: puncak median ~13 berita; 10% = 1,3 berita. Kalau satu hari ada 2 berita, syarat "2 hari berturut <1,3" gagal. Banyak isu dianggap "belum selesai" karena **derau angka kecil**, bukan karena masih ramai.

### 14.5 Fitur yang boleh dipakai

| Fitur | Alasan |
|---|---|
| `news_vol_3d` | intensitas awal |
| `unique_domains_3d` | luasnya peliputan |
| `mean_tone_3d` | nada awal |
| `growth_rate_d1_d3` | apakah sedang naik |
| `yt_video_vol_3d` | ada/tidaknya sinyal video |
| `yt_views_3d` | jangkauan video (banyak 0) |
| `yt_likes_3d` | interaksi awal (banyak 0) |
| `yt_orig_comments_3d` | diskusi di video |
| `left_censored` | konteks isu lama |
| `tema` (one-hot) | konteks tema |

**Fitur yang akhirnya dipakai (4, setelah uji stabilitas 5 lipatan):**

| Fitur | Bentuk | Alasan |
|---|---|---|
| `news_vol_3d` | `log1p` | intensitas awal |
| `unique_domains_3d` | `log1p` | luas peliputan |
| `mean_tone_3d` | apa adanya | nada awal |
| `yt_likes_3d` | `log1p` | interaksi awal |

`log1p` dipakai karena sebaran volume, views, dan likes sangat miring (0 sampai
ratusan ribu). Model dengan 11 fitur + dummy tema **tidak stabil**: pada
beberapa lipatan prediksi mencapai 1e93. Empat fitur ini memberi C-index
terbaik dan prediksi tetap masuk akal (maksimum sekitar 17 hari). Dummy tema
dibuang karena menurunkan C-index (0,704 → 0,606) dan menambah parameter.

### 14.6 Fitur yang dilarang (bocor jawaban)

| Field | Kenapa |
|---|---|
| `peak_date` | dari sisi target |
| `peak_value_smoothed` | dari sisi target |
| `total_news_volume` | total sepanjang isu, bukan 3 hari awal |
| `peak_in_first_3d` | turunan dari `peak_date` |
| `days_observed_after_peak` | dipakai untuk duration censored |
| `days_to_half`, `days_to_threshold` | target |
| `topic` | identitas, bukan sinyal |
| `first_seen_date` | untuk split, bukan fitur |

Kalau salah satu dipakai, model akan "mencontek".

### 14.7 Membentuk label

```python
def survival_label(row, target):
    nilai = row[target]
    if nilai is not None and nilai == nilai:   # teramati
        return nilai, 1                        # duration, censor=1 (event)
    return row["days_observed_after_peak"], 0  # censored
```

Pemakaian:

```python
duration, censor = survival_label(row, "days_to_half")
# atau
duration, censor = survival_label(row, "days_to_threshold")
```

Jangan memakai kolom `censored_threshold` untuk target half, dan sebaliknya.
Kalau `duration` masih 0 (enam isu censored dengan pengamatan 0 hari setelah
puncak), `app/aft.py` menggantinya dengan batas bawah **0,5 hari** karena AFT
mensyaratkan durasi > 0.

### 14.8 Pembagian data (yang dipakai)

- **5 lipatan per isu** dengan `randomSplit([0.2]×5, seed=42)`. Satu baris =
  satu isu, jadi tidak ada isu yang muncul di latih dan uji sekaligus.
- Metrik dihitung dari prediksi **out-of-fold**: setiap isu diprediksi oleh
  model yang tidak melihatnya. Hasilnya digabung, bukan dirata-ratakan dari
  skor tiap lipatan.
- Proporsi censored tidak dijamin sama di setiap lipatan karena split acak
  (bukan stratified). Ini keterbatasan yang dilaporkan.
- Temporal split (Juni–September latih, Oktober–November uji) **belum**
  dikerjakan; hanya menjadi opsi eksperimen tambahan.

### 14.9 Output yang dihasilkan

**a. Tabel prediksi** (contoh nyata dari `data/aft/aft_predictions.csv`)

| Isu | Duration | Censor | Prediksi mean | Prediksi median |
|---|---:|---:|---:|---:|
| `Erupsi_Marapi` | 0,5 | 0 (censored) | 3,18 | 2,60 |
| `Pengungsian_Sorong` | 3 | 1 (event) | 3,38 | 2,76 |
| `Raja_Ampat` | 3 | 1 (event) | 3,61 | 2,95 |

**b. Kurva survival**

Kaplan–Meier per tema di `assets/plot-aft-km.png`. Median KM: Bencana 3,
Ekonomi 3, Hiburan 3, Politik 2, Teknologi 3 hari.

**c. Tabel metrik**

| Metrik | Arti |
|---|---|
| C-index | kemampuan mengurutkan isu pendek vs panjang |
| RMSE/MAE mean | error prediksi mean pada isu yang event-nya terjadi |
| RMSE/MAE median | error prediksi median (kuantil 0,5) |
| Baseline | prediksi konstan median KM (3 hari) |

**d. Koefisien** (fitur numerik sudah distandarkan)

| Fitur | Koefisien | `exp(β)` |
|---|---:|---:|
| `log_news` | −0,044 | 0,956 |
| `log_domains` | +0,184 | 1,202 |
| `mean_tone_3d` | +0,048 | 1,049 |
| `log_likes` | +0,183 | 1,201 |

**e. Artefak nyata**

- HDFS: `output/aft_metrics`, `aft_coefficients`, `aft_km`, `aft_predictions`
- Lokal: `data/aft/aft_*.csv`
- Plot: `assets/plot-aft-km.png`, `assets/plot-aft-prediksi.png`
- Kode: `app/aft.py`, `tools/aft_plot.py`

### 14.10 Metrik dan cara membaca

**C-index (concordance):**

- 0,5 = acak.
- 0,51–0,55 = sangat lemah.
- 0,55–0,65 = moderat; wajar untuk n=98.
- 0,65–0,75 = baik.
- >0,75 = curigai kebocoran atau data terlalu mudah.

Cara sederhana: dari 100 pasangan isu, berapa kali model benar menebak mana yang lebih lama. Isu censored tetap bisa dipakai selama hubungannya pasti.

**RMSE/MAE:**

- Hanya untuk isu yang peristiwanya teramati.
- Selalu bandingkan dengan baseline median.
- MAE lebih mudah dijelaskan: "rata-rata meleset X hari".

**Hasil nyata (out-of-fold, 98 isu):**

| Ukuran | Model AFT | Baseline median 3 |
|---|---:|---:|
| C-index | **0,704** (3.515 pasangan) | 0,500 |
| RMSE mean | 2,751 | 1,905 |
| MAE mean | 1,566 | 1,000 |
| RMSE median | 2,427 | 1,905 |
| MAE median | 1,276 | 1,000 |
| RMSE median dibulatkan | 2,449 | — |
| MAE median dibulatkan | 1,209 | — |

C-index 0,704 masuk kategori **baik** (0,65–0,75). Tetapi RMSE/MAE model
masih **di atas baseline**: konstanta 3 hari sulit dikalahkan karena target
`days_to_half` banyak bernilai 2–3 hari. Jadi model lebih berguna untuk
**mengurutkan** isu daripada menebak angka harinya. Ini dilaporkan apa adanya.

### 14.11 Kenapa hasilnya mungkin moderat

Dari eksplorasi awal:

- Tema hanya menjelaskan sekitar **4,6%** variasi umur (permutation p ≈ 0,335).
- Korelasi fitur 3 hari dengan `days_to_half` sekitar **0,00–0,05**.
- `news_vol_3d` median hanya **2**.
- Hanya **11/98** isu punya video dalam 3 hari pertama.
- `yt_comment_vol_3d` **selalu 0**.

Artinya, sinyal awal memang tipis. Hasil nyata C-index 0,704 menunjukkan sinyal
urutan tetap ada, meskipun error titik belum mengalahkan median. Model yang
moderat adalah hasil yang jujur, bukan kegagalan.

### 14.12 Keterbatasan AFT

- Target hanya mencakup **fase pasca-puncak** (`days_to_half`). Total masa
  hidup dari `first_seen_date` tidak dipakai karena tanggal itu bukan awal isu
  yang sebenarnya; 25 isu `left_censored` dan median `days_to_peak` ~119 hari
  (lihat 02 §7.4). "3 hari setelah puncak" juga belum actionable untuk isu
  baru karena puncaknya belum diketahui saat prediksi.
- n = 98, sangat kecil; model 11 fitur + dummy tema tidak stabil (prediksi
  bisa mencapai 1e93), sehingga akhirnya hanya 4 fitur yang dipakai.
- Dummy tema dibuang: C-index turun dari 0,704 menjadi 0,606 dan parameter
  bertambah.
- 12 isu censored (half) / 39 (threshold); 6 isu censored berdurasi 0 diganti
  0,5 hari.
- Puncak di akhir November membuat pengamatan setelah puncak sangat pendek.
- Definisi puncak dan ambang memengaruhi target.
- Fitur 3 hari pertama mungkin tidak menangkap eskalasi yang terjadi belakangan.
- `left_censored` 25 isu bisa bias.
- YouTube terlalu jarang untuk memberi sinyal kuat.
- Target `days_to_half` bersifat diskret dan menumpuk di 2–3 hari, sehingga
  konstanta median sulit dikalahkan untuk RMSE/MAE.
- 5 lipatan tidak stratified; proporsi censored tiap lipatan bisa berbeda.
- Prediksi cenderung terkompresi: isu sangat panjang (12–13 hari) diprediksi
  lebih pendek.

### 14.13 Memilih target: `days_to_half` atau `days_to_threshold`

`days_to_half` adalah **titik tengah peluruhan**: isu baru turun ke 50% puncak,
masih mungkin naik lagi. `days_to_threshold` adalah **akhir peluruhan**: volume
sudah 2 hari berturut-turut di bawah 10% puncak, sehingga lebih dekat ke "isu
selesai". Untuk judul "Siklus Hidup", threshold secara semantik lebih sesuai.

Trade-off-nya:

| Target | Event | Censored | Median | Kelebihan | Kelemahan |
|---|---:|---:|---:|---|---|
| `days_to_half` | 86 | 12 | 3 hari | lebih stabil, event banyak | baru titik tengah |
| `days_to_threshold` | 59 | 39 | 5 hari | lebih dekat akhir siklus | censoring tinggi, sensitif derau volume kecil |

Rencana analisis: jadikan threshold target utama untuk pertanyaan "kapan isu
hampir selesai", sementara half tetap dilaporkan sebagai titik tengah dan
pembanding robustness. `app/aft.py` mendukung `--target threshold`; hasilnya
ditulis sebagai `aft_threshold_*` agar tidak menimpa hasil half.

**Hasil setelah dijalankan:** threshold belum layak menjadi model utama.
C-index 0,537 (3.083 pasangan), RMSE/MAE median 15,13/9,42, sedangkan baseline
median 5 hari memberi 9,74/5,42. Artinya model kalah dari konstanta sederhana.
Penyebabnya 39 censored, ekor panjang sampai 44 hari, dan ambang 10% yang
sensitif saat volume puncak hanya ~13 berita. Keputusan akhir: `days_to_half`
tetap target prediktif utama; `days_to_threshold` dipakai sebagai statistik
deskriptif akhir siklus dan dilaporkan sebagai eksperimen negatif.

### 14.14 Conditional survival (sisa peluang setelah bertahan)

KM tidak hanya memberi satu angka median; ia bisa diubah menjadi pertanyaan
bersyarat yang lebih operasional:

```
C(t, k) = S(t+k) / S(t)
        = peluang isu masih aktif k hari lagi,
          diberikan ia sudah aktif t hari setelah puncak
```

Hasil gabungan 98 isu (`days_to_half`):

| Sudah aktif | n tersisa | Peluang +1 hari | Peluang +2 hari |
|---:|---:|---:|---:|
| puncak (t=0) | 98 | 95,7% | 64,9% |
| 1 hari | 87 | 67,8% | 25,4% |
| 2 hari | 56 | 37,5% | 18,8% |
| 3 hari | 20 | 50,0% | 30,0% |

Peluang bertahan turun paling tajam tepat setelah puncak. Tetapi baris t=3
hanya menyisakan 20 isu, dan setelah hari ke-4 at-risk tinggal 10 atau kurang;
di situ estimasi tidak stabil dan tidak boleh ditafsirkan jauh.

Batasannya: ini bersyarat pada waktu **sejak puncak**, bukan sejak
`first_seen_date`, jadi belum menjawab isu baru yang puncaknya belum diketahui.
Sifatnya deskriptif tingkat populasi, bukan prediksi per isu—prediksi per isu
tetap dari AFT. Artefak: `data/aft/aft_conditional.csv` dan
`assets/plot-aft-conditional.png`, dibuat oleh `tools/aft_plot.py` dari
`aft_predictions.csv` (tanpa perlu menjalankan Spark lagi).

---

## 15. Hubungan Naive Bayes dan AFT

### 15.1 Urutan aktual: AFT dulu, NB menyusul

Rencana awal adalah NB dulu agar label `tema` diaudit sebelum AFT. Namun job
NB di cluster **kena OOM** (exit 137) karena RAM host terbatas, sedangkan AFT
hanya 98 baris dan aman dijalankan. Karena itu urutan aktual dibalik: **AFT
dulu, NB menyusul** setelah sumber daya cukup.

Alasan idealnya NB dulu tetap berlaku:

1. NB menguji apakah label `tema` yang dipakai AFT konsisten dengan isi berita.
2. NB punya n besar, sehingga hasilnya lebih stabil untuk interpretasi awal.
3. Kalau label bermasalah, AFT juga akan bermasalah.

Karena AFT sudah selesai, hasilnya tetap sah, tetapi audit label lewat NB
belum bisa dilaporkan.

### 15.2 NB tidak memfilter data AFT

Yang **tidak** dilakukan:

- Membuang berita yang diprediksi NB dengan keyakinan rendah.
- Mengganti `tema` otomatis dengan prediksi NB.
- Menghapus isu yang salah klasifikasi.

Alasan: filter keras mengubah distribusi data dan target, menimbulkan bias, serta membuat hasil sulit dipertanggungjawabkan.

Yang **boleh** dilakukan:

- Memakai `agreement`/`entropy` out-of-fold sebagai fitur tambahan AFT (opsional).
- Menandai topik yang perlu diperiksa manusia.
- Melaporkan ketidaksesuaian sebagai temuan.

### 15.3 Revisi label lewat tabel pemetaan

Data mentah **tidak boleh diedit**. Kalau ada label topik yang salah:

1. Buat `topic_theme_map.csv`:

```csv
topic,tema_asli,tema_efektif,alasan
Contoh_Topik,Politik,Ekonomi,"Liputan didominasi harga dan inflasi"
```

2. Join di Spark untuk membuat `tema_efektif`.
3. Simpan hasil join sebagai tabel baru, bukan menimpa `raw_data`.
4. Laporkan berapa topik yang direvisi dan alasannya.

Dengan cara ini, data mentah tetap utuh dan bisa diaudit.

---

## 16. Satu eksperimen tambahan

Panduan mewajibkan eksperimen. Proyek ini hanya mengambil **satu** agar beban realistis. Eksperimen skala data sudah **tertanam** di `app/naive_bayes.py` (fraksi latih 0,25 / 0,50 / 1,00 dengan data uji tetap), tetapi belum dijalankan.

### 16.1 Pilihan A — skala data (disarankan)

Jalankan pipeline pada:

- 25% data
- 50% data
- 100% data

Ukur:

- waktu eksekusi (wall clock),
- jumlah baris,
- jumlah partisi.

Output:

- `output/nb_skala` (dari `app/naive_bayes.py`): fraksi, n latih, n uji, accuracy, macro-F1, waktu detik.
- `experiment_scale.png` (plot lokal, dibuat dari CSV di atas).

Cara membaca:

- Apakah waktu naik linear?
- Apakah accuracy/macro-F1 membaik saat data ditambah?
- Apakah ada overhead tetap?

Keunggulan: aman, tidak mengubah definisi target, mudah diulang.

### 16.2 Pilihan B — temporal split

- Latih: isu Juni–September.
- Uji: isu Oktober–November.
- Metrik: C-index, RMSE/MAE (terbatas).

Keunggulan: meniru prediksi isu baru.

Kelemahan: data uji banyak censored; hanya 2 bulan; hasil bisa tidak stabil.

### 16.3 Yang tidak dilakukan

- Semua kombinasi ablasi.
- Dua target sekaligus dalam satu model.
- Menyambungkan NB ke AFT secara otomatis.
- Banyak model pembanding.
- Cross-validation bertingkat yang rumit.

Satu eksperimen + baseline sudah memenuhi komponen penilaian.

---

## 17. Cara membaca hasil dan ambang keputusan

### 17.1 Naive Bayes

| Hasil | Arti | Tindakan |
|---|---|---|
| < 42,6% | Lebih buruk dari tebakan mayoritas | Periksa label, fitur, pipeline |
| ≈ 42,6% | Tidak ada sinyal | Coba model lain, laporkan |
| 43–60% | Sinyal lemah | Periksa per kelas |
| 60–75% | Wajar | Laporkan macro-F1 |
| > 75% | Bagus | Cek kebocoran/duplikat |
| Macro-F1 < 0,3 | Kelas minoritas buruk | Laporkan, coba bobot kelas |
| Macro-F1 0,4–0,6 | Moderat | Cukup untuk laporan |
| Macro-F1 > 0,6 | Baik | Cek konsistensi |

### 17.2 AFT

| Hasil | Arti | Tindakan |
|---|---|---|
| C-index ≈ 0,5 | Tidak lebih baik dari acak | Laporkan jujur, fokus deskriptif |
| 0,51–0,55 | Sangat lemah | Cek fitur/censor |
| 0,55–0,65 | Moderat | Cukup, jelaskan keterbatasan |
| 0,65–0,75 | Baik | Cek stabilitas CV |
| > 0,75 | Mencurigakan | Cek kebocoran |
| Semua prediksi sama | Fitur tidak informatif | Bandingkan baseline |
| RMSE/MAE > baseline | Model tidak berguna | Laporkan apa adanya |

### 17.3 Aturan pelaporan

- Selalu tulis **n** dan jumlah censored.
- Selalu tulis **baseline**.
- Jangan menulis "akurat" untuk isu yang belum selesai.
- Jangan menghapus hasil yang jelek.
- Jelaskan **kenapa** hasilnya demikian, bukan hanya angkanya.

---
