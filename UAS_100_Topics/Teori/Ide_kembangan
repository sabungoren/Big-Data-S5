# Langkah Setelah Tahap Pengumpulan dan Pembentukan Dataset

Dua skrip yang kamu punya sekarang baru memenuhi poin **"Pengumpulan data"** di panduan, dan itu sebagian besar dikerjakan dengan Python biasa (pandas). Panduan menilai proyek ini dari **HDFS → Spark → MLlib → evaluasi → artikel**, jadi bagian terbesar justru ada di depan.

## 1. Posisimu Sekarang terhadap Panduan

| Tahap di panduan | Status | Yang masih harus dilakukan |
|---|---|---|
| 1. Pengumpulan data | Selesai | Dokumentasikan metode, sumber, dan keterbatasan (lihat langkah 7) |
| 2. Penyimpanan ke HDFS | Belum | Unggah `raw_data/*.json` ke HDFS dan buktikan |
| 3. Pengolahan dengan Spark | Sebagian (masih pandas) | Pindahkan logika skrip 2 ke PySpark yang membaca dari HDFS |
| 4. Minimal 3 analisis Spark SQL/DataFrame | Belum | Buat 3–4 analisis |
| 5. Satu algoritma MLlib | Belum | Regresi dan klasifikasi di atas fitur 3 hari |
| 6. Evaluasi dan eksperimen | Belum | Metrik, baseline, eksperimen skala data |
| 7. Draf artikel, presentasi, kontribusi | Belum | Tulis sesuai struktur panduan |

## 2. Langkah 1: Simpan ke HDFS dan Buktikan

Panduan meminta direktori di HDFS, dataset mentah terunggah, dan bukti berupa tangkapan layar perintah dan kode pembacaan.

```bash
hdfs dfs -mkdir -p /user/<nama>/isu_publik/raw
hdfs dfs -put raw_data/*.json /user/<nama>/isu_publik/raw/
hdfs dfs -ls /user/<nama>/isu_publik/raw
hdfs dfs -du -h /user/<nama>/isu_publik/raw
```

Tangkap layar keempat perintah itu. Unggah juga `crawl_audit.csv`, dan simpan `daily_timeseries.csv` serta `ml_dataset.csv` di folder lain (misalnya `.../processed`).

## 3. Langkah 2: Pindahkan Reprocessing ke Spark

Ini langkah yang paling terkait dengan perananmu. Skrip 2 sekarang memakai pandas, sedangkan panduan meminta **membaca dari HDFS dan membersihkan data dengan Spark**.

```python
df = (spark.read.option("multiLine", "true")
      .json("hdfs:///user/<nama>/isu_publik/raw/*.json"))
df.printSchema(); print(df.count())
```

File raw berupa **daftar JSON**, jadi `multiLine` wajib. Untuk bagian Spark yang dinilai, kerjakan:
- Periksa struktur, tipe data, dan jumlah baris (target: 107.206).
- Tangani data kosong, duplikat (`topic + url`), dan tanggal tidak valid.
- Pecah `metrics` menjadi `views`, `likes`, `comments`.
- Bentuk volume harian per topik dengan `groupBy`.
- Ulangi perhitungan target dan fitur di PySpark. Cek hasilnya dengan `ml_dataset.csv` dari pandas supaya terbukti sama.

## 4. Langkah 3: Tiga Analisis Spark SQL/DataFrame (Syarat Minimal)

Contoh yang cocok dengan datamu:
1. **Volume berita per tema per bulan**, untuk melihat kapan tiap tema paling ramai.
2. **Media dan channel dominan per tema** (`source_domain`), untuk menjelaskan sisi "jumlah media yang meliput".
3. **Distribusi `days_to_half` dan `days_to_threshold` per tema** (rata-rata, median, persentil).
4. **Rata-rata nada (`tone`) per tema**, atau perbandingan respons YouTube antar tema.

## 5. Langkah 4: Rancang Machine Learning dengan Jujur terhadap Data

Dari hasil `ml_dataset.csv` yang sudah kita bedah, ada beberapa hal yang menentukan desain.

**a. Dua tugas, sesuai tujuan yang disetujui dosen**

| Tugas | Target | Algoritma MLlib yang masuk akal | Metrik (sesuai panduan) |
|---|---|---|---|
| Regresi | `days_to_half` (terisi untuk 86 isu) atau `days_to_threshold` (59 isu yang sudah reda) | Random Forest Regressor, GBT Regressor, atau Linear Regression | RMSE, MAE, R² |
| Klasifikasi | Isu persisten vs cepat padam | Random Forest, Decision Tree, atau Logistic Regression | Accuracy, precision, recall, F1 |

Panduan membolehkan algoritma selain yang disarankan, selama sesuai data.

**b. Definisikan "persisten" secara eksplisit.** Contoh: ambang median umur isu (±6 hari) supaya kelas seimbang. Isu censored yang sudah teramati ≥ ambang dapat dimasukkan sebagai persisten. Yang hanya punya ≤7 hari pengamatan sebaiknya dikeluarkan karena statusnya belum jelas. Tuliskan aturan ini di artikel.

**c. Bersihkan fitur dan hindari kebocoran**
- Buang `yt_comment_vol_3d` (nol di seluruh 98 isu).
- **Jangan pakai** `total_news_volume`, `peak_value_smoothed`, `peak_date`, dan `k_decay` sebagai fitur, karena semuanya berasal dari sisi target.
- Pertimbangkan penanda sederhana seperti "ada video di 3 hari pertama (ya/tidak)", karena angka views dan likes 89% nol.
- `left_censored` (25 isu) bisa dijadikan fitur, atau dibuat analisis sensitivitas tanpa isu tersebut.

**d. Perhitungkan ukuran data.** Tabel ML hanya **98 baris**, jauh lebih kecil dari 107.206 baris mentah. Panduan memperbolehkan dataset kecil asal keterbatasannya dijelaskan. Karena itu:
- Gunakan `CrossValidator` (misalnya 5 lipatan) dengan `seed` tetap, dan laporkan rata-rata dan simpangan.
- Selalu bandingkan dengan **baseline**: menebak rata-rata atau median untuk regresi, dan kelas mayoritas untuk klasifikasi.
- Pertimbangkan memperbanyak sampel dengan jendela geser dari `daily_timeseries.csv` (±18.300 baris topik-hari). Ini perubahan metode, jadi konsultasikan dulu dengan dosen.

**e. Siapkan diri untuk hasil yang lemah.** Uji awal korelasi fitur 3 hari dengan umur isu hanya sekitar 0,2–0,3, dan median hanya 2 berita di 3 hari awal. Kalau model nanti hanya sedikit lebih baik dari baseline, itu temuan yang sah. Panduan menekankan *"jelaskan makna hasil dan keterbatasannya, bukan hanya melaporkan angka"*. Hindari membingkai hasil sebagai "akurat" bila datanya tidak mendukung.

## 6. Langkah 5: Eksperimen dan Evaluasi

Komponen ini bernilai 20% dan artikel mensyaratkan "eksperimen skala data". Beberapa skenario yang bisa kamu jalankan:
1. **Skala data:** waktu pemrosesan Spark pada 25%, 50%, dan 100% data mentah, atau dengan jumlah partisi berbeda. Boleh dibandingkan juga dengan waktu pandas.
2. **Ablasi sumber (menguji sifat "Hybrid"):** fitur hanya berita vs berita + YouTube. Ini langsung menjawab tujuan ketiga proyekmu.
3. **Jendela fitur:** 3 hari sejak berita pertama (yang sekarang) vs 3 hari dari awal lonjakan. Ini menguji apakah "3 hari pertama" yang sekarang benar-benar menangkap awal isu.
4. **Dengan dan tanpa isu `left_censored`.**

Catat versi Spark, `seed`, dan konfigurasi agar eksperimen bisa diulang. Panduan menilai keterulangan.

## 7. Langkah 6: Dokumentasi Data (Syarat Dataset 10%)

Panduan mensyaratkan sumber dan lisensi dicantumkan, jumlah dan kualitas data dilaporkan, serta metode pengumpulan dijelaskan, dengan kepatuhan pada ketentuan layanan dan batas akses. Siapkan:
- Daftar sumber (Google News RSS, Bing News RSS, portal Detik/Kompas/Antara, YouTube) beserta cara pengambilannya, jeda antar-request, dan fakta bahwa tidak ada autentikasi yang dilewati.
- Periksa ketentuan layanan tiap sumber dan tuliskan apa adanya, termasuk bahwa data diambil lewat scraping, bukan API resmi.
- Laporan kualitas: 107.206 baris, 91 topik OK dan 9 LOW_DATA, **98 isu** di tabel ML, 39 isu tersensor. Jelaskan selisih 100 topik vs 98 isu, yaitu topik tanpa berita dilewati oleh skrip 2.

## 8. Langkah 7: Luaran dan Penilaian

| Luaran (panduan) | Bobot | Catatan |
|---|---|---|
| Implementasi HDFS dan Spark | 20% | Tangkapan layar HDFS, kode baca dari HDFS, pembersihan, 3 analisis |
| Implementasi Spark MLlib | 20% | Fitur, label, split/CV, model, prediksi, evaluasi |
| Eksperimen, evaluasi, analisis | 20% | Langkah 5 di atas |
| Draf artikel (Bahasa Indonesia) | 15% | Judul, abstrak, pendahuluan, metode, hasil dan pembahasan, kesimpulan, pustaka |
| Presentasi, demo, pemahaman individu | 15% | Tiap anggota harus bisa menjelaskan seluruh proyek, bukan hanya bagiannya |
| Pemilihan dataset | 10% | Langkah 6 |

Satu lagi luaran wajib: **pembagian kontribusi anggota**. Tulis perananmu dengan konkret: skrip scraping, audit kualitas, dan reprocessing ke Spark. MongoDB bersifat opsional. Kalau waktunya ada, simpan `ml_dataset` atau hasil prediksi dan tunjukkan satu operasi tulis dan satu operasi baca.

## Urutan Prioritas yang Disarankan

1. HDFS dan tangkapan layarnya.
2. Port skrip 2 ke PySpark dan validasi hasilnya.
3. Tiga analisis Spark SQL.
4. Model baseline, lalu MLlib, lalu cross-validation.
5. Eksperimen (skala data dan ablasi sumber).
6. Draf artikel, dimulai dari bagian Metode dan Dataset, karena itu yang paling kamu kuasai.
7. Rapikan demo dan latihan presentasi.

Kalau mau, saya bisa langsung menuliskan **kode PySpark** untuk langkah 2–3 (baca dari HDFS, pembersihan, volume harian, dan tiga analisis), atau **kerangka bagian Metode dan Dataset** untuk draf artikelmu.