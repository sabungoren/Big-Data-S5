Pesan diterima—ini perubahan arah yang sangat krusial, karena jika tetap bertahan di `pandas` dan `scikit-learn` biasa, proyekmu baru memenuhi sekitar 10% bobot penilaian, sedangkan **60% bobot utama UAS** ada pada arsitektur terdistribusi (**HDFS, PySpark, Spark MLlib, dan eksperimen skala data**).

Kabar baiknya, pekerjaan terberatmu—menarik **107.206 baris data bersih** dan merumuskan logika kurva peluruhan isu—sudah selesai 100%. Sekarang kita tinggal memindahkan "mesin pengolahnya" dari Python lokal ke ekosistem Hadoop & Spark.

### Peta Eksekusi Menuju Target Penilaian UAS

1. **Fase 1: Unggah ke HDFS & Ambil Bukti (Bobot Bagian dari 20%)**
* Karena klaster Hadoop & Spark berjalan di Docker Windows (seperti setup di `C:\bigdata\klaster-lengkap`), salin dulu folder `raw_data/`, `crawl_audit.csv`, `daily_timeseries.csv`, dan `ml_dataset.csv` ke dalam kontainer *namenode* menggunakan `docker cp`.
* Buat direktori `/user/<nama>/isu_publik/raw` dan `/user/<nama>/isu_publik/processed`, unggah seluruh file via `hdfs dfs -put`, lalu ambil tangkapan layar output `hdfs dfs -ls` dan `hdfs dfs -du -h` sebagai lampiran wajib laporan.


2. **Fase 2: Porting Skrip 2 ke PySpark + 3 Analisis Spark SQL (Bobot 20%)**
* **Baca & Bersihkan di Spark:** Wajib memakai `.option("multiLine", "true")` saat membaca `raw/*.json` dari HDFS karena format setiap file berupa *array JSON*, lalu memecah kolom bertingkat `metrics` menjadi `views`, `likes`, dan `comments`, menyaring duplikat `(topic, url)`, dan mengelompokkan volume harian (`groupBy`).
* **Validasi Paritas:** Pastikan jumlah baris mentah terbaca tepat **107.206** dan hasil agregasi harian/fitur 3 hari di PySpark cocok dengan `ml_dataset.csv` buatan Pandas.
* **Minimal 3 Kueri Spark SQL/DataFrame:** Jalankan dan simpan tabel hasil untuk (1) tren volume berita per tema per bulan, (2) top `source_domain` (media & *channel* YouTube) per tema, (3) distribusi statistik `days_to_half` dan `days_to_threshold` per tema, serta (4) rata-rata skor sentimen (`mean_tone`) antar tema.


3. **Fase 3: Pemodelan Spark MLlib & Eksperimen Terukur (Bobot 40%)**
* **Pencegahan Kebocoran Fitur (*Data Leakage*):** Buang kolom yang berasal dari fase puncak/target (`total_news_volume`, `peak_value_smoothed`, `peak_date`, `k_decay`) serta fitur yang bernilai nol di semua baris (`yt_comment_vol_3d`). Tambahkan fitur biner sederhana seperti *ada video di 3 hari pertama* karena 89% nilai *views/likes* awal bernilai nol.
* **Dua Tugas MLlib + Baseline:** Gunakan `VectorAssembler`, `StandardScaler`, dan `OneHotEncoder` dalam `Pipeline` PySpark untuk **Regresi** (`days_to_half` pada `n=86` dan `days_to_threshold` pada `n=59`) serta **Klasifikasi** (`persisten` vs `cepat padam` dengan ambang median ~6 hari), lalu bandingkan skor *5-Fold CrossValidator* melawan **model baseline** (tebakan rata-rata/median & kelas mayoritas).
* **Skenario Eksperimen (Bobot 20%):** Ukur waktu eksekusi Spark pada **25%, 50%, dan 100% data** (plus perbandingan dengan Pandas), lakukan **uji ablasi sumber** (*fitur berita saja* vs *berita + YouTube* untuk membuktikan kontribusi arsitektur Hybrid), serta uji sensitivitas dengan/tanpa isu `left_censored`.


4. **Fase 4: Dokumentasi Jujur & Pembagian Kontribusi (Bobot 40% Sisa)**
* Sajikan hasil pemodelan secara objektif di artikel: dengan 98 episode isu dan sinyal awal 3 hari yang masih minim (median 2 berita), model hanya mengungguli *baseline* secara moderat—dan dalam riset sains data, menjelaskan keterbatasan *early-warning signal* seperti ini justru bernilai tinggi.
* Cantumkan rincian teknis perananmu secara spesifik (arsitektur *hybrid scraper*, audit kualitas 107.206 data, dan migrasi *reprocessing* ke HDFS & PySpark) serta dokumentasi sumber data dan batasan aksesnya.



Untuk mulai mengeksekusi rencana ini sekarang, apakah klaster Docker Hadoop/Spark di laptopmu sudah siap dinyalakan untuk **Langkah 1 (unggah ke HDFS)**, atau kamu ingin saya susunkan dulu **kode lengkap PySpark untuk Langkah 2 & 3** (baca dari HDFS, pembersihan, perhitungan fitur/target, dan 4 analisis Spark SQL)?