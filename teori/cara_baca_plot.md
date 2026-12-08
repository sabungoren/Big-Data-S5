Keempat grafik di folder `assets/` tersebut berfungsi untuk memvalidasi kualitas dataset sekaligus menunjukkan pola umur atensi isu di Indonesia sebelum masuk ke tahap pemodelan *Machine Learning*.

### 1. Grafik Komposisi Data per Tema (`row_composition_per_tema.png`)

Grafik batang bertumpuk (*stacked bar chart*) ini menunjukkan seberapa banyak data yang terkumpul dan dari mana asalnya pada tiap kategori isu:

* **Sumbu X & Y:** Sumbu mendatar menunjukkan 5 tema isu, sedangkan sumbu tegak menunjukkan total jumlah baris data (berita + video + komentar).
* **Arti Warna:** Biru adalah jumlah artikel berita (`news_volume`), garis tipis oranye adalah jumlah video YouTube (`video_volume`), dan hijau adalah jumlah komentar netizen (`comment_volume`).
* **Cara Membaca & Insight:** Tema **Hiburan** menyumbang volume terbesar (>42.000 baris) disusul **Ekonomi** (>26.000 baris), sedangkan **Teknologi** paling sedikit (~6.200 baris) karena liputan media arus utama untuk isu teknologi cenderung lebih spesifik. Di semua tema, proporsi komentar YouTube (hijau) selalu hadir mendampingi berita (biru), membuktikan dataset berhasil menggabungkan agenda media dan reaksi warganet.



---

### 2. Grafik Proporsi Isu Belum Meluruh (`censored_share_per_tema.png`)

Grafik ini memakai definisi ambang 10%, jadi statusnya disebut **`censored_threshold`**: hingga batas akhir pengamatan (30 November 2026), intensitas pemberitaan isu tersebut **belum turun di bawah 10% dari puncaknya**—artinya isunya masih terus dibahas atau baru meledak di akhir periode. Ini berbeda dari **`censored_half`** (belum turun di bawah 50% puncak), yang jumlahnya lebih sedikit (12 isu vs 39 isu).

* **Sumbu X & Y:** Sumbu mendatar adalah tema isu, sedangkan sumbu tegak (`0.0` sampai `1.0`) adalah persentase topik yang berstatus `censored_threshold` (`0.70` = 70%).
* **Cara Membaca & Insight:** **Ekonomi (~70%)** dan **Teknologi (~53%)** memiliki batang tertinggi, menandakan banyak isu di dua bidang ini bersifat jangka panjang dan terus bergulir (seperti harga emas, kurs rupiah, atau regulasi digital). Sebaliknya, **Politik (~10%)** paling rendah karena isu politik di Indonesia cenderung meledak singkat lalu cepat digantikan isu baru.



---

### 3. Histogram Sebaran Umur Isu (`days_to_threshold_hist_per_tema.png`)

Grafik ini membagi distribusi lama waktu peluruhan khusus untuk isu-isu yang sudah selesai (*uncensored*, total `n = 59` isu dari gabungan kelima subplot):

* **Sumbu X & Y:** Sumbu mendatar (`days_to_threshold`) adalah jumlah hari yang dibutuhkan isu sejak titik puncak hingga mereda di bawah 10% puncak; sumbu tegak adalah jumlah topiknya.
* **Cara Membaca & Insight:** Hampir semua grafik condong ke kiri (*right-skewed*), artinya **mayoritas isu publik di Indonesia sebenarnya berumur pendek (padam dalam 3–7 hari setelah puncak)**, sementara hanya segelintir isu yang membentuk ekor panjang ke kanan hingga 20–40 hari. Pada tema **Ekonomi**, jumlah sampelnya hanya `n=6` karena 70% topiknya masih aktif (*censored*) sehingga belum dihitung selesai.



---

### 4. Boxplot Perbandingan Umur Isu Antar-Tema (`lifespan_boxplot_per_tema.png`)

Grafik ini merangkum statistik ketahanan umur isu secara berdampingan agar mudah dibandingkan antar-kategori (di sini isu *censored* tetap diikutsertakan sebagai batas bawah durasi pengamatan):

* **Elemen Kotak & Garis:** Kotak putih menyimpan **50% isu kelas menengah** (kuartil 1 sampai kuartil 3). **Garis oranye** di dalam kotak adalah **median** (nilai tengah), sedangkan **segitiga hijau** adalah **rata-rata (*mean*)**. Garis tegak (*whisker*) menunjukkan rentang variasi normal.
* **Titik Lingkaran Kosong (*Outlier*):** Mewakili isu-isu anomali yang viral luar biasa lama dibandingkan tema sejenis—misalnya satu isu **Hiburan** yang bertahan ~74 hari, **Ekonomi** ~58 hari, dan **Politik** ~44 hari.
* **Cara Membaca & Insight:** Posisi **segitiga hijau (rata-rata) yang selalu berada di atas garis oranye (median)** di kelima tema membuktikan bahwa rata-rata umur isu selalu ditarik naik oleh segelintir kasus viral ekstrem. Secara keseluruhan, **Ekonomi** memiliki kotak dan median tertinggi (~9–10 hari), menegaskan bahwa isu ekonomi paling awet menyita perhatian publik dibandingkan **Teknologi** yang mediannya hanya ~3 hari.



Saat presentasi nanti, kamu cukup menceritakan alur keempat grafik ini secara berurutan: mulai dari total & sumber datanya (*grafik 1*), seberapa banyak isu yang belum padam (*grafik 2*), berapa hari rata-rata isu bertahan (*grafik 3*), hingga perbandingan ketahanan dan *outlier* antar-tema (*grafik 4*).