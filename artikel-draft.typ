#set page(
  paper: "a4",
  margin: (x: 2.4cm, y: 2.3cm),
  numbering: "1",
)
#set text(lang: "id", size: 10.5pt)
#set heading(numbering: "1.1")
#set par(justify: true, leading: 0.78em)
#set table(stroke: 0.4pt + luma(170), inset: 4.5pt)
#show table: set text(size: 9pt)
#set figure(supplement: [Gambar], gap: 0.6em)
#show figure.caption: set text(size: 9pt)
#show heading.where(level: 1): set text(size: 14pt)

#align(center)[
  #text(size: 16pt, weight: "bold")[
    Siklus Hidup Isu Publik Indonesia: Peluruhan Atensi dan Peluang
    Bertahan Setelah Puncak
  ]
  #v(7pt)
  #text(size: 10pt)[Kelompok 2 · Program Studi S1 Informatika]
  #linebreak()
  #text(size: 10pt)[Fakultas Teknik, Universitas Negeri Surabaya]
  #v(5pt)
  #text(size: 9pt, style: "italic")[
    Draf struktur artikel · 8 Desember 2026
  ]
]

#v(10pt)
#block(
  stroke: (top: 0.6pt + luma(150), bottom: 0.6pt + luma(150)),
  inset: (y: 8pt),
)[
  *Abstrak.* Atensi publik terhadap sebuah isu tidak bertahan selamanya: ada
  isu yang hilang dalam hitungan hari, ada yang bergulir berbulan-bulan.
  Penelitian ini mengukur siklus hidup isu publik Indonesia dari 107.206
  record berita dan YouTube untuk 98 isu dalam lima tema sepanjang
  Juni--November 2026. Data disimpan di HDFS dan diolah dengan Apache Spark; empat
  analisis Spark SQL dipakai untuk memetakan pola volume, sumber, umur, dan
  tone. Umur isu didefinisikan sebagai peristiwa setelah puncak: turun di
  bawah 50% puncak (`days_to_half`) dan turun di bawah 10% puncak selama dua
  hari berturut-turut (`days_to_threshold`). Dengan Accelerated Failure Time
  di Spark MLlib dan validasi lima lipatan, model mencapai C-index 0,704
  untuk mengurutkan isu, tetapi RMSE/MAE belum mengalahkan baseline median.
  Model untuk akhir siklus (threshold) tidak berhasil (C-index 0,537).
  Conditional survival menunjukkan peluang bertahan turun paling tajam tepat
  setelah puncak. Kesimpulannya, sinyal tiga hari pertama cukup untuk
  memeringkat isu, belum untuk meramalkan tanggal selesainya.

  #v(3pt)
  *Kata kunci:* atensi isu · survival analysis · AFT · HDFS · Spark
]

#v(2pt)
#block(
  stroke: (left: 2pt + luma(150)),
  inset: (left: 10pt, y: 2pt),
)[
  #text(size: 9pt, style: "italic")[
    Catatan: ini draf *struktur* artikel, bukan versi final. Angka mengikuti
    run 8 Desember 2026; bagian yang perlu dilengkapi ditandai dengan
    kurung siku.
  ]
]

= Pendahuluan

== Latar belakang

Isu publik bergerak dalam gelombang: muncul, memuncak, lalu mereda. Bagi
redaksi, gelombang ini menentukan kapan sebuah isu masih layak diliput dan
kapan sumber daya sebaiknya dipindahkan ke isu lain. Bagi publik, pola yang
sama membantu membedakan isu yang benar-benar penting dari isu yang hanya
ramai sesaat. Namun “ramai” dan “mereda” jarang diukur; keduanya lebih sering
dinilai dari kesan.

Data digital memungkinkan pengukuran itu. Jumlah berita harian, jumlah media
yang meliput, dan interaksi di YouTube membentuk deret waktu atensi yang bisa
dianalisis. Persoalannya, atensi tidak berhenti secara seragam: sebagian isu
selesai diamati, sebagian lain masih berjalan saat jendela pengamatan
berakhir. Regresi biasa tidak cocok untuk kondisi ini karena isu yang belum
selesai bukan data hilang, melainkan informasi bahwa umurnya *minimal*
sepanjang pengamatan.

Penelitian ini memakai analisis survival untuk menjawab dua hal: seberapa
cepat atensi isu meluruh setelah puncak, dan apakah sinyal tiga hari pertama
sudah cukup untuk memperkirakan hal itu. Fokusnya bukan mengejar akurasi
setinggi mungkin, tetapi memastikan bahwa definisi umur, penanganan data
belum selesai, dan evaluasi model dapat dipertanggungjawabkan.

== Rumusan masalah

+ Seperti apa pola volume, sumber, umur, dan tone isu publik Indonesia pada
  Juni--November 2026?
+ Berapa lama atensi isu bertahan setelah puncak, dan apakah fitur tiga hari
  pertama dapat memberi petunjuk?

== Tujuan dan kontribusi

Penelitian ini bertujuan (1) membangun pipeline HDFS--Spark yang mengubah
data mentah hasil crawling menjadi tabel analisis yang dapat diperiksa ulang,
(2) mendefinisikan umur isu sebagai peristiwa yang terukur, bukan selisih
tanggal yang arbitrer, dan (3) mengevaluasi model survival beserta
batasannya secara jujur. Kontribusi praktisnya adalah kerangka untuk
memeringkat isu yang cenderung bertahan lama, serta gambaran peluang
bertahannya setelah puncak.

== Batasan ruang lingkup

Lima tema (Politik, Ekonomi, Hiburan, Bencana, Teknologi), 100 topik yang
dipilih manual, dan rentang enam bulan. Data berita mencerminkan agenda
redaksi, bukan seluruh opini publik; YouTube hanya pelengkap. Batasan yang
muncul dari metode dibahas di Bagian 3.7.

= Metode penelitian

== Sumber dan pengumpulan data

Data dikumpulkan dengan scraping, bukan API resmi: Google News RSS dan Bing
News RSS sebagai sumber utama berita, portal berita sebagai pelengkap, serta
YouTube melalui pustaka `scrapetube` dan `youtube-comment-downloader`.
Pengambilan dilakukan dengan jeda antar-permintaan dan tanpa melewati
autentikasi. GDELT dipertimbangkan, tetapi arsipnya hanya mencakup sekitar
tiga bulan dan irisannya dengan rentang penelitian kosong, sehingga tidak
dipakai.

Dari 100 topik, 99 memiliki berkas JSON; dua topik tidak menghasilkan berita
(`Polemik_Tapera` berisi array kosong, `Kakek_Kerupuk` tidak memiliki berkas)
sehingga tabel pemodelan berisi 98 isu. Audit kualitas menandai 91 topik
`OK` dan 9 `LOW_DATA` (total record < 25 atau hari aktif < 4). Topik
`LOW_DATA` tidak dibuang otomatis, tetapi keterbatasannya dilaporkan.

== Arsitektur HDFS--Spark

```text
  raw_data/*.json
        │  docker cp
        ▼
  HDFS /uas/kelompok2/isu_publik/raw
        │  Spark: reprocess.py
        ▼
  processed/raw_clean  →  daily  →  ml
        │  Spark SQL: analisis.py
        ▼
  output/analisis_*  →  CSV  →  plot
        │  Spark MLlib: aft.py
        ▼
  output/aft_*  →  CSV  →  plot
```

Seluruh pengolahan berjalan di klaster Spark lokal berbasis Docker (namenode,
datanode, spark-master, spark-worker). Data mentah disimpan di HDFS agar
setiap tahap memiliki input dan output yang tetap; hasil antara ditulis
sebagai Parquet, sedangkan hasil analisis dan pemodelan diambil sebagai CSV
untuk diperiksa dan divisualisasikan di luar klaster.

== Pembersihan dan agregasi

Pembersihan melakukan lima hal utama: membaca JSON multi-baris, memfilter
tanggal 1 Juni--30 November 2026, mengisi `kind` yang kosong sebagai `news`,
memecah `metrics` menjadi kolom views/likes/comments, dan membuang duplikat
`(topic, url)`. Hasilnya 107.206 baris bersih.

Dari data bersih dibentuk tabel harian: 98 topik × 183 hari = 17.934 baris,
termasuk hari tanpa record. Hari kosong diisi nol untuk volume, sedangkan
`mean_tone` dibiarkan kosong karena tidak ada teks yang bisa dinilai. Tabel
inilah yang dipakai untuk membentuk fitur dan target.

== Definisi umur isu

Umur diukur dari *puncak*, bukan dari berita pertama. Volume harian
dihaluskan dengan rata-rata bergerak tiga hari, puncak global dicari, lalu
jendela aktif dibentuk dari tujuh hari sebelum puncak sampai 30 November;
puncak dihitung ulang di dalam jendela itu. Dua peristiwa kemudian
didefinisikan:

#table(
  columns: (auto, 1fr, auto, auto),
  align: (left, left, center, center),
  [Target], [Peristiwa], [Teramati], [Censored],
  [`days_to_half`], [volume turun di bawah 50% puncak], [86], [12],
  [`days_to_threshold`], [volume 2 hari berturut-turut di bawah 10% puncak], [59], [39],
)

Alasannya, `first_seen_date` bukan awal isu: 86 dari 98 isu pertama terlihat
di bulan Juni, sementara puncaknya tersebar September--November, dan 25 isu
berstatus `left_censored` (sudah ada sejak hari pertama pengamatan). Median
jarak first seen ke puncak sekitar 119 hari, yang lebih mencerminkan awal
crawling daripada umur isu. Karena itu total umur sejak first seen tidak
dipakai sebagai target.

Censoring menempel pada peristiwa, bukan pada isu: satu isu bisa sudah
melewati 50% tetapi belum melewati 10%. Ada 27 isu dengan `days_to_half`
terisi tetapi `days_to_threshold` kosong, sehingga memakai flag threshold
untuk model half akan salah. Aturannya: satu model, satu target, satu flag.
Untuk isu yang belum mencapai peristiwa, durasi diisi lama pengamatan setelah
puncak dan `censor = 0`; enam isu dengan durasi nol diganti 0,5 hari karena
AFT mensyaratkan durasi positif. Isu censored tidak dibuang karena isu
panjang justru lebih mungkin censored.

== Fitur dan model

Kandidat fitur berasal dari tiga hari pertama dan hanya yang tersedia sebelum
puncak. Setelah uji stabilitas lima lipatan, empat fitur dipakai:
`news_vol_3d` dan `unique_domains_3d` (keduanya `log1p`), `mean_tone_3d`, dan
`yt_likes_3d` (`log1p`). Model dengan 11 fitur dan dummy tema tidak stabil
(prediksi mencapai 1e93 pada beberapa lipatan); dummy tema juga menurunkan
C-index dari 0,704 ke 0,606. Fitur turunan puncak dan target (`peak_date`,
`peak_value_smoothed`, `total_news_volume`, `peak_in_first_3d`,
`days_observed_after_peak`) dilarang karena membocorkan jawaban.

Model yang dipakai adalah Accelerated Failure Time (AFT) di Spark MLlib
dengan distribusi Weibull. AFT memodelkan log waktu bertahan sebagai fungsi
linear dari fitur ditambah galat; bentuk ini dipilih karena lebih mudah
dijelaskan daripada proportional hazards dan tersedia langsung di MLlib.

== Rancangan evaluasi

Satu baris data adalah satu isu, sehingga pembagian lima lipatan
(`randomSplit` dengan `seed=42`) tidak menempatkan isu yang sama di data
latih dan uji. Metrik dihitung dari prediksi out-of-fold: setiap isu
diprediksi oleh model yang tidak melihatnya. Evaluasi memakai C-index untuk
kemampuan mengurutkan, serta RMSE/MAE untuk error pada isu yang peristiwanya
teramati. Pembandingnya adalah prediksi konstan sebesar median Kaplan--Meier,
yaitu baseline yang tidak belajar apa pun.

Karena jumlah event terbatas, C-index dilaporkan bersama jumlah pasangan yang
bisa dibandingkan, dan RMSE/MAE selalu disandingkan dengan baseline. Untuk
membaca hasil secara lebih operasional, kurva Kaplan--Meier juga diubah
menjadi *conditional survival*: peluang isu masih aktif $k$ hari lagi,
diberikan ia sudah aktif $t$ hari setelah puncak.

== Bukti implementasi

#figure(
  image("assets/03-upload.png", width: 95%),
  caption: [Data mentah diunggah ke HDFS dan diverifikasi dengan `dfs -ls`,
  `dfs -du`, dan `dfs -count`.],
)

#figure(
  image("assets/08-aft.png", width: 95%),
  caption: [Eksekusi AFT di Spark MLlib: lima lipatan, metrik out-of-fold,
  dan penulisan hasil ke HDFS.],
)

= Hasil dan pembahasan

== Karakteristik dataset

#table(
  columns: (auto, auto, auto, auto, auto),
  align: (left, right, right, right, right),
  [Tema], [Berita], [Video], [Komentar], [Total],
  [Hiburan], [32.551], [249], [10.160], [42.960],
  [Ekonomi], [20.729], [232], [5.437], [26.398],
  [Politik], [9.996], [210], [8.105], [18.311],
  [Bencana], [9.597], [211], [3.511], [13.319],
  [Teknologi], [3.581], [128], [2.509], [6.218],
  [*Total*], [*76.454*], [*1.030*], [*29.722*], [*107.206*],
)

Komposisi data tidak seimbang: Hiburan mencakup hampir 40% record, sedangkan
Teknologi hanya sekitar 6%. Ketidakseimbangan ini memengaruhi analisis
deskriptif dan perlu diingat saat membandingkan tema. YouTube jauh lebih
jarang daripada berita: hanya 11 dari 98 isu memiliki video dalam tiga hari
pertama, dan komentar pada periode itu selalu nol sehingga tidak memberi
sinyal.

#figure(
  image("assets/plot-analisis-1-volume.png", width: 100%),
  caption: [Volume berita per tema per bulan. Puncak tiap tema tidak terjadi
  pada bulan yang sama.],
)

== Pola atensi, sumber, dan tone

Analisis volume menunjukkan bahwa tema-tema tidak ramai bersamaan: Hiburan
mendominasi hampir sepanjang periode, sementara Bencana dan Politik memuncak
pada bulan tertentu. Analisis sumber menunjukkan konsentrasi yang berbeda
antar tema, sehingga pembacaan volume perlu disandingkan dengan siapa yang
meliput. Analisis tone menunjukkan bahwa mayoritas record bernilai 0 karena
leksikon tidak menemukan kata positif atau negatif; angka itu bukan bukti
pemberitaan netral. Karena itu rata-rata tone dilaporkan bersama persentase
record yang benar-benar memiliki skor.

== Umur isu dan censoring

Median `days_to_half` hanya 2--3 hari di semua tema, dengan 86 peristiwa
teramati dan 12 censored. Sebaliknya, `days_to_threshold` jauh lebih lebar:
median 5 hari, ekor sampai 44 hari, tetapi hanya 59 peristiwa teramati karena
39 isu censored. Berdasarkan ambang 10%, isu Ekonomi paling sering belum
selesai (sekitar 70%), sedangkan Politik paling cepat digantikan (sekitar
10%). Perbedaan ini masuk akal: isu ekonomi bergulir lebih lama, sedangkan
isu politik cepat tergantikan oleh agenda berikutnya.

Namun ambang 10% sangat sensitif saat volume kecil. Puncak median hanya
sekitar 13 berita, sehingga 10% berarti sekitar 1,3 berita; satu hari dengan
dua berita dapat menggagalkan syarat “dua hari berturut-turut”, dan isu
dianggap belum selesai karena derau, bukan karena masih ramai.

== Kinerja model half

#table(
  columns: (auto, auto, auto),
  align: (left, right, right),
  [Ukuran], [AFT], [Baseline median 3],
  [C-index], [*0,704* (3.515 pasangan)], [0,500],
  [RMSE mean], [2,751], [1,905],
  [MAE mean], [1,566], [1,000],
  [RMSE median], [2,427], [1,905],
  [MAE median], [1,276], [1,000],
)

C-index 0,704 berarti model benar mengurutkan sekitar 70 dari 100 pasangan isu
yang bisa dibandingkan, jauh di atas 0,50. Tetapi RMSE/MAE masih di atas
baseline. Penyebabnya struktural: target `days_to_half` menumpuk di 2--3 hari
(67 dari 86 isu), sehingga menebak konstanta 3 hari sulit dikalahkan. Dengan
kata lain, model berguna untuk *memeringkat*, belum untuk *menebak angka
hari*.

Arah koefisien konsisten dengan pembacaan itu (fitur numerik distandarkan):

#table(
  columns: (auto, auto, auto, 1fr),
  align: (left, right, right, left),
  [Fitur], [Koefisien], [`exp(β)`], [Tafsir],
  [`log_news`], [−0,044], [0,956], [lebih banyak berita awal → sedikit lebih cepat],
  [`log_domains`], [+0,184], [1,202], [peliputan lebih luas → bertahan lebih lama],
  [`mean_tone_3d`], [+0,048], [1,049], [nada lebih positif → sedikit lebih lama],
  [`log_likes`], [+0,183], [1,201], [interaksi awal tinggi → bertahan lebih lama],
)

Nilai `exp(β)` dekat 1, jadi efek tiap fitur kecil. Ini selaras dengan sinyal
yang tipis: tema hanya menjelaskan sekitar 4,6% variasi umur, korelasi fitur
tiga hari dengan target hanya 0,00--0,05, dan median `news_vol_3d` hanya 2.
Model yang moderat adalah hasil yang jujur, bukan kegagalan yang disembunyikan.

#figure(
  image("assets/plot-aft-km.png", width: 100%),
  caption: [Kurva Kaplan--Meier per tema untuk `days_to_half`. Median KM:
  Politik 2 hari; tema lain 3 hari.],
)

== Peluang bertahan setelah puncak

Kurva KM dapat dibaca sebagai pertanyaan bersyarat: jika isu sudah aktif $t$
hari setelah puncak, berapa peluang ia masih aktif $k$ hari lagi? Nilainya
`S(t+k) / S(t)`, dihitung dari KM yang sama tanpa model baru.

#table(
  columns: (auto, auto, auto, auto),
  align: (left, center, center, center),
  [Aktif sejak puncak], [n tersisa], [Peluang +1 hari], [Peluang +2 hari],
  [puncak (t=0)], [98], [95,7%], [64,9%],
  [1 hari], [87], [67,8%], [25,4%],
  [2 hari], [56], [37,5%], [18,8%],
  [3 hari], [20], [50,0%], [30,0%],
)

Peluang bertahan turun paling tajam tepat setelah puncak. Dari 87 isu yang
masih aktif sehari setelah puncak, hanya 67,8% yang masih aktif sehari
berikutnya, dan hanya 25,4% yang bertahan dua hari lagi. Baris tiga hari
hanya menyisakan 20 isu, dan setelah hari keempat at-risk tinggal 10 atau
kurang, sehingga angka di ekor tidak boleh ditafsirkan jauh.

#figure(
  image("assets/plot-aft-conditional.png", width: 100%),
  caption: [Conditional survival: peluang masih aktif $k$ hari lagi untuk
  empat titik awal setelah puncak.],
)

== Validasi prediksi dan eksperimen threshold

#figure(
  image("assets/plot-aft-prediksi.png", width: 100%),
  caption: [Prediksi median AFT versus durasi aktual, dengan panel zoom dan
  panel semua data.],
)

Plot prediksi memperlihatkan pola yang sama dengan metrik: titik-titik
menggumpal di sekitar 2--3 hari, dan isu ekor panjang diprediksi terlalu
pendek. Contoh paling jelas adalah `Nintendo_Switch`: teramati 24 hari tanpa
turun 50%, tetapi diprediksi sekitar 5,4 hari. Model menangkap kecenderungan
umum, bukan durasi ekstrem.

Karena 50% puncak baru titik tengah, diuji juga target yang lebih dekat ke
“selesai”, yaitu `days_to_threshold`:

#table(
  columns: (auto, auto, auto, auto, auto),
  align: (left, right, right, right, right),
  [Target], [Event], [Censored], [C-index], [RMSE/MAE median],
  [half], [86], [12], [0,704], [2,43 / 1,28],
  [threshold], [59], [39], [0,537], [15,13 / 9,42],
)

Dengan baseline konstan 5 hari, RMSE/MAE threshold adalah 9,74/5,42. Artinya
model threshold bukan hanya mendekati acak (C-index 0,537), tetapi juga kalah
dari tebakan sederhana. Penyebab utamanya 39 censored, ekor panjang, dan
ambang 10% yang sensitif pada volume kecil. Hasil ini dilaporkan sebagai
eksperimen negatif: akhir siklus lebih sulit diprediksi daripada titik tengah
peluruhan.

== Diskusi dan keterbatasan

Tiga hal membatasi klaim penelitian ini. *Pertama*, umur diukur setelah
puncak, sehingga model belum menjawab isu baru yang puncaknya belum diketahui;
pada saat prediksi dibuat, puncak belum tersedia. *Kedua*, fitur tiga hari
pertama tidak sejajar waktunya dengan target yang dihitung dari puncak: 90
dari 98 isu baru mencapai puncak setelah jendela tiga hari pertama. *Ketiga*, jumlah isu hanya
98, sehingga model dengan banyak fitur tidak stabil dan lipatan tidak
stratified.

Keterbatasan lain: definisi puncak bergantung pada smoothing dan jendela,
25 isu `left_censored` dapat bias, tone berbasis leksikon banyak bernilai 0,
YouTube terlalu jarang, dan tidak ada data eksternal untuk menguji
generalisasi. Pemilihan fitur memakai lipatan yang sama dengan evaluasi,
sehingga C-index 0,704 sedikit optimistis.

= Kesimpulan

Pola atensi isu publik Indonesia pada Juni--November 2026 tidak seragam:
volume, sumber, dan umur berbeda antar tema, dan isu Ekonomi paling sering
belum selesai pada ambang 10%. Untuk pertanyaan kedua, sinyal tiga hari
pertama cukup untuk *mengurutkan* isu yang cenderung bertahan lebih lama
(C-index 0,704), tetapi belum cukup untuk menebak angka harinya; model
threshold bahkan belum mengalahkan baseline. Conditional survival melengkapi
gambaran itu dengan menunjukkan bahwa peluang bertahan turun tajam tepat
setelah puncak.

Kontribusi penelitian ini adalah pipeline HDFS--Spark yang dapat diperiksa
ulang, definisi umur yang eksplisit, dan evaluasi yang menyertakan baseline
serta hasil negatif. Keterbatasan utamanya adalah cakupan pasca-puncak dan
jumlah isu yang kecil.

Pengembangan berikutnya: (1) deteksi puncak dini agar conditional survival
bisa dipakai saat monitoring, (2) model terpisah untuk waktu menuju puncak
dengan fitur yang tersedia sebelum puncak, (3) validasi temporal
(Juni--September latih, Oktober--November uji), dan (4) penambahan data agar
estimasi ekor kurva lebih stabil. [Bagian ini dapat ditambah pembahasan
implikasi praktis bagi redaksi.]

= Daftar pustaka

#set par(hanging-indent: 1.2em)
#set text(size: 9pt)

+ Apache Hadoop. (2024). _HDFS Architecture Guide_. Apache Software
  Foundation. https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html
+ Apache Spark. (2024). _Spark SQL, DataFrames and Datasets Guide_. Apache
  Software Foundation. https://spark.apache.org/docs/3.5.6/sql-programming-guide.html
+ Apache Spark. (2024). _MLlib: Survival Regression_. Apache Software
  Foundation. https://spark.apache.org/docs/3.5.6/ml-survival-regression.html
+ Boydstun, A. E. (2013). _Making the News: Politics, the Media, and Agenda
  Setting_. University of Chicago Press.
+ Harrell, F. E., Lee, K. L., & Mark, D. B. (1996). Multivariable prognostic
  models: issues in developing models, evaluating assumptions and adequacy,
  and measuring and reducing errors. _Statistics in Medicine_, 15(4),
  361--387.
+ Kalbfleisch, J. D., & Prentice, R. L. (2002). _The Statistical Analysis of
  Failure Time Data_ (2nd ed.). Wiley.
+ Kaplan, E. L., & Meier, P. (1958). Nonparametric estimation from incomplete
  observations. _Journal of the American Statistical Association_, 53(282),
  457--481.
