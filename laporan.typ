#set page(paper: "a4", margin: 2.5cm)
#set text(lang: "id", size: 11pt)
#set heading(numbering: "1.1")
#show raw.where(block: true): set text(size: 8pt)

= Langkah
== Jalankan Docker
```sh
docker compose up -d
docker compose ps
```
#image("assets/01-running.png")

== Copy dataset ke container
```sh
docker cp raw_data namenode:/tmp/raw_data
docker cp crawl_audit.csv namenode:/tmp
```
#image("assets/02-cp.png")

== Upload ke hdfs
```sh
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
#image("assets/03-upload.png")

== Test spark baca hdfs
```sh
docker exec -it spark-master /opt/spark/bin/pyspark --master spark://spark-master:7077
```
sesudah REPL terbuka
```py
df = spark.read.option("multiLine", "true").json("hdfs://namenode:8020/uas/kelompok2/isu_publik/raw/*.json")
df.printSchema()
df.count(), df.groupBy("kind").count().collect()
```
#image("assets/04-test-spark-read.png")

== preprocessing data
berikan izin tulis (dibuat user hadoop, Spark jalan sebagai user spark)
```sh
docker exec -u hadoop namenode hdfs dfs -chmod -R 777 /uas/kelompok2/isu_publik
```

jalankan pipeline reprocess.py
```sh
docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark-apps/reprocess.py
```
#image("assets/05-reprocessing.png")
#image("assets/05-reprocessing-2.png")

== Analisis Data
siapkan temp view dari parquet HDFS (cukup sekali)
```py
for t in ("raw_clean", "ml"):
    spark.read.parquet(
        f"hdfs://namenode:8020/uas/kelompok2/isu_publik/processed/{t}"
    ).createOrReplaceTempView(t)
```
=== volume berita per tema per bulan
```py
spark.sql("""
SELECT tema,
       date_format(date, 'yyyy-MM') AS bulan,
       COUNT(*) AS berita
FROM raw_clean
WHERE kind = 'news'
GROUP BY tema, date_format(date, 'yyyy-MM')
ORDER BY tema, bulan
""").show(30, truncate=False)
```
#image("assets/06-analisis-1.png")
#image("assets/plot-analisis-1-volume.png")
=== media & channel dominan per tema
```py
spark.sql("""
WITH hitung AS (
    SELECT tema, kind, source_domain, COUNT(*) AS jumlah
    FROM raw_clean
    WHERE source_domain IS NOT NULL
    GROUP BY tema, kind, source_domain
),
ranking AS (
    SELECT *,
           row_number() OVER (
               PARTITION BY tema, kind
               ORDER BY jumlah DESC, source_domain
           ) AS rn
    FROM hitung
)
SELECT tema, kind, rn AS peringkat, source_domain, jumlah
FROM ranking
WHERE rn <= 5
ORDER BY tema, kind, rn
""").show(20, truncate=False)
```
#image("assets/06-analisis-2.png")
#image("assets/plot-analisis-2-domain.png")
=== umur isu per tema
`censored_half` = isu belum mencapai separuh puncak dalam jendela amatan;
`censored_threshold` = belum mencapai ambang puncak. Median dihitung eksak
(`PERCENTILE`, bukan `percentile_approx`).
```py
spark.sql("""
SELECT tema,
       COUNT(*)                                                  AS n_isu,
       SUM(CASE WHEN censored_half THEN 1 ELSE 0 END)            AS n_censored_half,
       ROUND(100.0 * SUM(CASE WHEN censored_half THEN 1 ELSE 0 END)
             / COUNT(*), 1)                                     AS persen_censored_half,
       SUM(CASE WHEN censored_threshold THEN 1 ELSE 0 END)       AS n_censored_threshold,
       ROUND(100.0 * SUM(CASE WHEN censored_threshold THEN 1 ELSE 0 END)
             / COUNT(*), 1)                                     AS persen_censored_threshold,
       COUNT(days_to_half)                                       AS n_half,
       ROUND(AVG(days_to_half), 2)                               AS mean_half,
       ROUND(PERCENTILE(days_to_half, 0.5), 2)                   AS median_half,
       COUNT(days_to_threshold)                                  AS n_threshold,
       ROUND(AVG(days_to_threshold), 2)                          AS mean_threshold,
       ROUND(PERCENTILE(days_to_threshold, 0.5), 2)              AS median_threshold
FROM ml
GROUP BY tema
ORDER BY tema
""").show(truncate=False)
```
#image("assets/06-analisis-3.png")
#image("assets/plot-analisis-3-umur.png")
=== tone per tema
`tone` mayoritas 0 (tidak ada skor sentimen), jadi `mean_all` dilengkapi
`persen_nonzero` dan `mean_nonzero` supaya tidak menyesatkan.
```py
spark.sql("""
SELECT tema,
       COUNT(*)                                                 AS n,
       ROUND(AVG(tone), 3)                                      AS mean_all,
       SUM(CASE WHEN tone <> 0 THEN 1 ELSE 0 END)               AS n_nonzero,
       ROUND(100.0 * SUM(CASE WHEN tone <> 0 THEN 1 ELSE 0 END)
             / COUNT(tone), 1)                                  AS persen_nonzero,
       ROUND(AVG(CASE WHEN tone <> 0 THEN tone END), 3)         AS mean_nonzero
FROM raw_clean
GROUP BY tema
ORDER BY tema
""").show(truncate=False)
```
#image("assets/06-analisis-4.png")
#image("assets/plot-analisis-4-tone.png")

== AFT Survival (umur isu)
Target utama `days_to_half`; `duration` diisi `days_observed_after_peak` bila
target kosong. Di Spark MLlib `censor = 1` berarti event terjadi, `censor = 0`
berarti right-censored. Enam isu censored dengan durasi 0 diganti batas bawah
0,5 hari karena AFT mensyaratkan durasi > 0.
```sh
docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --driver-memory 512m --executor-memory 1g \
    /opt/spark-apps/aft.py
```
#image("assets/08-aft.png")

Empat fitur yang akhirnya dipakai setelah uji stabilitas 5 lipatan
(`seed=42`):

- `news_vol_3d` (`log1p`) — intensitas pemberitaan awal;
- `unique_domains_3d` (`log1p`) — luas peliputan media;
- `mean_tone_3d` — nada pemberitaan awal;
- `yt_likes_3d` (`log1p`) — interaksi awal di YouTube.

Model 11 fitur + dummy tema tidak stabil: pada beberapa lipatan prediksi
mencapai 1e93. Karena itu model diringkas. Dummy tema dibuang karena C-index
turun dari 0,704 ke 0,606 dan jumlah parameter bertambah. Fitur turunan
puncak/target (`peak_date`, `peak_value_smoothed`, `total_news_volume`,
`peak_in_first_3d`, `days_observed_after_peak`, dan target itu sendiri) tidak
dipakai karena membocorkan jawaban; `yt_comment_vol_3d` selalu 0.

=== Pemilihan fitur
Kandidat diuji dengan 5 lipatan yang sama (`seed=42`). Keputusan tidak hanya
dari C-index, tetapi juga kestabilan prediksi dan jumlah parameter.

#table(
  columns: (auto, auto, 1fr),
  align: (left, center, left),
  [Kandidat], [C-index], [Catatan],
  [11 fitur + dummy tema], [tidak valid],
  [Prediksi meledak sampai `1e93` pada beberapa lipatan; ditolak],
  [4 fitur], [0,704],
  [Prediksi maksimum sekitar 17 hari; dipakai],
  [4 fitur + dummy tema], [0,606],
  [C-index lebih rendah dan parameter bertambah; dummy tema dibuang],
)

Pemilihan fitur memakai lipatan yang sama dengan evaluasi, sehingga C-index
0,704 sedikit optimistis. Ini dicatat sebagai keterbatasan, bukan diklaim
sebagai performa pada data baru.

Hasil out-of-fold: 98 isu (86 event, 12 censored), C-index *0,704*,
RMSE/MAE mean 2,75/1,57, median 2,43/1,28. Baseline median 3 hari:
C-index 0,50, RMSE/MAE 1,90/1,00. Artinya AFT lebih baik dalam mengurutkan
isu, tetapi belum mengalahkan konstanta median untuk error titik.
#image("assets/plot-aft-km.png")

=== Conditional survival
Kurva KM bisa dibaca lebih operasional: kalau sebuah isu sudah bertahan $t$
hari setelah puncak, berapa peluang ia masih aktif $k$ hari lagi?
Nilainya `S(t+k) / S(t)`, dihitung dari KM yang sama (bukan model baru).

#table(
  columns: (auto, auto, auto, auto),
  align: (left, center, center, center),
  [Aktif sejak puncak], [n tersisa], [Peluang +1 hari], [Peluang +2 hari],
  [puncak (t=0)], [98], [95,7%], [64,9%],
  [1 hari], [87], [67,8%], [25,4%],
  [2 hari], [56], [37,5%], [18,8%],
  [3 hari], [20], [50,0%], [30,0%],
)

Peluang bertahan turun paling tajam tepat setelah puncak: dari 87 isu yang
masih aktif sehari setelah puncak, hanya 67,8% yang masih aktif sehari
berikutnya, dan hanya 25,4% yang bertahan dua hari lagi. Baris 3 hari hanya
berisi 20 isu, jadi angkanya jangan ditafsirkan jauh—di atas hari ke-3 sisa
isu makin sedikit dan estimasi makin tidak stabil.

#image("assets/plot-aft-conditional.png")

Dua batasan penting: (1) ini tetap bersyarat pada waktu *sejak puncak*,
bukan sejak `first_seen_date`, sehingga belum menjawab isu baru yang puncaknya
belum diketahui; (2) ini deskriptif tingkat populasi, bukan prediksi per isu—
prediksi per isu tetap dari AFT.
#image("assets/plot-aft-prediksi.png")

Plot prediksi di atas mempertahankan warna per tema dan memakai dua panel:
zoom 0--6 hari yang memuat 79 dari 86 isu, serta panel semua data termasuk
outlier. Tanpa zoom, seluruh titik terdesak ke kiri-bawah karena sumbu dipaksa
melebar hingga sekitar 14,6 hari oleh segelintir outlier. Jitter kecil dipakai
karena durasi aktual berupa hari bulat dan 67 dari 86 isu berumur 2--3 hari,
sehingga titik yang menumpuk masih bisa dibedakan. Polanya tetap berupa
gumpalan di sekitar prediksi 2,3--3,5 hari, selaras dengan metrik yang belum
mengalahkan konstanta median 3 hari.
