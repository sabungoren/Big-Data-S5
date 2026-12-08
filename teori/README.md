# Teori dan Dokumentasi Proyek

**Siklus Hidup Isu Publik Indonesia: Peluruhan Atensi dan Peluang Bertahan Setelah Puncak**

Berita dan YouTube · HDFS–Spark · AFT Survival

Dokumentasi kerja proyek. Status: 8 Desember 2026.

`artikel-draft.typ` adalah draf artikel (pendahuluan → metode → hasil →
kesimpulan); `laporan.typ` adalah log langkah praktikum beserta screenshot.
Folder ini adalah dokumentasi kerjanya: isinya lebih lengkap daripada artikel,
termasuk hal yang sengaja tidak masuk artikel (mis. Naive Bayes yang belum
berhasil dijalankan). Kalau artikel dan dokumentasi berbeda, artikel yang
mengikat untuk klaim; dokumentasi yang menjelaskan alasannya.

## Peta artikel

| Bagian artikel (`artikel-draft.typ`) | Sumber dokumentasi |
|---|---|
| 1. Pendahuluan | [01](01-dataset-dan-arsitektur.md) §1–2 |
| 2.1 Sumber dan pengumpulan data | [01](01-dataset-dan-arsitektur.md) §3 |
| 2.2 Arsitektur HDFS–Spark | [01](01-dataset-dan-arsitektur.md) §4–6 |
| 2.3 Pembersihan dan agregasi | [02](02-pengolahan-dan-analisis.md) §7 |
| 2.4 Definisi umur isu | [02](02-pengolahan-dan-analisis.md) §9 |
| 2.5 Fitur dan model | [02](02-pengolahan-dan-analisis.md) §7.3–7.4, [03](03-pemodelan.md) §14.1–14.7 |
| 2.6 Rancangan evaluasi | [03](03-pemodelan.md) §14.8–14.10, [02](02-pengolahan-dan-analisis.md) §12 |
| 2.7 Bukti implementasi | [01](01-dataset-dan-arsitektur.md) §6 + `assets/03-upload.png`, `assets/08-aft.png` |
| 3.1 Karakteristik dataset | [01](01-dataset-dan-arsitektur.md) §3, [02](02-pengolahan-dan-analisis.md) §11.1 |
| 3.2 Pola atensi, sumber, tone | [02](02-pengolahan-dan-analisis.md) §10–11 |
| 3.3 Umur isu dan censoring | [02](02-pengolahan-dan-analisis.md) §9, §11.2–11.4 |
| 3.4 Kinerja model half | [03](03-pemodelan.md) §14.10–14.11 |
| 3.5 Peluang bertahan setelah puncak | [03](03-pemodelan.md) §14.14 |
| 3.6 Validasi prediksi dan threshold | [03](03-pemodelan.md) §14.13, §17 |
| 3.7 Diskusi dan keterbatasan | [04](04-keterbatasan-dan-lampiran.md) §18 |
| 4. Kesimpulan | [04](04-keterbatasan-dan-lampiran.md) §18, §22 |

## Daftar isi dokumentasi

1. [Dataset dan arsitektur](01-dataset-dan-arsitektur.md) — cara baca, ringkasan, latar belakang, dataset, arsitektur, skema data, pipeline HDFS/Spark.
2. [Pengolahan dan analisis](02-pengolahan-dan-analisis.md) — pembersihan, kamus data, target/censoring, empat analisis SQL, visualisasi, baseline.
3. [Pemodelan](03-pemodelan.md) — AFT Survival, eksperimen, cara membaca hasil; Naive Bayes disimpan sebagai bahan pengembangan.
4. [Keterbatasan dan lampiran](04-keterbatasan-dan-lampiran.md) — keterbatasan, deliverables, troubleshooting, glosarium, decision log, lampiran.

## Tambahan

- [Cara baca plot](cara_baca_plot.md) — penjelasan 4 plot validasi dataset.

## Catatan Naive Bayes

Naive Bayes tidak dibahas di artikel karena job-nya belum pernah selesai
(OOM), sehingga tidak ada hasil yang bisa diklaim. Kode dan catatannya tetap
ada di [03-pemodelan.md](03-pemodelan.md) dan `app/naive_bayes.py` sebagai
bahan pengembangan, bukan sebagai isi artikel.
