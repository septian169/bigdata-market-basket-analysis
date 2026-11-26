# Penjelasan Baseline FP-Growth

Dokumen ini menjelaskan alasan pemilihan nilai baseline dan cara membaca hasilnya. Langkah teknis menjalankan program ada di panduan run terpisah.

## Nilai baseline yang digunakan

Baseline proyek menggunakan **minimum support 0,01 (1%)** dan **minimum confidence 0,4 (40%)**. Jumlah basket yang dianalisis adalah **275.889**.

### Mengapa minimum support 0,01?

Support menunjukkan seberapa banyak basket yang mengandung suatu itemset, dibandingkan seluruh basket yang dianalisis. Dengan support 0,01, itemset harus muncul setidaknya pada sekitar **1% × 275.889 = 2.759 basket** agar masuk sebagai frequent itemset.

Ambang ini dipilih sebagai titik awal yang cukup selektif untuk menahan pola yang terlalu jarang, tetapi tidak terlalu tinggi untuk menghilangkan semua kombinasi yang menarik. Nilai tersebut bukan angka mutlak terbaik; ini baseline untuk dibandingkan dengan eksperimen support lain.

### Mengapa minimum confidence 0,4?

Confidence mengukur proporsi basket yang mengandung produk pada sisi antecedent (bagian “jika”) yang juga mengandung produk pada sisi consequent (bagian “maka”). Confidence 0,4 berarti sekurang-kurangnya 40% basket yang memiliki antecedent juga memiliki consequent.

Nilai 0,4 dipakai sebagai ambang awal agar aturan yang dilaporkan memiliki tingkat kemunculan bersama yang cukup. Namun confidence saja tidak membuktikan bahwa produk benar-benar saling memengaruhi. Untuk interpretasi, periksa support dan lift juga.

## Hasil pengujian proyek

| Skenario | Minimum support | Minimum confidence | Frequent itemsets | Association rules |
|---|---:|---:|---:|---:|
| Baseline | 0,01 | 0,4 | 50 | 0 |
| Pembanding confidence lebih rendah | 0,01 | 0,2 | 50 | 2 |

Pada baseline, 50 frequent itemsets ditemukan, tetapi tidak ada association rule yang memenuhi confidence minimal 0,4. Ini **bukan error**: artinya pada data dan ambang yang digunakan, pasangan/pola yang frequent belum menghasilkan aturan dengan confidence setinggi 40%.

Ketika confidence diturunkan menjadi 0,2, dua aturan muncul. Ini memperlihatkan pengaruh parameter: semakin rendah minimum confidence, semakin banyak aturan yang mungkin lolos, tetapi aturan yang lebih lemah juga dapat ikut masuk. Karena itu, hasil skenario 0,2 sebaiknya disebut **eksperimen pembanding**, bukan diam-diam menggantikan baseline.

## Arti metrik hasil

- **Support**: bagian dari seluruh basket yang mengandung itemset atau kedua sisi aturan. Support 0,01 berarti pola tersebut muncul pada kira-kira 1% basket.
- **Confidence**: peluang empiris consequent muncul di antara basket yang mengandung antecedent. Contoh confidence 0,4 berarti 4 dari setiap 10 basket dengan antecedent juga berisi consequent.
- **Lift**: perbandingan confidence aturan dengan frekuensi consequent secara umum. Lift > 1 menunjukkan consequent lebih sering muncul bersama antecedent daripada yang diharapkan jika keduanya tidak berasosiasi; lift sekitar 1 menunjukkan tidak ada peningkatan asosiasi yang berarti. Lift bukan bukti sebab-akibat.
- **Frequent itemsets**: kumpulan produk yang memenuhi minimum support. Angka 50 adalah jumlah itemset yang lolos pada baseline ini.

## Catatan metodologis

Support pada percobaan ini dihitung terhadap **seluruh 275.889 basket**, termasuk basket yang hanya berisi satu produk, karena `min-items-per-basket` bernilai default 1. Basket satu produk tidak membentuk aturan antarproduk, tetapi tetap menjadi bagian penyebut support. Jika memakai `min-items-per-basket 2`, jumlah basket penyebut akan berubah; hasil support dan jumlah itemset tidak boleh dibandingkan langsung tanpa mencatat perubahan tersebut.

Item pada analisis adalah `PRODUCT_ID`. Nama subkategori produk hanya ditambahkan untuk memudahkan pembacaan hasil. Dengan demikian, dua ID produk yang berbeda tetap dianggap sebagai item berbeda meskipun nama kategorinya mirip.

Angka waktu yang tercetak di ringkasan adalah hasil dari satu eksekusi pada lingkungan Docker/komputer yang digunakan. Waktu dapat berubah berdasarkan spesifikasi komputer, kondisi container, cache, dan beban sistem; laporkan sebagai hasil pengukuran lingkungan tersebut, bukan sebagai performa universal Spark.

## Rekomendasi pelaporan

Laporkan baseline sebagai konfigurasi utama: **support 0,01 dan confidence 0,4**. Nyatakan bahwa baseline menghasilkan 50 frequent itemsets dan 0 association rules. Tambahkan skenario confidence 0,2 sebagai analisis sensitivitas yang menghasilkan 2 aturan, lalu bahas aturan tersebut berdasarkan support, confidence, lift, dan arti produk.

Untuk kesimpulan akhir, jangan menyatakan bahwa confidence 0,2 pasti lebih baik. Pilih ambang berdasarkan tujuan penelitian dan kualitas aturan yang dihasilkan; tunjukkan nilai parameter setiap skenario secara eksplisit.
