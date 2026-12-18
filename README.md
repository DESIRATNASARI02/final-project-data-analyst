# Analisis Kawasan Lindung Global & Deforestasi: End-to-End Data Pipeline

**Final Group Project — Hacktiv8 Comprehensive Data Analytics (CODA) Batch RMT-024**

---

## 👥 Anggota Kelompok
* **Ananda Sabila**
* **Desi Ratna Sari**
* **Rozi Dio Prasetyo**
* **Syidad Muhammad Ridha**

---

## 📌 Latar Belakang & Gambaran Proyek
Hutan dunia terus berkurang setiap tahun akibat penebangan, perluasan lahan pertanian dan perkebunan, serta kebakaran. Salah satu solusi yang paling banyak dipakai negara-negara adalah memperluas kawasan lindung, yang diperkuat dengan target internasional **30x30** dalam *Kunming-Montreal Global Biodiversity Framework* (CBD, 2022) untuk melindungi 30% daratan pada tahun 2030. Namun, belum jelas apakah perluasan kawasan lindung benar-benar diikuti dengan berkurangnya kehilangan hutan.

### Key Problem
Belum diketahui apakah negara dengan proporsi kawasan lindung yang lebih besar benar-benar mengalami kehilangan tutupan pohon yang lebih rendah, dan jika tidak, faktor lain apa yang berperan.

### Key Questions
1. **Inferensial:** Apakah negara dengan persentase kawasan lindung lebih besar cenderung memiliki persentase kehilangan tutupan pohon yang lebih rendah?
2. **Deskriptif:** Negara mana saja yang cakupan kawasan lindungnya tinggi ($\ge 30\%$) tetapi tetap mengalami kehilangan tutupan pohon yang besar?
3. **Deskriptif:** Apa penyebab utama kehilangan tutupan pohon di negara dengan kawasan lindung tinggi?
4. **Inferensial & Deskriptif:** Apakah kebijakan lain (*carbon tax*, target *net zero*, dana konservasi) berhubungan dengan kehilangan tutupan pohon yang lebih rendah? *(Catatan: Target net zero hanya dibahas secara deskriptif karena 191 dari 196 negara berstatus sama).*

---

## 🎯 Ruang Lingkup & Sumber Data
* **Unit Analisis:** Tingkat negara (186 negara)
* **Periode Data:** 2023 – 2024 *(mengikuti ketersediaan data kawasan lindung)*
* **Sumber Utama:** [Our World in Data](https://ourworldindata.org/), yang mengolah dan menggabungkan data dari:
  * **Global Forest Watch** (Data kehilangan tutupan pohon & penyebab deforestasi)
  * **FAO** (Statistik luas kawasan hutan)
  * **UNEP-WCMC** (Cakupan kawasan lindung)
  * **OECD** (Pendanaan konservasi & instrumen kebijakan lingkungan)
  * **Net Zero Tracker** (Komitmen target *net zero* nasional)
  * **Resources for the Future** (Kebijakan harga karbon & *carbon tax*)

---

## 🏗️ Arsitektur End-to-End Data Pipeline

```text
[Source Data]                  [Data Preparation]             [Target Storage]         [Analytics & BI]
Raw CSV / APIs        --->   ETL, Pembersihan &   --->      Data Warehouse /   --->  Uji Statistik &
(Our World in Data)          Konsolidasi (Python)           RDBMS (PostgreSQL)       Dashboard Interaktif