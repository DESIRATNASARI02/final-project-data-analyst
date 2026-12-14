# Data Dictionary — Final Project CODA-024

**Topik:** Kawasan Lindung vs Kehilangan Tutupan Pohon (SDG 15 – Life on Land)

**Database:** PostgreSQL · `forest_db` · **Model:** Star schema

Dokumen ini menjelaskan arti setiap tabel dan kolom di database, serta catatan penting yang perlu diperhatikan tim analis saat memakai datanya. Sumber dan aturan pembersihan data dijelaskan di `data_sources.md`.

---

## 1. Gambaran skema

```
┌──────────────────┐      ┌──────────────────────────────┐      ┌──────────────┐
│   dim_country    │      │   fact_forest_country_year   │      │   dim_year   │
│ (1 baris/negara) │◄─────┤ (1 baris/negara/tahun)       ├─────►│(1 baris/thn) │
└──────────────────┘      └──────────────────────────────┘      └──────────────┘
```

| Tabel | Jenis | Grain (1 baris = …) | Jumlah baris (perkiraan) |
|---|---|---|---|
| `dim_country` | Dimension | 1 negara | ±197 |
| `dim_year` | Dimension | 1 tahun | 12 (2013–2024) |
| `fact_forest_country_year` | Fact | 1 negara × 1 tahun | ±2.364 |

**Keputusan desain:**
- Star schema dengan satu fact table, supaya sederhana dan mudah di-query.
- Penyebab loss disimpan sebagai 7 kolom (bukan tabel terpisah). Trade-off: kalau sumber menambah kategori baru, tabel harus ditambah kolom.
- Tipe `NUMERIC` tanpa batas presisi, supaya nilai tersimpan persis seperti sumber tanpa pembulatan.
- Validasi nilai (rentang, tidak negatif, kategori valid) dilakukan dengan **Great Expectations**, bukan constraint `CHECK`.

---

## 2. `dim_country`

| Kolom | Tipe | Null? | Deskripsi | Sumber |
|---|---|---|---|---|
| `country_key` | SERIAL (PK) | Tidak | ID unik buatan database (surrogate key). | Dibuat otomatis |
| `country_code` | CHAR(3), UNIQUE | Tidak | Kode negara ISO 3166-1 alpha-3, misalnya `IDN`, `BRA`. Dipakai sebagai kunci penggabung antar dataset. | Kolom `Code` OWID |
| `country_name` | VARCHAR | Tidak | Nama negara versi OWID. | Kolom `Entity` OWID |
| `net_zero_status` | VARCHAR | Ya | Status target net zero (snapshot 2026). Nilai: `Net-zero achieved or pledged` atau `No target`. NULL = negara tidak dicakup Net Zero Tracker. | Net Zero Tracker |

---

## 3. `dim_year`

| Kolom | Tipe | Null? | Deskripsi |
|---|---|---|---|
| `year` | INT (PK) | Tidak | Tahun analisis, 2013 sampai 2024. |

---

## 4. `fact_forest_country_year`

**Grain:** satu negara pada satu tahun. Dijaga oleh constraint `UNIQUE (country_key, year)`.

### 4.1 Kunci

| Kolom | Tipe | Null? | Deskripsi |
|---|---|---|---|
| `fact_id` | SERIAL (PK) | Tidak | ID unik baris. |
| `country_key` | INT (FK) | Tidak | Relasi ke `dim_country.country_key`. |
| `year` | INT (FK) | Tidak | Relasi ke `dim_year.year`. |

### 4.2 Lahan & hutan

| Kolom | Tipe | Satuan | Deskripsi | Sumber | Catatan |
|---|---|---|---|---|---|
| `land_area_ha` | NUMERIC | hektar | Luas daratan negara, tidak termasuk perairan darat (danau, sungai besar). | FAO | Nilai hampir konstan per negara. |
| `forest_area_pct` | NUMERIC | % daratan | Persentase daratan yang berupa hutan (definisi FAO: tutupan tajuk >10%, luas >0,5 ha, pohon dapat mencapai ≥5 m; termasuk hutan tanaman). | FAO | ⚠️ Nilai tahunan hasil **interpolasi** dari pengukuran per 5 tahun. Jangan dipakai untuk menganalisis perubahan hutan tahun ke tahun. |

### 4.3 Kehilangan tutupan pohon

| Kolom | Tipe | Satuan | Deskripsi | Sifat |
|---|---|---|---|---|
| `tree_cover_loss_ha` | NUMERIC | hektar | Total kehilangan tutupan pohon dari semua penyebab: hilangnya vegetasi lebih tinggi dari 5 meter, baik sementara maupun permanen. | — |
| `loss_permanent_agriculture_ha` | NUMERIC | hektar | Loss karena pertanian/perkebunan permanen skala kecil sampai besar (misalnya sawit, karet, kedelai, peternakan). | Permanen |
| `loss_mining_energy_ha` | NUMERIC | hektar | Loss karena pembangunan atau perluasan tambang dan infrastruktur energi. | Permanen |
| `loss_settlements_ha` | NUMERIC | hektar | Loss karena perluasan jalan, permukiman, perkotaan, dan infrastruktur. | Permanen |
| `loss_shifting_cultivation_ha` | NUMERIC | hektar | Loss karena ladang berpindah yang kemudian ditinggalkan dan tumbuh kembali. | Sementara |
| `loss_logging_ha` | NUMERIC | hektar | Loss karena penebangan dan pengelolaan hutan produksi, biasanya diikuti penanaman ulang. | Sementara |
| `loss_wildfire_ha` | NUMERIC | hektar | Loss karena kebakaran tanpa alih fungsi lahan sesudahnya. | Sementara |
| `loss_other_natural_ha` | NUMERIC | hektar | Loss karena gangguan alam selain kebakaran (longsor, hama, perubahan aliran sungai). | Sementara |

**Catatan:**
- **Tree cover loss ≠ deforestasi.** Total loss juga mencakup kebakaran dan penebangan yang hutannya bisa tumbuh kembali. Untuk melihat deforestasi permanen, jumlahkan 3 kolom bersifat *Permanen*.
- Jumlah 7 kolom penyebab = `tree_cover_loss_ha` (selisih kecil karena pembulatan).
- Nilai 0 berarti tidak ada loss dari penyebab tersebut di tahun itu.

### 4.4 Kawasan lindung

| Kolom | Tipe | Satuan | Deskripsi | Sumber | Catatan |
|---|---|---|---|---|---|
| `protected_area_pct` | NUMERIC | % daratan | Persentase daratan yang ditetapkan sebagai kawasan lindung, termasuk OECM. | UNEP-WCMC & IUCN, via World Bank | ⚠️ Ada lonjakan tidak wajar akibat perubahan pelaporan (contoh: Maroko 100% di 2014). Persentase dihitung dari **total daratan**, bukan dari luas hutan. |

### 4.5 Kebijakan lain

| Kolom | Tipe | Satuan | Deskripsi | Sumber | Catatan |
|---|---|---|---|---|---|
| `carbon_tax_status` | VARCHAR | kategori | Status pajak karbon. Nilai: `Has a carbon tax`, `Has a carbon tax only at a sub-national level`, `No carbon tax`. | Resources for the Future | ⚠️ Timpang (2024: 28 ya, 1 sub-nasional, 171 tidak). |
| `biodiversity_oda_usd` | NUMERIC | USD konstan 2024 | Total bantuan pembangunan resmi (ODA) untuk biodiversitas yang diterima negara. | OECD | ⚠️ Judul kolom di CSV menyebut "millions", padahal nilainya dalam USD. NULL = bukan negara penerima / tidak ada data (bukan nol). |

---

## 5. Panduan pemakaian untuk tim analis

| Kebutuhan | Cara yang disarankan |
|---|---|
| Luas hutan (ha) | `forest_area_pct / 100 * land_area_ha` |
| % loss terhadap luas hutan | `tree_cover_loss_ha / (forest_area_pct / 100 * land_area_ha) * 100`. Gunakan `NULLIF(..., 0)` untuk menghindari pembagian dengan nol, dan keluarkan negara dengan hutan sangat kecil. |
| Deforestasi permanen | `loss_permanent_agriculture_ha + loss_mining_energy_ha + loss_settlements_ha` |
| Nilai kawasan lindung per negara | Pakai **median 2013–2024** atau **nilai 2024**, bukan rata-rata (karena ada lonjakan tidak wajar). |
| Ambang "perlindungan tinggi" (KQ2) | `protected_area_pct >= 30`, mengacu pada Target 3 Kunming-Montreal Global Biodiversity Framework (target global, dipakai sebagai acuan). |
| Carbon tax ya/tidak (KQ4) | `CASE WHEN carbon_tax_status = 'No carbon tax' THEN 'Tidak' ELSE 'Ya' END` |
| Net zero (KQ4) | Hanya deskriptif. Tidak diuji statistik karena 191 dari 196 negara berstatus "pledged" dan data hanya untuk 2026. |

---

## 6. Ruang lingkup & keterbatasan

- **Periode:** 2013–2024. **Unit:** negara (kode ISO3).
- **Jumlah negara dengan data inti lengkap:** 186.
- **Korelasi ≠ sebab-akibat.** Lokasi kawasan lindung tidak acak (sering di daerah terpencil), dan negara dengan deforestasi tinggi bisa saja menambah kawasan lindung sebagai respons.
- Definisi "hutan" berbeda antara GFW (tutupan pohon) dan FAO (forest area), sehingga % loss adalah **perkiraan**.
- Data ODA hanya mencakup negara penerima bantuan (negara berkembang).
