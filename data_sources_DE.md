# Data Sources — Final Project CODA-024

**Topik:** Kawasan Lindung vs Kehilangan Tutupan Pohon (SDG 15 – Life on Land)

**Periode analisis:** 2013–2024 · **Unit analisis:** negara

Dokumen ini menjelaskan dari mana data diambil, kolom CSV mana yang masuk ke kolom database mana, dan aturan pembersihan yang harus diterapkan sebelum data dimuat ke PostgreSQL. Dokumen ini menjadi acuan untuk tim pipeline/otomasi.

---

## 1. Cara mengambil data

Semua dataset berasal dari **Our World in Data (OWID)**. Setiap dataset bisa diambil langsung lewat URL dengan pola berikut:

```
https://ourworldindata.org/grapher/<slug>.csv?v=1&csvType=full&useColumnShortNames=false
```

OWID meminta request disertai header User-Agent:

```python
import pandas as pd
url = "https://ourworldindata.org/grapher/tree-cover-loss.csv?v=1&csvType=full&useColumnShortNames=false"
df = pd.read_csv(url, storage_options={"User-Agent": "Our World In Data data fetch/1.0"})
```

Semua file CSV OWID punya 3 kolom yang sama di depan:

| Kolom CSV | Arti | Dipakai sebagai |
|---|---|---|
| `Entity` | Nama negara/wilayah | `dim_country.country_name` |
| `Code` | Kode negara ISO3 | `dim_country.country_code` (kunci join) |
| `Year` | Tahun | `dim_year.year` / `fact_forest_country_year.year` |

---

## 2. Daftar dataset

| No | Dataset | Slug OWID | Sumber asli | Tahun tersedia | Dipakai untuk |
|---|---|---|---|---|---|
| 1 | Tree Cover Loss | `tree-cover-loss` | Global Forest Watch (WRI & Google DeepMind) | 2001–2024 | KQ1, KQ2, KQ4 |
| 2 | Tree Cover Loss by Driver | `tree-cover-loss-by-dominant-driver` | Global Forest Watch (WRI & Google DeepMind) | 2001–2024 | KQ3 |
| 3 | Terrestrial Protected Areas | `terrestrial-protected-areas` | UNEP-WCMC & IUCN (WDPA/WD-OECM), via World Bank | 2013–2025 | KQ1, KQ2, KQ3 |
| 4 | Forest Area (% of land) | `forest-area-as-share-of-land-area` | FAO – Global Forest Resources Assessment | 1990–2025 (+ data historis) | Pembagi % loss |
| 5 | Land Area | `land-area-hectares` | FAO – FAOSTAT Land Use | 1961–2024 | Pembagi % loss |
| 6 | Carbon Tax | `carbon-tax-instruments` | Resources for the Future – World Carbon Pricing Database (Dolphin & Merkle 2024) | 1989–2025 | KQ4 |
| 7 | Net Zero Target | `net-zero-target-set` | Net Zero Tracker | 2026 saja | KQ4 (deskriptif) |
| 8 | ODA for Biodiversity | `total-oda-for-biodiversity-by-recipient` | OECD, via UN SDG database | 2002–2024 | KQ4 |

---

## 3. Peta kolom CSV → kolom database

### 3.1 Ke `fact_forest_country_year`

| No | File CSV | Kolom CSV | Kolom database | Satuan |
|---|---|---|---|---|
| 1 | tree-cover-loss | `Total` | `tree_cover_loss_ha` | hektar |
| 2 | tree-cover-loss-by-dominant-driver | `Permanent agriculture` | `loss_permanent_agriculture_ha` | hektar |
| 2 | tree-cover-loss-by-dominant-driver | `Mining and energy industry` | `loss_mining_energy_ha` | hektar |
| 2 | tree-cover-loss-by-dominant-driver | `Settlements and infrastructure` | `loss_settlements_ha` | hektar |
| 2 | tree-cover-loss-by-dominant-driver | `Shifting cultivation` | `loss_shifting_cultivation_ha` | hektar |
| 2 | tree-cover-loss-by-dominant-driver | `Logging` | `loss_logging_ha` | hektar |
| 2 | tree-cover-loss-by-dominant-driver | `Wildfire` | `loss_wildfire_ha` | hektar |
| 2 | tree-cover-loss-by-dominant-driver | `Other natural disturbances` | `loss_other_natural_ha` | hektar |
| 3 | terrestrial-protected-areas | `Terrestrial protected areas (% of total land area)` | `protected_area_pct` | % daratan |
| 4 | forest-area-as-share-of-land-area | `Share of land covered by forest` | `forest_area_pct` | % daratan |
| 5 | land-area-hectares | `Land area` | `land_area_ha` | hektar |
| 6 | carbon-tax-instruments | `Covered by tax instrument in at least one sector` | `carbon_tax_status` | kategori |
| 8 | total-oda-for-biodiversity-by-recipient | `Total official development assistance for biodiversity, by recipient countries (millions of constant 2024 United States dollars)` | `biodiversity_oda_usd` | USD konstan 2024 (lihat bagian 6) |

### 3.2 Ke `dim_country`

| No | File CSV | Kolom CSV | Kolom database |
|---|---|---|---|
| — | semua file | `Code` | `country_code` |
| — | semua file | `Entity` | `country_name` |
| 7 | net-zero-target-set | `Countries that have set a net-zero emissions target` | `net_zero_status` |

### 3.3 Ke `dim_year`

Diisi tahun **2013 sampai 2024** (12 baris).

---

## 4. Aturan pembersihan (wajib sebelum load)

| No | Aturan | Alasan |
|---|---|---|
| 1 | Simpan hanya baris dengan `Code` yang cocok dengan pola `^[A-Z]{3}$` (tepat 3 huruf kapital). | Membuang baris agregat OWID (`OWID_WRL`, `OWID_AFR`, `OWID_EU27`, kelompok pendapatan) dan baris tanpa kode (England, Scotland, kelompok FAO, negara historis seperti Belgium-Luxembourg). |
| 2 | Simpan hanya tahun **2013–2024**. | Sesuai ruang lingkup. Data protected areas baru mulai 2013. |
| 3 | Pada file by driver, **sel kosong diisi 0**. | Penyebab yang tidak terjadi di tahun itu memang tidak tercatat. Terbukti dari pengecekan: jumlah 7 penyebab = total loss. |
| 4 | Jika ada baris negara-tahun di `tree-cover-loss` tetapi tidak ada di file by driver, **ketujuh kolom penyebab diisi 0**. | Semua 170 baris yang hilang di file by driver memiliki total loss = 0. |
| 5 | Nilai `biodiversity_oda_usd` **tidak diisi 0** jika kosong. Biarkan NULL. | Data ODA hanya ada untuk negara penerima bantuan. Kosong berarti "bukan penerima / tidak ada data", bukan "nol dolar". |
| 6 | `carbon_tax_status` disimpan **sesuai kategori asli** (3 kategori). | Penyederhanaan menjadi ya/tidak dilakukan saat analisis. |
| 7 | Kolom `Year` pada file net zero (selalu 2026) **tidak dipakai**. Statusnya disimpan di `dim_country`. | Data hanya satu tahun, sehingga bukan data per tahun. |

---

## 5. Urutan load & cara membangun fact table

1. **`dim_year`**: isi tahun 2013–2024.
2. **`dim_country`**: kumpulkan semua `Code` + `Entity` unik dari file `tree-cover-loss` (setelah aturan 1 & 2), lalu gabungkan `net_zero_status` dari file net zero berdasarkan `Code` (left join).
3. **`fact_forest_country_year`**:
   - **Basis baris:** file `tree-cover-loss` (setelah aturan 1 & 2). Satu baris = satu negara × satu tahun.
   - Gabungkan file lain dengan **left join** pada (`Code`, `Year`).
   - Ganti `Code` dengan `country_key` dari `dim_country`.

Alasan memakai `tree-cover-loss` sebagai basis: variabel utama proyek adalah kehilangan tutupan pohon. Negara yang tidak punya data loss tidak bisa dianalisis.

---

## 6. Catatan kualitas data per dataset

| No | Dataset | Status | Catatan |
|---|---|---|---|
| 1 | Tree Cover Loss by Driver | ✅ | Jumlah 7 penyebab = total loss untuk semua negara-tahun (selisih maksimal 0,32 ha karena pembulatan). |
| 2 | Tree Cover Loss | ✅ | Tidak ada masalah. 197 negara. |
| 3 | Protected Areas | ⚠️ | Ada lonjakan tidak wajar (contoh: Maroko 2,5% → 100% → 30,8% → 2,2%). 42 dari 213 negara berubah lebih dari 10 poin persen dalam setahun, kemungkinan karena perubahan pelaporan WDPA. Tahun 2025 dibuang. |
| 4 | Forest Area | ⚠️ | Nilai tahunan hasil interpolasi FAO, bukan pengukuran tahunan. Ada 36 baris bernilai 0%. |
| 5 | Land Area | ✅ | Tidak ada masalah. Nilai hampir konstan per negara. |
| 6 | Carbon Tax | ⚠️ | Timpang: tahun 2024 ada 28 negara punya pajak karbon, 1 hanya sub-nasional, 171 tidak. |
| 7 | Net Zero | ⚠️ | CSV hanya berisi 2 kategori: 191 negara "Net-zero achieved or pledged", 5 negara "No target" (Bolivia, Guinea, Libya, Syria, Amerika Serikat). |
| 8 | ODA for Biodiversity | ⚠️ | **Judul kolom keliru menyebut "millions of USD"; nilai sebenarnya dalam USD** (contoh: Kolombia 2021 = 929.630.000, yaitu ±929,6 juta USD). Hanya negara penerima bantuan (146 negara). |

### Catatan khusus

- **Kosovo** memakai kode `OWID_KOS` (bukan ISO3), sehingga ikut terbuang oleh aturan 1. Kosovo juga tidak memiliki data protected areas.
- **Cakupan negara:** 186 negara memiliki data loss + protected areas + forest area + land area secara lengkap. Carbon tax tersedia untuk 177 di antaranya.

