-- =========================================================
-- forest.sql
-- Star schema: Protected Areas vs Tree Cover Loss (2013–2024)
-- Validasi nilai (rentang, tidak negatif) dilakukan dengan Great Expectations
-- =========================================================

-- LANGKAH 0 (cukup sekali, dijalankan terpisah saat terhubung ke database 'postgres'):
-- CREATE DATABASE forest_db;
-- Setelah itu, pindah koneksi ke forest_db, lalu jalankan script di bawah ini.

-- Bersihkan tabel lama (fact dulu karena bergantung ke dimension)
DROP TABLE IF EXISTS fact_forest_country_year;
DROP TABLE IF EXISTS dim_country;
DROP TABLE IF EXISTS dim_year;

-- DIMENSION: negara (grain: 1 negara)
CREATE TABLE dim_country (
    country_key      SERIAL PRIMARY KEY,           -- ID unik buatan (surrogate key)
    country_code     CHAR(3) NOT NULL UNIQUE,      -- kode ISO3 dari kolom 'Code' OWID, kunci join antar dataset
    country_name     VARCHAR NOT NULL,             -- nama negara dari kolom 'Entity' OWID
    net_zero_status  VARCHAR                       -- status target net zero (snapshot 2026); NULL = tidak dicakup tracker
);

-- DIMENSION: tahun (grain: 1 tahun)
CREATE TABLE dim_year (
    year  INT PRIMARY KEY                          -- tahun analisis (2013–2024)
);

-- FACT: data hutan, penyebab loss & kebijakan (grain: 1 negara x 1 tahun)
CREATE TABLE fact_forest_country_year (
    fact_id                        SERIAL PRIMARY KEY,                                -- ID unik tiap baris
    country_key                    INT NOT NULL REFERENCES dim_country(country_key),  -- relasi ke negara
    year                           INT NOT NULL REFERENCES dim_year(year),            -- relasi ke tahun
    -- luas lahan & hutan
    land_area_ha                   NUMERIC,           -- luas daratan (ha)
    forest_area_pct                NUMERIC,           -- % daratan berupa hutan
    -- total kehilangan tutupan pohon
    tree_cover_loss_ha             NUMERIC,           -- total loss semua penyebab (ha)
    -- loss per penyebab (KQ3)
    loss_permanent_agriculture_ha  NUMERIC,           -- pertanian/perkebunan permanen
    loss_mining_energy_ha          NUMERIC,           -- tambang & industri energi
    loss_settlements_ha            NUMERIC,           -- permukiman & infrastruktur
    loss_shifting_cultivation_ha   NUMERIC,           -- ladang berpindah
    loss_logging_ha                NUMERIC,           -- penebangan hutan produksi
    loss_wildfire_ha               NUMERIC,           -- kebakaran
    loss_other_natural_ha          NUMERIC,           -- gangguan alam lain
    -- kawasan lindung (KQ1, KQ2)
    protected_area_pct             NUMERIC,           -- % daratan dilindungi
    -- kebijakan lain (KQ4)
    carbon_tax_status              VARCHAR,           -- kategori carbon tax asli dari sumber (disederhanakan jadi ya/tidak saat analisis)
    biodiversity_oda_usd           NUMERIC,           -- dana ODA biodiversitas (USD konstan 2024; judul kolom OWID keliru menyebut "millions")
    CONSTRAINT uq_country_year UNIQUE (country_key, year)   -- grain: 1 negara x 1 tahun
);
