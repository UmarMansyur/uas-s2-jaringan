-- Skema RDBMS COVID-19 aggregator.
-- Kompatibel PostgreSQL 16 (dipakai docker-entrypoint-initdb.d) dan SQLite
-- (load_db.py mengganti "SERIAL PRIMARY KEY" -> "INTEGER PRIMARY KEY AUTOINCREMENT").
-- Hanya memakai sintaks yang dipahami keduanya: DROP VIEW IF EXISTS + CREATE VIEW,
-- CAST(date AS TEXT) untuk mengambil "YYYY-MM".

DROP VIEW IF EXISTS v_covid_monthly;

CREATE TABLE IF NOT EXISTS owid_idn (
    date DATE PRIMARY KEY,
    location VARCHAR(64),
    location_std VARCHAR(16),
    total_cases DOUBLE PRECISION,
    new_cases DOUBLE PRECISION,
    total_deaths DOUBLE PRECISION,
    new_deaths DOUBLE PRECISION,
    cfr_pct DOUBLE PRECISION,
    new_cases_7d DOUBLE PRECISION,
    new_deaths_7d DOUBLE PRECISION,
    sumber VARCHAR(32),
    batch_id VARCHAR(32)
);

CREATE TABLE IF NOT EXISTS diseasesh_idn (
    date DATE PRIMARY KEY,
    new_cases_cum DOUBLE PRECISION,
    new_deaths_cum DOUBLE PRECISION,
    new_recovered_cum DOUBLE PRECISION,
    new_cases_cum_daily DOUBLE PRECISION,
    new_deaths_cum_daily DOUBLE PRECISION,
    new_recovered_cum_daily DOUBLE PRECISION,
    sumber VARCHAR(32),
    batch_id VARCHAR(32)
);

CREATE TABLE IF NOT EXISTS worldometers_snapshot (
    country VARCHAR(128) PRIMARY KEY,
    country_std VARCHAR(64),
    total_cases_num DOUBLE PRECISION,
    total_deaths_num DOUBLE PRECISION,
    total_recovered_num DOUBLE PRECISION,
    cfr_snapshot DOUBLE PRECISION,
    scraped_at TIMESTAMP,
    sumber VARCHAR(32),
    batch_id VARCHAR(32)
);

CREATE TABLE IF NOT EXISTS berita_nlp (
    id SERIAL PRIMARY KEY,
    portal VARCHAR(32),
    title TEXT,
    url TEXT,
    clean TEXT,
    tokens TEXT,
    topik VARCHAR(32),
    sentimen VARCHAR(16),
    sentimen_skor INTEGER,
    batch_id VARCHAR(32)
);

CREATE TABLE IF NOT EXISTS covid_unified (
    date DATE PRIMARY KEY,
    total_cases DOUBLE PRECISION,
    new_cases DOUBLE PRECISION,
    total_deaths DOUBLE PRECISION,
    new_deaths DOUBLE PRECISION,
    cfr_pct DOUBLE PRECISION,
    new_cases_cum DOUBLE PRECISION,
    new_deaths_cum DOUBLE PRECISION,
    selisih_cases DOUBLE PRECISION,
    cocok BOOLEAN,
    batch_id VARCHAR(32)
);

-- Jejak eksekusi pipeline: satu baris per tahap per sumber per batch.
CREATE TABLE IF NOT EXISTS etl_runs (
    id SERIAL PRIMARY KEY,
    batch_id VARCHAR(32),
    stage VARCHAR(16),
    source VARCHAR(32),
    worker VARCHAR(64),
    rows_out INTEGER,
    started_at TIMESTAMP,
    finished_at TIMESTAMP,
    duration_s DOUBLE PRECISION,
    status VARCHAR(16),
    detail TEXT
);

CREATE VIEW v_covid_monthly AS
SELECT substr(CAST(date AS TEXT), 1, 7) AS bulan,
       MAX(total_cases) - MIN(total_cases) AS kasus_baru,
       MAX(total_deaths) - MIN(total_deaths) AS kematian_baru,
       AVG(cfr_pct) AS cfr_rata
FROM owid_idn GROUP BY 1;
