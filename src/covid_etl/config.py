"""Konfigurasi terpusat pipeline ETL COVID-19.
Host/kredensial dibaca dari environment variable (atau berkas .env di root repo),
sehingga kode yang sama jalan di laptop (localhost) maupun di container docker
(RABBIT_HOST=rabbitmq, POSTGRES_URL=...@postgres:5432/...).
"""
import os
from pathlib import Path

def _project_root():
    configured = os.getenv("COVID_ETL_ROOT")
    if configured:
        return Path(configured).expanduser().resolve()
    for candidate in (Path.cwd(), *Path.cwd().parents, Path(__file__).resolve().parents[2]):
        if (candidate / "sql" / "schema.sql").exists():
            return candidate
    raise RuntimeError("Jalankan dari folder proyek atau tetapkan COVID_ETL_ROOT.")


BASE_DIR = _project_root()

try:  # opsional: python-dotenv
    from dotenv import load_dotenv
    load_dotenv(BASE_DIR / ".env")
except ImportError:
    pass
DATA_RAW = BASE_DIR / "data" / "raw"
DATA_PROC = BASE_DIR / "data" / "processed"
DATA_DUMP = BASE_DIR / "data" / "datadump"
SQL_DIR = BASE_DIR / "sql"

# --- Sumber data nyata ---
OWID_URL = "https://raw.githubusercontent.com/owid/covid-19-data/master/public/data/owid-covid-data.csv"
OWID_LATEST_URL = "https://raw.githubusercontent.com/owid/covid-19-data/master/public/data/latest/owid-covid-latest.csv"
DISEASESH_HIST_IDN = "https://disease.sh/v3/covid-19/historical/IDN?lastdays=730"
DISEASESH_COUNTRIES = (
    "https://disease.sh/v3/covid-19/countries/"
    "IDN,MYS,SGP,PHL,THA,VNM,USA,IND,CHN,AUS?strict=true"
)
DISEASESH_GLOBAL = "https://disease.sh/v3/covid-19/all"
DISEASESH_VACC_IDN = (
    "https://disease.sh/v3/covid-19/vaccine/coverage/countries/IDN?lastdays=730"
)
WORLDOMETERS_URL = "https://www.worldometers.info/coronavirus/"
KOMPAS_TAG_URL = "https://www.kompas.com/tag/covid-19"
DETIK_RSS_URL = "https://rss.detik.com/index.php/detikcom_nasional"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/122.0 Safari/537.36 "
        "(UAS-KBJ-Unesa-Research/1.0; contact: s2if@unesa.ac.id)"
    )
}

# --- RabbitMQ (topic exchange) ---
RABBIT_HOST = os.getenv("RABBIT_HOST", "localhost")
RABBIT_PORT = int(os.getenv("RABBIT_PORT", "5672"))
RABBIT_USER = os.getenv("RABBIT_USER", "guest")
RABBIT_PASS = os.getenv("RABBIT_PASS", "guest")
EXCHANGE = "covid.tasks"
EXCHANGE_TYPE = "topic"
SOURCES = ("owid", "diseasesh", "scrape")
# EXTRACT_MODE=live   : unduh/scrape ulang dari internet
# EXTRACT_MODE=replay : pakai berkas data/raw terbaru (demo offline / hemat kuota)
EXTRACT_MODE = os.getenv("EXTRACT_MODE", "live")

# --- Database ---
POSTGRES_URL = os.getenv(
    "POSTGRES_URL", "postgresql+psycopg2://covid:covid@localhost:5432/coviddb")
SQLITE_URL = f"sqlite:///{BASE_DIR / 'data' / 'datadump' / 'covid.db'}"
CELERY_RESULT_BACKEND = os.getenv("CELERY_RESULT_BACKEND", "db+" + POSTGRES_URL)
BENCHMARK_COUNTRIES = ["IDN", "MYS", "SGP", "PHL", "THA", "VNM", "USA", "IND", "CHN",
                       "AUS", "JPN", "KOR", "BRA", "GBR", "DEU", "FRA", "ITA", "ESP",
                       "CAN", "MEX", "ZAF", "TUR", "ARG", "NLD"]
HISTORICAL_URL = "https://disease.sh/v3/covid-19/historical/{iso}?lastdays=730"

# Negara fokus (ASEAN + pembanding global)
FOCUS_COUNTRIES = ["Indonesia", "Malaysia", "Singapore", "Philippines",
                   "Thailand", "Vietnam", "United States", "India"]
FOCUS_ISO = ["IDN", "MYS", "SGP", "PHL", "THA", "VNM", "USA", "IND"]
