"""Load (Feeder): dump hasil transform ke RDBMS + arsip CSV.

- Target utama PostgreSQL (docker compose); fallback otomatis ke SQLite
  data/datadump/covid.db bila Postgres tidak terjangkau.
- Skema dibuat dari sql/schema.sql dan TIDAK di-drop saat load: tiap tabel
  dikosongkan lalu diisi ulang (DELETE + INSERT) dalam satu transaksi, sehingga
  primary key, tipe kolom, dan view v_covid_monthly tetap utuh.
- Setiap eksekusi tahap pipeline dicatat di tabel etl_runs.
Fungsi load_table / log_run dipanggil load worker (covid_etl.tasks).
Jalankan (batch): python3 -m covid_etl.pipeline.database
"""
import shutil
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, inspect, text

from covid_etl.config import DATA_DUMP, DATA_PROC, POSTGRES_URL, SQL_DIR, SQLITE_URL

DATA_DUMP.mkdir(parents=True, exist_ok=True)

# tabel tujuan -> nama berkas stabil di data/processed
TABLE_FILES = {
    "owid_idn": "owid_idn_clean.csv",
    "diseasesh_idn": "diseasesh_idn_clean.csv",
    "worldometers_snapshot": "worldometers_clean.csv",
    "berita_nlp": "berita_nlp.csv",
    "covid_unified": "covid_unified.csv",
}
DATE_COLS = {"date", "scraped_at", "started_at", "finished_at"}

_ENGINE = None
_ENGINE_LOCK = threading.Lock()


def pick_engine(verbose=True):
    for name, url in (("postgres", POSTGRES_URL), ("sqlite", SQLITE_URL)):
        try:
            kw = {"connect_args": {"timeout": 30}} if name == "sqlite" else {}
            eng = create_engine(url, pool_pre_ping=True, **kw)
            with eng.connect() as c:
                c.execute(text("SELECT 1"))
            if verbose:
                print(f"[Load] memakai {name}: {url.split('@')[-1]}", flush=True)
            return eng, name
        except Exception as e:
            if verbose:
                print(f"[Load] {name} tidak tersedia: {str(e)[:120]}", flush=True)
    raise RuntimeError("Tidak ada database yang bisa dipakai")


def ensure_schema(eng):
    sql = (SQL_DIR / "schema.sql").read_text(encoding="utf-8")
    if eng.dialect.name == "sqlite":
        sql = sql.replace("SERIAL PRIMARY KEY", "INTEGER PRIMARY KEY AUTOINCREMENT")
    stmts = [s.strip() for s in sql.split(";")]
    stmts = [s for s in stmts
             if s and not all(l.strip().startswith("--") or not l.strip()
                              for l in s.splitlines())]
    with eng.begin() as c:
        for stmt in stmts:
            c.execute(text(stmt))


def get_engine():
    """Engine bersama satu proses (dipakai banyak thread worker)."""
    global _ENGINE
    with _ENGINE_LOCK:
        if _ENGINE is None:
            eng, _ = pick_engine()
            ensure_schema(eng)
            _ENGINE = eng
        return _ENGINE


def _table_columns(eng, table):
    return [c["name"] for c in inspect(eng).get_columns(table)]


def load_table(eng, csv_path, table):
    """Ganti isi `table` dengan isi CSV secara atomik. Return jumlah baris."""
    df = pd.read_csv(csv_path)
    cols = [c for c in _table_columns(eng, table) if c in df.columns]
    df = df[cols]
    for c in DATE_COLS & set(cols):
        df[c] = pd.to_datetime(df[c], errors="coerce", utc=True).dt.tz_localize(None)
    if "cocok" in df.columns:  # True/False/kosong -> bool/None
        df["cocok"] = df["cocok"].map({True: True, False: False,
                                       "True": True, "False": False})
    df = df.astype(object).where(df.notna(), None)
    with eng.begin() as c:
        if eng.dialect.name == "postgresql":
            # cegah dua load worker mengisi tabel yang sama bersamaan
            c.execute(text(f"LOCK TABLE {table} IN EXCLUSIVE MODE"))
        c.execute(text(f"DELETE FROM {table}"))
        if len(df):
            df.to_sql(table, c, if_exists="append", index=False, chunksize=2000,
                      method="multi")
        n = c.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar()
    print(f"  {table}: {n:,} baris <- {Path(csv_path).name}", flush=True)
    return n


def log_run(eng, **row):
    """Catat satu eksekusi tahap pipeline ke tabel etl_runs."""
    keys = ["batch_id", "stage", "source", "worker", "rows_out", "started_at",
            "finished_at", "duration_s", "status", "detail"]
    vals = {k: row.get(k) for k in keys}
    with eng.begin() as c:
        c.execute(text(f"INSERT INTO etl_runs ({', '.join(keys)}) VALUES "
                       f"({', '.join(':' + k for k in keys)})"), vals)


def archive(batch_id=None, source_path=None):
    """Salin hasil gabungan final ke data/datadump (arsip)."""
    src = Path(source_path) if source_path else DATA_PROC / "covid_unified.csv"
    if src.exists():
        temporary = DATA_DUMP / f".covid_unified.{uuid.uuid4().hex}.tmp"
        shutil.copyfile(src, temporary)
        temporary.replace(DATA_DUMP / "covid_unified_final.csv")
        if batch_id:
            shutil.copyfile(src, DATA_DUMP / f"covid_unified_{batch_id}.csv")


if __name__ == "__main__":
    t0 = time.time()
    eng = get_engine()
    hasil = {}
    for table, fname in TABLE_FILES.items():
        t1 = datetime.now(timezone.utc)
        n = load_table(eng, DATA_PROC / fname, table)
        hasil[table] = n
        log_run(eng, batch_id="manual", stage="load", source=table,
                worker="pipeline.database", rows_out=n, started_at=t1,
                finished_at=datetime.now(timezone.utc),
                duration_s=(datetime.now(timezone.utc) - t1).total_seconds(),
                status="ok")
    archive()
    hasil["backend"] = eng.dialect.name
    hasil["elapsed_s"] = round(time.time() - t0, 2)
    print(f"[Load] SELESAI {hasil}", flush=True)
