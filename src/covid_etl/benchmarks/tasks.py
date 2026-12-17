"""Job ETL benchmark yang mengirim Celery events ke Flower."""
import hashlib
import json
import time

import pandas as pd
from sqlalchemy import create_engine, text

from covid_etl.celery_app import app
from covid_etl.config import DATA_RAW, HEADERS, HISTORICAL_URL, POSTGRES_URL


@app.task(bind=True, name="covid.benchmark.country")
def etl_country(self, run_id, job_id, iso, mode="live", demo_delay=0.0):
    """Worker menyimpan hasil per job secara idempotent pada PostgreSQL."""
    started = time.time()
    source_file = None
    source_sha256 = None
    if mode == "live":
        import requests
        response = requests.get(HISTORICAL_URL.format(iso=iso), headers=HEADERS, timeout=30)
        response.raise_for_status()
        timeline = response.json()["timeline"]
    elif mode == "replay":
        if iso != "IDN":
            raise ValueError("Replay menggunakan arsip historis IDN.")
        files = sorted(DATA_RAW.glob("diseasesh_IDN_history730_*.json"))
        if not files:
            raise FileNotFoundError("Arsip diseasesh_IDN_history730_*.json tidak tersedia.")
        raw = files[-1].read_bytes()
        source_file = files[-1].name
        source_sha256 = hashlib.sha256(raw).hexdigest()
        timeline = json.loads(raw)["timeline"]
    else:
        raise ValueError(f"Mode tidak dikenal: {mode}")
    frame = pd.DataFrame({
        "date": pd.to_datetime(list(timeline["cases"]), format="%m/%d/%y"),
        "cases": list(timeline["cases"].values()),
        "deaths": list(timeline["deaths"].values()),
    }).sort_values("date")
    frame["new_cases_7d"] = frame["cases"].diff().clip(lower=0).rolling(7, min_periods=1).mean()
    frame["run_id"], frame["job_id"], frame["iso"] = run_id, job_id, iso
    engine = create_engine(POSTGRES_URL, pool_pre_ping=True)
    try:
        # Runner membuat tabel sebelum mengirim job. Lock baris dan transaksi
        # mencegah duplikasi jika broker mengirim ulang job yang sama.
        with engine.begin() as connection:
            connection.execute(text("SELECT job_id FROM benchmark_jobs "
                                    "WHERE run_id=:r AND job_id=:j FOR UPDATE"),
                               {"r": run_id, "j": job_id})
            connection.execute(text("DELETE FROM benchmark_rows "
                                    "WHERE run_id=:r AND job_id=:j"),
                               {"r": run_id, "j": job_id})
            frame.to_sql("benchmark_rows", connection, if_exists="append",
                         index=False, method="multi", chunksize=500)
            connection.execute(text("UPDATE benchmark_jobs SET worker=:w, rows_out=:n "
                                    "WHERE run_id=:r AND job_id=:j"),
                               {"r": run_id, "j": job_id, "w": self.request.hostname,
                                "n": len(frame)})
    finally:
        engine.dispose()
    # Jeda demonstrasi dipisahkan dari pengukuran ETL.
    etl_finished = time.time()
    if demo_delay:
        time.sleep(demo_delay)
    return {"run_id": run_id, "job_id": job_id, "iso": iso,
            "worker": self.request.hostname, "task_id": self.request.id,
            "rows_out": len(frame), "started": started, "finished": time.time(),
            "etl_s": etl_finished - started, "demo_delay_s": demo_delay,
            "mode": mode, "source_file": source_file, "source_sha256": source_sha256,
            "redelivered": bool(self.request.delivery_info.get("redelivered"))}
