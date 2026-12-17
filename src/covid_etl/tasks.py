"""Task ETL dan workflow chain/chord yang terlihat pada Flower."""
from datetime import datetime, timezone
import time
import uuid
import json

import pandas as pd
from sqlalchemy import text

from celery import Task, chain, chord

from covid_etl.celery_app import app
from covid_etl.config import DATA_PROC, SOURCES
from covid_etl.pipeline import database, extract, transform


class LoggedTask(Task):
    """Celery menyimpan kegagalan task; etl_runs menyimpan detail operasional."""

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        payload = next((item for item in args if isinstance(item, dict)), {})
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        database.log_run(database.get_engine(), batch_id=payload.get("batch_id"),
                         stage=self.name.rsplit(".", 1)[-1], source=payload.get("source"),
                         worker=self.request.hostname, started_at=now, finished_at=now,
                         duration_s=0, status="error", detail=f"{task_id}: {exc}")


def _run_stage(task, payload, stage, operation, rows=None):
    started = datetime.now(timezone.utc).replace(tzinfo=None)
    clock = time.perf_counter()
    value = operation()
    count = rows(value) if rows else None
    database.log_run(database.get_engine(), batch_id=payload["batch_id"], stage=stage,
                     source=payload["source"], worker=task.request.hostname,
                     rows_out=count, started_at=started,
                     finished_at=datetime.now(timezone.utc).replace(tzinfo=None),
                     duration_s=round(time.perf_counter() - clock, 4), status="ok",
                     detail=f"task_id={task.request.id}")
    return value


@app.task(bind=True, base=LoggedTask, name="covid.extract")
def extract_source(self, payload):
    files = _run_stage(self, payload, "extract", lambda: extract.run_source(
        payload["source"], mode=payload["mode"], stamp=payload["batch_id"]))
    return {**payload, "files": {key: value for key, value in files.items()
                                 if isinstance(value, str) and value.endswith(".csv")}}


@app.task(bind=True, base=LoggedTask, name="covid.transform")
def transform_source(self, payload):
    tables = _run_stage(self, payload, "transform", lambda: transform.run_source(
        payload["source"], payload["files"], payload["batch_id"]))
    return {**payload, "tables": tables}


def _load_tables(task, payload):
    counts = {}
    for table, path in payload["tables"].items():
        counts[table] = _run_stage(task, {**payload, "source": table}, "load",
                                  lambda: database.load_table(database.get_engine(), path, table),
                                  rows=lambda value: value)
    return {**payload, "rows": counts}


@app.task(bind=True, base=LoggedTask, name="covid.load")
def load_source(self, payload):
    return _load_tables(self, payload)


@app.task(bind=True, base=LoggedTask, name="covid.finalize")
def finalize_batch(self, completed, payload):
    """Chord memanggil join setelah ketiga chain sumber berhasil dimuat."""
    source_tables = {name: path for item in completed for name, path in item["tables"].items()}
    unified = {**payload, "source": "unified"}
    tables = _run_stage(self, unified, "transform", lambda: transform.run_source(
        "unified", {"owid_idn": source_tables["owid_idn"],
                    "diseasesh_idn": source_tables["diseasesh_idn"]}, payload["batch_id"]))
    counts = _load_tables(self, {**unified, "tables": tables})
    database.archive(payload["batch_id"], source_path=tables["covid_unified"])
    summary = transform.write_summary(payload["batch_id"])
    stages = pd.read_sql(text("SELECT stage, source, rows_out, duration_s, status, worker "
                              "FROM etl_runs WHERE batch_id=:batch ORDER BY id"),
                         database.get_engine(), params={"batch": payload["batch_id"]})
    result = {"batch_id": payload["batch_id"], "mode": payload["mode"],
              "sources": {item["source"]: item["rows"] for item in completed},
              "unified_rows": counts["rows"]["covid_unified"], "summary": summary,
              "stages": stages.astype(object).where(pd.notna(stages), None).to_dict("records")}
    temporary = DATA_PROC / f".pipeline.{uuid.uuid4().hex}.tmp"
    temporary.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    temporary.replace(DATA_PROC / "pipeline.json")
    return result


def submit_batch(mode="replay", batch_id=None):
    database.get_engine()  # Siapkan skema sebelum worker bekerja secara paralel.
    batch_id = batch_id or datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:8]
    payload = {"batch_id": batch_id, "mode": mode}
    workflows = [chain(extract_source.s({**payload, "source": source}),
                       transform_source.s(), load_source.s()) for source in SOURCES]
    return batch_id, chord(workflows)(finalize_batch.s(payload))
