"""Benchmark skalabilitas worker Celery dengan bukti task pada Flower."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import time
import uuid

from sqlalchemy import create_engine, text

from covid_etl.benchmarks.tasks import etl_country
from covid_etl.celery_app import app
from covid_etl.config import BENCHMARK_COUNTRIES, DATA_PROC, POSTGRES_URL
from covid_etl.workers import local_workers


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("Nilai harus lebih besar dari nol.")
    return number


def prepare_tables(engine):
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE IF NOT EXISTS benchmark_jobs ("
                                "run_id TEXT, job_id INTEGER, worker TEXT, rows_out INTEGER, "
                                "PRIMARY KEY (run_id, job_id))"))
        connection.execute(text("CREATE TABLE IF NOT EXISTS benchmark_rows ("
                                "run_id TEXT, job_id INTEGER, iso TEXT, date TIMESTAMP, "
                                "cases DOUBLE PRECISION, deaths DOUBLE PRECISION, "
                                "new_cases_7d DOUBLE PRECISION, "
                                "PRIMARY KEY (run_id, job_id, date))"))


def save_output(output, path):
    baseline = next((row["makespan_s"] for row in output["scenarios"] if row["workers"] == 1), None)
    for row in output["scenarios"]:
        row["speedup"] = round(baseline / row["makespan_s"], 3) if baseline else None
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name("." + path.name + ".tmp")
    temporary.write_text(json.dumps(output, indent=2, ensure_ascii=False), encoding="utf-8")
    temporary.replace(path)


def run(args):
    engine = create_engine(POSTGRES_URL, pool_pre_ping=True)
    output = {"waktu": datetime.now(timezone.utc).isoformat(),
              "experiment": "worker_scaling", "mode": args.mode,
              "db_backend": engine.dialect.name, "jobs_per_scenario": args.jobs,
              "demo_delay_s": args.demo_delay, "capture_hold_s": args.capture_hold,
              "timing": "publish pertama sampai seluruh result diterima; startup worker dan capture_hold dikecualikan",
              "complete": False, "scenarios": []}
    path = DATA_PROC / args.output
    try:
        prepare_tables(engine)
        with app.connection_for_write() as connection:
            connection.ensure_connection(max_retries=0)
        for count in args.workers:
            run_id = f"scaling_w{count}_{uuid.uuid4().hex[:12]}"
            queue = f"benchmark.{run_id}"
            results = []
            completed = False
            try:
                with local_workers(count, queue, run_id, args.timeout) as names:
                    with engine.begin() as connection:
                        connection.execute(text("INSERT INTO benchmark_jobs (run_id, job_id) VALUES (:r, :j)"),
                                           [{"r": run_id, "j": index} for index in range(args.jobs)])
                    print(f"[BENCHMARK] {count} worker online; http://localhost:5555", flush=True)
                    started = time.perf_counter()
                    for index in range(args.jobs):
                        iso = "IDN" if args.mode == "replay" else BENCHMARK_COUNTRIES[index % len(BENCHMARK_COUNTRIES)]
                        results.append(etl_country.apply_async(
                            args=[run_id, index, iso, args.mode, args.demo_delay],
                            queue=queue, routing_key=queue))
                    deadline = time.monotonic() + args.timeout
                    records = [result.get(timeout=max(.1, deadline - time.monotonic())) for result in results]
                    elapsed = time.perf_counter() - started
                    if len({record["job_id"] for record in records}) != args.jobs:
                        raise RuntimeError("Jumlah job unik tidak sesuai dengan job yang dikirim.")
                    with engine.connect() as connection:
                        rows = connection.execute(text("SELECT COUNT(*) FROM benchmark_rows WHERE run_id=:r"),
                                                  {"r": run_id}).scalar_one()
                    if rows != sum(record["rows_out"] for record in records):
                        raise RuntimeError("Jumlah baris PostgreSQL tidak sesuai dengan result task.")
                    scenario = {"run_id": run_id, "workers": count, "worker_names": names,
                                "jobs_done": len(records), "rows_verified": rows,
                                "makespan_s": round(elapsed, 4), "jobs_per_s": round(args.jobs / elapsed, 4),
                                "jobs_per_worker": dict(Counter(record["worker"] for record in records)),
                                "tasks": records}
                    output["scenarios"].append(scenario)
                    completed = True
                    save_output(output, path)
                    print(json.dumps({key: value for key, value in scenario.items() if key != "tasks"}), flush=True)
                    if args.capture_hold:
                        print(f"[CAPTURE] Worker tetap Online selama {args.capture_hold:g} detik.", flush=True)
                        time.sleep(args.capture_hold)
            finally:
                if completed:
                    for result in results:
                        result.forget()
                    with app.connection_for_write() as connection:
                        connection.channel().queue_delete(queue=queue)
        output["complete"] = True
        save_output(output, path)
        print(f"Hasil tersimpan di {path}", flush=True)
        return output
    finally:
        engine.dispose()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=positive, default=24)
    parser.add_argument("--workers", type=positive, nargs="+", default=[1, 2, 4])
    parser.add_argument("--mode", choices=["live", "replay"], default="replay")
    parser.add_argument("--capture-hold", type=float, default=30)
    parser.add_argument("--demo-delay", type=float, default=0,
                        help="jeda per task untuk capture STARTED; hasil hanya untuk demonstrasi")
    parser.add_argument("--timeout", type=positive, default=300)
    parser.add_argument("--output", default="benchmark.json")
    args = parser.parse_args()
    if args.capture_hold < 0 or args.demo_delay < 0:
        parser.error("Durasi jeda tidak boleh negatif.")
    if Path(args.output).name != args.output or not args.output.endswith(".json"):
        parser.error("Output harus berupa nama file .json di data/processed.")
    if args.demo_delay and args.output == "benchmark.json":
        parser.error("Gunakan --output benchmark_demo.json untuk demonstrasi dengan jeda.")
    run(args)


if __name__ == "__main__":
    main()
