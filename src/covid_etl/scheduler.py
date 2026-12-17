"""Scheduler periodik yang mengirim workflow ETL ke Celery."""
import argparse
from contextlib import nullcontext
from datetime import datetime, timezone
import json
import time
import uuid

from covid_etl.celery_app import PIPELINE_QUEUES
from covid_etl.config import DATA_PROC, EXTRACT_MODE
from covid_etl.tasks import submit_batch
from covid_etl.workers import local_workers


def run(interval=300, cycles=1, mode=EXTRACT_MODE, wait=False, timeout=600):
    DATA_PROC.mkdir(parents=True, exist_ok=True)
    batches = []
    for index in range(cycles):
        started = time.monotonic()
        batch_id, result = submit_batch(mode)
        record = {"batch_id": batch_id, "task_id": result.id, "cycle": index + 1,
                  "mode": mode, "scheduled_at": datetime.now(timezone.utc).isoformat()}
        with (DATA_PROC / "schedule_log.jsonl").open("a") as output:
            output.write(json.dumps(record) + "\n")
        print(json.dumps(record), flush=True)
        if wait:
            completed = result.get(timeout=timeout)
            record["unified_rows"] = completed["unified_rows"]
            print(f"[ETL] batch={batch_id} selesai; unified={completed['unified_rows']} baris", flush=True)
        batches.append(record)
        if index + 1 < cycles:
            time.sleep(max(0, interval - (time.monotonic() - started)))
    return batches


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interval", type=float, default=300)
    parser.add_argument("--cycles", type=int, default=1)
    parser.add_argument("--mode", choices=["live", "replay"], default=EXTRACT_MODE)
    parser.add_argument("--wait", action="store_true", help="tunggu setiap batch selesai")
    parser.add_argument("--with-worker", action="store_true", help="jalankan worker Celery lokal untuk demo")
    parser.add_argument("--timeout", type=float, default=600)
    args = parser.parse_args()
    if args.interval <= 0 or args.cycles < 1 or args.timeout <= 0:
        parser.error("Interval, cycles, dan timeout harus lebih besar dari nol.")
    context = local_workers(1, PIPELINE_QUEUES, f"etl-demo-{uuid.uuid4().hex[:8]}") if args.with_worker else nullcontext()
    with context:
        run(args.interval, args.cycles, args.mode, args.wait or args.with_worker, args.timeout)


if __name__ == "__main__":
    main()
