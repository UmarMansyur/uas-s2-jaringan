"""Pengelolaan proses worker lokal untuk demo dan benchmark."""
from contextlib import contextmanager
import os
import subprocess
import sys
import time

from covid_etl.celery_app import app
from covid_etl.config import BASE_DIR, DATA_PROC


@contextmanager
def local_workers(count, queues, prefix, timeout=60):
    # Inisialisasi backend sekali sebelum beberapa worker memakai tabel result.
    app.backend
    folder = DATA_PROC / "logs"
    folder.mkdir(parents=True, exist_ok=True)
    processes, handles = [], []
    names = [f"{prefix}-{index + 1}@local" for index in range(count)]
    try:
        for name in names:
            handle = (folder / f"{name.split('@')[0]}.log").open("w")
            handles.append(handle)
            processes.append(subprocess.Popen([
                sys.executable, "-m", "celery", "-A", "covid_etl.celery_app:app",
                "worker", "--pool=solo", "--concurrency=1", "-E",
                "--hostname", name, "-Q", queues, "--loglevel=INFO",
            ], cwd=BASE_DIR, stdout=handle, stderr=subprocess.STDOUT,
                env={**os.environ, "PYTHONUNBUFFERED": "1"}))
        deadline = time.monotonic() + timeout
        ready = set()
        while len(ready) < count:
            if any(process.poll() is not None for process in processes):
                raise RuntimeError(f"Worker gagal. Periksa {folder}.")
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Worker belum siap. Periksa {folder}.")
            ready.update(name for reply in app.control.ping(destination=names, timeout=1)
                         for name in reply)
        yield names
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        for handle in handles:
            handle.close()
