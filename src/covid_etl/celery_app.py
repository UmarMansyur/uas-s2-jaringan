"""Satu aplikasi Celery untuk pipeline ETL dan benchmark."""
import os
from urllib.parse import quote

from celery import Celery
from kombu import Exchange, Queue

from covid_etl.config import (CELERY_RESULT_BACKEND, EXCHANGE, RABBIT_HOST,
                              RABBIT_PASS, RABBIT_PORT, RABBIT_USER)

broker_url = os.getenv("CELERY_BROKER_URL", (
    f"amqp://{quote(RABBIT_USER, safe='')}:{quote(RABBIT_PASS, safe='')}"
    f"@{RABBIT_HOST}:{RABBIT_PORT}//"))
app = Celery("covid_etl", broker=broker_url, backend=CELERY_RESULT_BACKEND,
             include=["covid_etl.tasks", "covid_etl.benchmarks.tasks"])
exchange = Exchange(EXCHANGE, type="topic", durable=True)
app.conf.update(
    task_queues=(
        Queue("etl.control", exchange, routing_key="control.#"),
        Queue("etl.extract", exchange, routing_key="extract.#"),
        Queue("etl.transform", exchange, routing_key="transform.#"),
        Queue("etl.load", exchange, routing_key="load.#"),
        Queue("etl.finalize", exchange, routing_key="finalize.#"),
        Queue("benchmark.jobs", exchange, routing_key="benchmark.#"),
    ),
    task_routes={
        "covid.extract": {"queue": "etl.extract", "routing_key": "extract.source"},
        "covid.transform": {"queue": "etl.transform", "routing_key": "transform.source"},
        "covid.load": {"queue": "etl.load", "routing_key": "load.source"},
        "covid.finalize": {"queue": "etl.finalize", "routing_key": "finalize.batch"},
        "covid.benchmark.country": {"queue": "benchmark.jobs", "routing_key": "benchmark.country"},
    },
    task_default_queue="etl.control", task_default_exchange=EXCHANGE,
    task_default_exchange_type="topic", task_default_routing_key="control.task",
    task_serializer="json", result_serializer="json", accept_content=["json"],
    task_track_started=True, task_send_sent_event=True, worker_send_task_events=True,
    task_acks_late=True, task_reject_on_worker_lost=True, worker_prefetch_multiplier=1,
    broker_connection_retry_on_startup=True, result_expires=86400,
    timezone="UTC", enable_utc=True,
)

PIPELINE_QUEUES = "etl.control,etl.extract,etl.transform,etl.load,etl.finalize"
