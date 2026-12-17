"""Uji integrasi pada RabbitMQ dan PostgreSQL asli.

Jalankan: RUN_CELERY_INTEGRATION=1 python -m unittest discover -s tests -v
"""
import os
import time
import unittest
import uuid

import pandas as pd
from celery import chain
from sqlalchemy import create_engine, text

from covid_etl.benchmarks.runner import prepare_tables
from covid_etl.benchmarks.tasks import etl_country
from covid_etl.celery_app import app, PIPELINE_QUEUES
from covid_etl.config import DATA_DUMP, POSTGRES_URL
from covid_etl.pipeline import database
from covid_etl.tasks import extract_source, load_source, submit_batch, transform_source
from covid_etl.workers import local_workers


@unittest.skipUnless(os.getenv('RUN_CELERY_INTEGRATION') == '1', 'Memerlukan RabbitMQ dan PostgreSQL pengujian.')
class CeleryWorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = create_engine(POSTGRES_URL)
        database.ensure_schema(cls.engine)
        prepare_tables(cls.engine)
        cls.prefix = 'test-' + uuid.uuid4().hex[:10]
        cls.queue = 'benchmark.' + cls.prefix
        cls.workers = local_workers(2, PIPELINE_QUEUES + ',' + cls.queue, cls.prefix)
        cls.workers.__enter__()

    @classmethod
    def tearDownClass(cls):
        cls.workers.__exit__(None, None, None)
        with app.connection_for_write() as connection:
            connection.channel().queue_delete(queue=cls.queue)
        cls.engine.dispose()

    def test_parallel_batches_keep_their_own_archives(self):
        pending = [submit_batch('replay') for _ in range(2)]
        for batch_id, task in pending:
            result = task.get(timeout=180)
            archive = pd.read_csv(DATA_DUMP / f'covid_unified_{batch_id}.csv')
            self.assertEqual(set(archive.batch_id), {batch_id})
            self.assertEqual(len(archive), result['unified_rows'])
            self.assertGreater(result['unified_rows'], 0)
            self.assertEqual(result['summary']['batch_id'], batch_id)
            self.assertEqual(len(result['stages']), 12)
            self.assertTrue(all(row['status'] == 'ok' for row in result['stages']))
            task.forget()

    def test_duplicate_job_does_not_duplicate_rows(self):
        run_id = self.prefix + '-duplicate'
        with self.engine.begin() as connection:
            connection.execute(text('INSERT INTO benchmark_jobs (run_id, job_id) VALUES (:run, 0)'), {'run': run_id})
        tasks = [etl_country.apply_async(args=[run_id, 0, 'IDN', 'replay', 0],
                                        queue=self.queue, routing_key=self.queue) for _ in range(2)]
        records = [task.get(timeout=60) for task in tasks]
        with self.engine.connect() as connection:
            count = connection.execute(text('SELECT COUNT(*) FROM benchmark_rows WHERE run_id=:run'),
                                       {'run': run_id}).scalar_one()
        self.assertEqual(count, records[0]['rows_out'])
        self.assertEqual(records[0]['rows_out'], records[1]['rows_out'])
        self.assertNotEqual(records[0]['task_id'], records[1]['task_id'])
        for task in tasks:
            task.forget()

    def test_failed_extract_stops_the_chain_and_records_error(self):
        batch_id = self.prefix + '-failure'
        payload = {'batch_id': batch_id, 'source': 'unknown', 'mode': 'replay'}
        task = chain(extract_source.s(payload), transform_source.s(), load_source.s()).apply_async()
        with self.assertRaises(ValueError):
            task.get(timeout=30)
        deadline = time.monotonic() + 10
        while True:
            rows = pd.read_sql(text('SELECT stage, status FROM etl_runs WHERE batch_id=:batch'),
                               self.engine, params={'batch': batch_id})
            if len(rows) or time.monotonic() > deadline:
                break
            time.sleep(.1)
        self.assertEqual(list(rows.stage), ['extract'])
        self.assertEqual(list(rows.status), ['error'])
        task.forget()
