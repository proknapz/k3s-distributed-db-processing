"""PostgreSQL integration tests for stage-aware claiming.

Set DBP_TEST_DSN to a disposable PostgreSQL database to run these tests. They
create and drop an isolated schema and never touch the default application schema.
"""
import os
import threading
import time
import unittest
import uuid
from contextlib import closing

import psycopg2
from psycopg2.extras import Json

from app.dbp import worker
from app.dbp import processing
from app.dbp import api
from app.dbp.db import SCHEMA


DSN = os.getenv("DBP_TEST_DSN")


class PipelinePlanTests(unittest.TestCase):
    def test_stage_order_and_selected_job_prefixes(self):
        self.assertEqual(processing.stages_for("full_pipeline"), list(processing.STAGE_ORDER))
        self.assertEqual(processing.stages_for("statistics"),
                         ["validate", "clean", "dedupe", "stats"])
        self.assertEqual(processing.stages_for("join"), ["validate", "clean", "join"])
        self.assertEqual(processing.STAGE_DEPENDENCIES["report"], ("sort",))


@unittest.skipUnless(DSN, "set DBP_TEST_DSN to run PostgreSQL integration tests")
class StageClaimTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.schema = "dbp_test_" + uuid.uuid4().hex
        admin = psycopg2.connect(DSN)
        admin.autocommit = True
        with admin.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{cls.schema}"')
        admin.close()
        cls.admin = psycopg2.connect(DSN, options=f"-c search_path={cls.schema}")
        with cls.admin, cls.admin.cursor() as cur:
            cur.execute(SCHEMA)
            cur.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS failing_stage TEXT")
            cur.execute("ALTER TABLE tasks ADD COLUMN IF NOT EXISTS stage TEXT NOT NULL DEFAULT 'legacy'")
            cur.execute("ALTER TABLE tasks ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'partition'")

    @classmethod
    def tearDownClass(cls):
        cls.admin.close()
        admin = psycopg2.connect(DSN)
        admin.autocommit = True
        with admin.cursor() as cur:
            cur.execute(f'DROP SCHEMA "{cls.schema}" CASCADE')
        admin.close()

    def setUp(self):
        with self.admin, self.admin.cursor() as cur:
            cur.execute("TRUNCATE jobs CASCADE")
        self.old_stage, self.old_attempts = worker.STAGE, worker.MAX_ATTEMPTS
        worker.STAGE, worker.MAX_ATTEMPTS = "clean", 3

    def tearDown(self):
        worker.STAGE, worker.MAX_ATTEMPTS = self.old_stage, self.old_attempts

    def connect(self):
        return psycopg2.connect(DSN, options=f"-c search_path={self.schema}")

    def job(self):
        with self.admin, self.admin.cursor() as cur:
            cur.execute("INSERT INTO jobs (type) VALUES ('pipeline') RETURNING id")
            return cur.fetchone()[0]

    def stage(self, job_id, name, deps=()):
        with self.admin, self.admin.cursor() as cur:
            cur.execute("INSERT INTO stage_runs (job_id, stage, depends_on) VALUES (%s, %s, %s)",
                        (job_id, name, list(deps)))

    def task(self, job_id, stage, idx, kind="partition"):
        with self.admin, self.admin.cursor() as cur:
            cur.execute("INSERT INTO tasks (job_id, stage, kind, idx, payload) "
                        "VALUES (%s, %s, %s, %s, '{}') RETURNING id", (job_id, stage, kind, idx))
            return cur.fetchone()[0]

    def test_downstream_blocked_until_upstream_completed(self):
        job = self.job()
        self.stage(job, "validate")
        self.stage(job, "clean", ("validate",))
        self.task(job, "validate", 0)
        downstream = self.task(job, "clean", 0)
        with closing(self.connect()) as conn:
            self.assertIsNone(worker.claim(conn))
        with self.admin, self.admin.cursor() as cur:
            cur.execute("UPDATE stage_runs SET status = 'completed' WHERE job_id = %s AND stage = 'validate'", (job,))
        with closing(self.connect()) as conn:
            self.assertEqual(worker.claim(conn)[0], downstream)

    def test_reduce_waits_for_all_partition_tasks(self):
        job = self.job()
        self.stage(job, "stats")
        first = self.task(job, "stats", 0)
        p2 = self.task(job, "stats", 1)
        reduce_id = self.task(job, "stats", 2, "reduce")
        worker.STAGE = "stats"
        with closing(self.connect()) as conn:
            self.assertNotEqual(worker.claim(conn)[0], reduce_id)
        with self.admin, self.admin.cursor() as cur:
            cur.execute("UPDATE tasks SET status = 'done' WHERE id IN (%s, %s)", (first, p2))
        with closing(self.connect()) as conn:
            self.assertEqual(worker.claim(conn)[0], reduce_id)

    def test_concurrent_claims_do_not_duplicate_a_task(self):
        job = self.job()
        self.stage(job, "clean")
        task_id = self.task(job, "clean", 0)
        barrier = threading.Barrier(2)
        answers = []

        def claim_once():
            conn = self.connect()
            barrier.wait()
            answers.append(worker.claim(conn))
            conn.close()

        threads = [threading.Thread(target=claim_once) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(sum(answer is not None for answer in answers), 1)
        self.assertEqual(next(answer[0] for answer in answers if answer), task_id)

    def test_permanent_failure_records_stage_and_fails_job(self):
        job = self.job()
        self.stage(job, "clean")
        task_id = self.task(job, "clean", 0)
        with self.admin, self.admin.cursor() as cur:
            cur.execute("UPDATE tasks SET status = 'running', attempts = 3 WHERE id = %s", (task_id,))
        with closing(self.connect()) as conn:
            worker.fail(conn, task_id, job, "bad input")
        with self.admin.cursor() as cur:
            cur.execute("SELECT status, failing_stage FROM jobs WHERE id = %s", (job,))
            self.assertEqual(cur.fetchone(), ("failed", "clean"))
            cur.execute("SELECT status FROM stage_runs WHERE job_id = %s AND stage = 'clean'", (job,))
            self.assertEqual(cur.fetchone()[0], "failed")
        worker.STAGE = "report"
        with closing(self.connect()) as conn:
            self.assertIsNone(worker.claim(conn))

    def test_stale_task_at_attempt_limit_fails_its_stage_and_job(self):
        job = self.job()
        self.stage(job, "clean")
        task_id = self.task(job, "clean", 0)
        with self.admin, self.admin.cursor() as cur:
            cur.execute("UPDATE tasks SET status = 'running', attempts = 3, "
                        "claimed_at = now() - interval '10 minutes' WHERE id = %s", (task_id,))
        with closing(self.connect()) as conn:
            worker.requeue_stale(conn)
        with self.admin.cursor() as cur:
            cur.execute("SELECT status, failing_stage FROM jobs WHERE id = %s", (job,))
            self.assertEqual(cur.fetchone(), ("failed", "clean"))
            cur.execute("SELECT status FROM tasks WHERE id = %s", (task_id,))
            self.assertEqual(cur.fetchone()[0], "failed")

    def test_stage_outputs_are_consumed_and_retry_is_idempotent(self):
        job = self.job()
        with self.admin, self.admin.cursor() as cur:
            cur.execute("INSERT INTO records (category, key, value) VALUES "
                        "(' Group ', ' a ', 1), ('group', 'A', 3), ('group', 'b', 100) "
                        "RETURNING id")
            ids = [row[0] for row in cur.fetchall()]
        payload = {"lo": min(ids), "hi": max(ids), "idx": 0}

        def run(stage, data=payload, params=None):
            with closing(self.connect()) as conn:
                result = processing.run_stage(stage, job, params or {}, data, conn)
                conn.commit()
                return result

        run("validate")
        run("validate")  # retry the same deterministic partition
        with self.admin.cursor() as cur:
            cur.execute("SELECT count(*) FROM stage_records WHERE job_id=%s AND stage='validate'", (job,))
            self.assertEqual(cur.fetchone()[0], 3)
        run("clean")
        run("clean")
        run("dedupe", {"part": 0, "parts": 1})
        run("stats")
        with closing(self.connect()) as conn:
            processing.reduce_stage("stats", job, {}, conn)
            conn.commit()
        run("anomaly", params={"z_threshold": 0.5})
        run("sort")
        with closing(self.connect()) as conn:
            processing.reduce_stage("sort", job, {}, conn)
            conn.commit()
        with closing(self.connect()) as conn:
            result = processing.reduce_stage("report", job, {}, conn)
            conn.commit()
        self.assertEqual(result["total_unique_rows"], 2)
        self.assertIn("top_rows", result)
        with self.admin.cursor() as cur:
            cur.execute("SELECT count(*) FROM stage_outputs WHERE job_id=%s AND stage='anomaly' "
                        "AND output_key LIKE 'anomaly:%%'", (job,))
            self.assertGreater(cur.fetchone()[0], 0)

    def test_api_creates_full_pipeline_tasks_and_exposes_stage_progress(self):
        with self.admin, self.admin.cursor() as cur:
            cur.execute("INSERT INTO records (category, key, value) VALUES "
                        "('a', 'one', 1), ('b', 'two', 2), ('c', 'three', 3)")
        original_connect = api.connect
        api.connect = self.connect
        try:
            created = api.create_job(api.JobRequest(
                type="full_pipeline", params={"chunk_size": 1000, "partitions": 3}))
            detail = api.get_job(created["id"])
        finally:
            api.connect = original_connect
        self.assertEqual(detail["status"], "queued")
        self.assertEqual([stage["stage"] for stage in detail["stages"]], list(processing.STAGE_ORDER))
        self.assertTrue(all(stage["status"] == "queued" for stage in detail["stages"]))
        self.assertTrue(all(stage["total_tasks"] > 0 for stage in detail["stages"]))
        with self.admin.cursor() as cur:
            cur.execute("SELECT count(*) FROM tasks WHERE job_id=%s AND stage='report' AND kind='reduce'",
                        (created["id"],))
            self.assertEqual(cur.fetchone()[0], 1)
            cur.execute("SELECT depends_on FROM stage_runs WHERE job_id=%s AND stage='anomaly'",
                        (created["id"],))
            self.assertEqual(cur.fetchone()[0], ["stats"])

    def test_last_stage_completion_finishes_the_job_with_results(self):
        job = self.job()
        self.stage(job, "validate")
        with self.admin, self.admin.cursor() as cur:
            cur.execute("INSERT INTO records (category, key, value) VALUES ('x', 'y', 4) RETURNING id")
            record_id = cur.fetchone()[0]
        task_id = self.task(job, "validate", 0)
        with self.admin, self.admin.cursor() as cur:
            cur.execute("UPDATE tasks SET payload=%s WHERE id=%s",
                        (Json({"lo": record_id, "hi": record_id, "idx": 0}), task_id))
        worker.STAGE = "validate"
        conn = self.connect()
        claimed = worker.claim(conn)
        self.assertEqual(claimed[0], task_id)
        result = processing.run_stage("validate", job, {}, claimed[-1], conn)
        worker.complete(conn, task_id, result, time.monotonic())
        conn.close()
        with self.admin.cursor() as cur:
            cur.execute("SELECT status, result FROM jobs WHERE id=%s", (job,))
            status, final = cur.fetchone()
        self.assertEqual(status, "completed")
        self.assertEqual(final["validate"]["accepted_rows"], 1)

    def test_dataset_setup_is_seeded_and_does_not_create_worker_tasks(self):
        original_connect = api.connect
        api.connect = self.connect
        try:
            first = api.generate_dataset(api.DatasetRequest(rows=12, seed=917))
            with self.admin.cursor() as cur:
                cur.execute("SELECT category, key, value FROM records ORDER BY id")
                rows1 = cur.fetchall()
            self.admin.commit()
            second = api.generate_dataset(api.DatasetRequest(rows=12, seed=917))
        finally:
            api.connect = original_connect
        with self.admin.cursor() as cur:
            cur.execute("SELECT category, key, value FROM records ORDER BY id")
            rows2 = cur.fetchall()
            cur.execute("SELECT status FROM jobs WHERE id=%s", (first["id"],))
            first_status = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM tasks WHERE job_id IN (%s, %s)",
                        (first["id"], second["id"]))
            seed_tasks = cur.fetchone()[0]
        self.assertEqual(first["status"], "completed")
        self.assertEqual(first_status, "completed")
        self.assertEqual(rows1, rows2)
        self.assertEqual(seed_tasks, 0)

    def test_schema_upgrade_adds_stage_columns_before_the_claim_index(self):
        schema = "legacy_test_" + uuid.uuid4().hex
        admin = psycopg2.connect(DSN)
        admin.autocommit = True
        with admin.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{schema}"')
        admin.close()
        conn = psycopg2.connect(DSN, options=f"-c search_path={schema}")
        try:
            with conn, conn.cursor() as cur:
                cur.execute("""CREATE TABLE jobs (
                    id SERIAL PRIMARY KEY, type TEXT NOT NULL,
                    params JSONB NOT NULL DEFAULT '{}', status TEXT NOT NULL DEFAULT 'queued',
                    result JSONB, error TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ)""")
                cur.execute("""CREATE TABLE tasks (
                    id BIGSERIAL PRIMARY KEY, job_id INTEGER NOT NULL REFERENCES jobs(id),
                    idx INTEGER NOT NULL, payload JSONB NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                    worker TEXT, node TEXT, claimed_at TIMESTAMPTZ, finished_at TIMESTAMPTZ,
                    duration_ms INTEGER, result JSONB, error TEXT)""")
                cur.execute(SCHEMA)
                cur.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS failing_stage TEXT")
                cur.execute("ALTER TABLE tasks ADD COLUMN IF NOT EXISTS stage TEXT NOT NULL DEFAULT 'legacy'")
                cur.execute("ALTER TABLE tasks ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'partition'")
                cur.execute("CREATE INDEX IF NOT EXISTS tasks_claim_idx ON tasks (stage, status, id)")
                cur.execute("SELECT stage, kind FROM tasks LIMIT 0")
        finally:
            conn.close()
            admin = psycopg2.connect(DSN)
            admin.autocommit = True
            with admin.cursor() as cur:
                cur.execute(f'DROP SCHEMA "{schema}" CASCADE')
            admin.close()

    def test_full_pipeline_runs_through_each_stage_and_completes(self):
        original_connect = api.connect
        api.connect = self.connect
        try:
            api.generate_dataset(api.DatasetRequest(rows=30, seed=20))
            created = api.create_job(api.JobRequest(
                type="full_pipeline", params={"chunk_size": 1000, "partitions": 2}))
        finally:
            api.connect = original_connect

        conn = self.connect()
        try:
            for stage in processing.STAGE_ORDER:
                worker.STAGE = stage
                while True:
                    task = worker.claim(conn)
                    if task is None:
                        break
                    task_id, job_id, _job_type, params, kind, payload = task
                    started = time.monotonic()
                    if kind == "reduce":
                        result = processing.reduce_stage(stage, job_id, params, conn)
                    else:
                        result = processing.run_stage(stage, job_id, params, payload, conn)
                    worker.complete(conn, task_id, result, started)
        finally:
            conn.close()

        with self.admin.cursor() as cur:
            cur.execute("SELECT status, result FROM jobs WHERE id=%s", (created["id"],))
            status, result = cur.fetchone()
            cur.execute("SELECT count(*) FROM stage_runs WHERE job_id=%s AND status='completed'",
                        (created["id"],))
            completed_stages = cur.fetchone()[0]
        self.assertEqual(status, "completed")
        self.assertEqual(completed_stages, len(processing.STAGE_ORDER))
        self.assertIn("report", result)

if __name__ == "__main__":
    unittest.main()
