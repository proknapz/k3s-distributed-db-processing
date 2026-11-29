import os
import time
import traceback

from psycopg2.extras import Json

from . import processing
from .db import connect, init_schema

POD = os.getenv("POD_NAME", "worker-local")
NODE = os.getenv("NODE_NAME", "unknown")
POLL_SECONDS = float(os.getenv("POLL_SECONDS", "1"))
STAGE = os.getenv("STAGE", "legacy")
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))
STALE_SECONDS = int(os.getenv("STALE_SECONDS", "300"))

CLAIM_SQL = """
UPDATE tasks SET status = 'running', worker = %s, node = %s,
                 claimed_at = now(), attempts = attempts + 1
WHERE id = (
    SELECT t.id FROM tasks t
    JOIN jobs j ON j.id = t.job_id
    LEFT JOIN stage_runs sr ON sr.job_id = t.job_id AND sr.stage = t.stage
    WHERE t.status = 'pending' AND t.stage = %s
      AND j.status IN ('queued', 'running')
      AND (t.stage = 'legacy' OR sr.status IN ('queued', 'running'))
      AND NOT EXISTS (
          SELECT 1 FROM unnest(COALESCE(sr.depends_on, '{}')) AS upstream(stage)
          LEFT JOIN stage_runs required ON required.job_id = t.job_id
                                       AND required.stage = upstream.stage
          WHERE required.status IS DISTINCT FROM 'completed'
      )
      AND (t.kind <> 'reduce' OR NOT EXISTS (
          SELECT 1 FROM tasks p WHERE p.job_id = t.job_id AND p.stage = t.stage
            AND p.kind = 'partition' AND p.status <> 'done'
      ))
    ORDER BY t.id
    LIMIT 1
    FOR UPDATE OF t SKIP LOCKED
)
RETURNING id, job_id, kind, payload
"""


def claim(conn):
    with conn, conn.cursor() as cur:
        cur.execute(CLAIM_SQL, (POD, NODE, STAGE))
        row = cur.fetchone()
        if not row:
            return None
        task_id, job_id, kind, payload = row
        cur.execute(
            "UPDATE stage_runs SET status = 'running', started_at = COALESCE(started_at, now()) "
            "WHERE job_id = %s AND stage = %s AND status = 'queued'", (job_id, STAGE))
        cur.execute(
            "UPDATE jobs SET status = 'running', started_at = now() "
            "WHERE id = %s AND status = 'queued'", (job_id,))
        cur.execute("SELECT type, params FROM jobs WHERE id = %s", (job_id,))
        job_type, params = cur.fetchone()
        return task_id, job_id, job_type, params, kind, payload


def complete(conn, task_id, result, started):
    with conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE tasks SET status = 'done', result = %s, finished_at = now(), "
            "duration_ms = %s WHERE id = %s",
            (Json(result), int((time.monotonic() - started) * 1000), task_id))
        cur.execute("SELECT job_id, stage FROM tasks WHERE id = %s", (task_id,))
        job_id, stage = cur.fetchone()
        if stage != "legacy":
            # Locking the stage row serializes concurrent final-task updates.
            cur.execute("SELECT 1 FROM stage_runs WHERE job_id = %s AND stage = %s FOR UPDATE",
                        (job_id, stage))
            cur.execute(
                "SELECT count(*) FROM tasks WHERE job_id = %s AND stage = %s AND status <> 'done'",
                (job_id, stage))
            if cur.fetchone()[0] == 0:
                cur.execute(
                    "UPDATE stage_runs SET status = 'completed', finished_at = now() "
                    "WHERE job_id = %s AND stage = %s AND status <> 'failed'", (job_id, stage))
                cur.execute("SELECT count(*) FROM stage_runs WHERE job_id = %s AND status <> 'completed'",
                            (job_id,))
                if cur.fetchone()[0] == 0:
                    cur.execute("SELECT stage, output_key, data FROM stage_outputs WHERE job_id = %s "
                                "ORDER BY stage, partition_idx NULLS LAST, output_key", (job_id,))
                    outputs = {}
                    for output_stage, key, data in cur.fetchall():
                        outputs.setdefault(output_stage, []).append((key, data))
                    final = {}
                    for output_stage, entries in outputs.items():
                        keyed = dict(entries)
                        if "summary" in keyed:
                            final[output_stage] = keyed["summary"]
                        elif "report" in keyed:
                            final[output_stage] = keyed["report"]
                        elif output_stage in {"validate", "clean"}:
                            metric = "accepted_rows" if output_stage == "validate" else "cleaned_rows"
                            final[output_stage] = {metric: sum(v.get(metric, 0) for _, v in entries)}
                        elif output_stage == "dedupe":
                            final[output_stage] = {
                                "unique_rows": sum(v.get("unique_rows", 0) for _, v in entries),
                                "duplicate_rows": sum(v.get("duplicate_rows", 0) for _, v in entries),
                            }
                        elif output_stage == "anomaly":
                            final[output_stage] = {"anomalies": sum(v.get("anomalies", 0)
                                                                      for k, v in entries if k.startswith("partition:"))}
                        elif output_stage == "join":
                            final[output_stage] = {
                                "rows_scanned": sum(v.get("rows_scanned", 0) for _, v in entries),
                                "keys": sum(v.get("keys", 0) for _, v in entries),
                                "matched_pairs": sum(v.get("matched_pairs", 0) for _, v in entries),
                                "sum_absolute_value_difference": sum(
                                    v.get("sum_absolute_value_difference", 0) for _, v in entries),
                            }
                    cur.execute("UPDATE jobs SET status = 'completed', result = %s, finished_at = now() "
                                "WHERE id = %s AND status IN ('queued', 'running')", (Json(final), job_id))


def fail(conn, task_id, job_id, error):
    with conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE tasks SET status = CASE WHEN attempts >= %s THEN 'failed' ELSE 'pending' END, "
            "error = %s WHERE id = %s RETURNING status", (MAX_ATTEMPTS, error[-2000:], task_id))
        if cur.fetchone()[0] == "failed":
            cur.execute("SELECT stage FROM tasks WHERE id = %s", (task_id,))
            stage = cur.fetchone()[0]
            if stage != "legacy":
                cur.execute("UPDATE stage_runs SET status = 'failed', error = %s, finished_at = now() "
                            "WHERE job_id = %s AND stage = %s", (error[-2000:], job_id, stage))
            cur.execute(
                "UPDATE jobs SET status = 'failed', error = %s, failing_stage = %s, finished_at = now() "
                "WHERE id = %s AND status IN ('queued', 'running')",
                (f"task {task_id} failed: {error[-500:]}", stage, job_id))


def finalize(conn, job_id):
    """Reduce results once every task of the job is done."""
    with conn, conn.cursor() as cur:
        cur.execute("SELECT type, params FROM jobs WHERE id = %s AND status = 'running' FOR UPDATE",
                    (job_id,))
        job = cur.fetchone()
        if not job:
            return
        cur.execute("SELECT count(*) FROM tasks WHERE job_id = %s AND status <> 'done'", (job_id,))
        if cur.fetchone()[0]:
            return
        cur.execute("SELECT result FROM tasks WHERE job_id = %s ORDER BY idx", (job_id,))
        results = [r[0] for r in cur.fetchall()]
        final = processing.reduce(job[0], job[1], results)
        cur.execute(
            "UPDATE jobs SET status = 'completed', result = %s, finished_at = now() WHERE id = %s",
            (Json(final), job_id))


def requeue_stale(conn):
    """Recover tasks held by pods that died mid-task."""
    with conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE tasks SET status = CASE WHEN attempts >= %s THEN 'failed' ELSE 'pending' END, "
            "error = 'worker lost' "
            "WHERE status = 'running' AND claimed_at < now() - make_interval(secs => %s) "
            "RETURNING job_id, stage, status", (MAX_ATTEMPTS, STALE_SECONDS))
        for job_id, stage, status in cur.fetchall():
            if status == "failed":
                if stage != "legacy":
                    cur.execute("UPDATE stage_runs SET status = 'failed', error = 'worker lost', "
                                "finished_at = now() WHERE job_id = %s AND stage = %s", (job_id, stage))
                cur.execute("UPDATE jobs SET status = 'failed', error = 'task lost', "
                            "failing_stage = %s, finished_at = now() "
                            "WHERE id = %s AND status IN ('queued', 'running')", (stage, job_id))


def handle_seed(conn, params, payload):
    """Handle the system job for generating the dataset."""
    rows = params.get("rows", 1_000_000)
    with conn.cursor() as cur:
        cur.execute("TRUNCATE records RESTART IDENTITY")
        cur.execute(
            """
            INSERT INTO records (category, key, value)
            SELECT 'cat-' || (g %% 10),
                   'K' || floor(random() * %(rows)s * 0.8)::bigint,
                   CASE WHEN random() < 0.005 THEN 400 + random() * 600
                        ELSE 50 + (random() + random() + random() - 1.5) * 40 END
            FROM generate_series(1, %(rows)s) g
            """, {"rows": rows})
    return {"rows": rows, "status": "seeded"}


def main():
    init_schema()
    print(f"worker {POD} on node {NODE} stage {STAGE} started", flush=True)
    conn = connect()
    last_requeue = 0.0
    while True:
        try:
            if time.monotonic() - last_requeue > 30:
                requeue_stale(conn)
                last_requeue = time.monotonic()
            task = claim(conn)
            if not task:
                time.sleep(POLL_SECONDS)
                continue
            task_id, job_id, job_type, params, kind, payload = task
            started = time.monotonic()
            print(f"task {task_id} (job {job_id}, {job_type}) {payload}", flush=True)
            try:
                if STAGE != "legacy" and kind == "reduce":
                    result = processing.reduce_stage(STAGE, job_id, params, conn)
                elif STAGE != "legacy":
                    result = processing.run_stage(STAGE, job_id, params, payload, conn)
                elif job_type == "seed_dataset":
                    result = handle_seed(conn, params, payload)
                else:
                    result = processing.run(job_type, params, payload, conn)
            except Exception:
                conn.rollback()
                fail(conn, task_id, job_id, traceback.format_exc())
                continue
            complete(conn, task_id, result, started)
            if STAGE == "legacy":
                finalize(conn, job_id)
        except Exception:
            traceback.print_exc()
            try:
                conn.close()
            except Exception:
                pass
            time.sleep(2)
            conn = connect()


if __name__ == "__main__":
    main()
