import os
from contextlib import contextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from psycopg2.extras import Json, RealDictCursor, execute_values
from pydantic import BaseModel, Field

from . import processing
from .db import connect, init_schema

app = FastAPI(title="Distributed Database Processing Platform")
STATIC = os.path.join(os.path.dirname(__file__), "static")


@app.on_event("startup")
def startup():
    init_schema()


@contextmanager
def cursor():
    conn = connect()
    try:
        with conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
    finally:
        conn.close()


class DatasetRequest(BaseModel):
    rows: int = Field(1_000_000, gt=0)
    seed: int = 42


class JobRequest(BaseModel):
    type: Literal["statistics", "duplicates", "join", "anomalies", "sort", "report", "full_pipeline"]
    scenario: Literal[
        "scenario-1-none", "scenario-2-resources", "scenario-3-policies",
        "scenario-3a-spread", "scenario-3b-plus-anti-affinity",
        "scenario-3c-plus-affinity", "scenario-3d-plus-taint",
        "distributed-workers", "single-node",
    ] | None = None
    params: dict = Field(default_factory=dict)


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(os.path.join(STATIC, "index.html"))


@app.get("/api/health")
def health():
    with cursor() as cur:
        cur.execute("SELECT 1")
    return {"status": "ok"}


@app.get("/api/job-types")
def job_types():
    return processing.JOB_TYPES


@app.get("/api/scenario")
def active_scenario():
    return {"scenario": os.getenv("DBP_SCENARIO", "scenario-3-policies")}


@app.get("/api/dataset")
def dataset_info():
    with cursor() as cur:
        cur.execute("SELECT count(*) AS rows, min(id) AS min_id, max(id) AS max_id FROM records")
        return cur.fetchone()


@app.post("/api/dataset", status_code=202)
def generate_dataset(req: DatasetRequest):
    """Seed PostgreSQL directly; dataset creation is setup, not a worker stage."""
    with cursor() as cur:
        cur.execute("SELECT count(*) AS n FROM jobs WHERE status IN ('queued', 'running')")
        if cur.fetchone()["n"]:
            raise HTTPException(409, "Wait for running jobs to finish before regenerating data")

        cur.execute("INSERT INTO jobs (type, params, status, started_at) "
                    "VALUES (%s, %s, 'running', now()) RETURNING id",
                    ("seed_dataset", Json({"rows": req.rows, "seed": req.seed})))
        job_id = cur.fetchone()["id"]
        seed_value = ((req.seed % 2_000_000_000) / 1_000_000_000) - 1
        cur.execute("SELECT setseed(%s)", (seed_value,))
        cur.execute("TRUNCATE records RESTART IDENTITY")
        cur.execute(
            """INSERT INTO records (category, key, value)
               SELECT 'cat-' || (g %% 10),
                      'K' || floor(random() * %(rows)s * 0.8)::bigint,
                      CASE WHEN random() < 0.005 THEN 400 + random() * 600
                           ELSE 50 + (random() + random() + random() - 1.5) * 40 END
               FROM generate_series(1, %(rows)s) g""", {"rows": req.rows})
        cur.execute("UPDATE jobs SET status='completed', result=%s, finished_at=now() WHERE id=%s",
                    (Json({"rows": req.rows, "seed": req.seed, "status": "seeded"}), job_id))
    return {"id": job_id, "rows": req.rows, "status": "completed"}


@app.post("/api/jobs", status_code=201)
def create_job(req: JobRequest):
    active = os.getenv("DBP_SCENARIO", "scenario-3-policies")
    scenario = req.scenario or active
    if scenario != active:
        raise HTTPException(
            409,
            f"Selected {scenario}, but {active} is deployed. Deploy the selected scenario "
            "with scripts/deploy.ps1, then submit again.",
        )
    params = dict(req.params)
    params["scenario"] = scenario
    try:
        chunk = int(params.setdefault("chunk_size", 250000))
        parts = int(params.setdefault("partitions", 8))
    except (TypeError, ValueError):
        raise HTTPException(400, "chunk_size and partitions must be integers")
    if not 1000 <= chunk <= 5_000_000 or not 1 <= parts <= 256:
        raise HTTPException(400, "chunk_size must be 1000-5000000 and partitions 1-256")
    with cursor() as cur:
        cur.execute("SELECT min(id) AS lo, max(id) AS hi FROM records")
        bounds = cur.fetchone()
        if bounds["lo"] is None:
            raise HTTPException(400, "Dataset is empty - generate one first")
        stages = processing.stages_for(req.type)
        cur.execute("INSERT INTO jobs (type, params) VALUES (%s, %s) RETURNING id",
                    (req.type, Json(params)))
        job_id = cur.fetchone()["id"]
        task_rows = []
        total = 0
        for stage in stages:
            dependencies = [name for name in processing.STAGE_DEPENDENCIES[stage] if name in stages]
            cur.execute("INSERT INTO stage_runs (job_id, stage, depends_on) VALUES (%s, %s, %s)",
                        (job_id, stage, dependencies))
            if stage in {"dedupe", "join"}:
                payloads = [{"part": part, "parts": parts} for part in range(parts)]
                kinds = ["partition"] * len(payloads)
            elif stage == "report":
                payloads, kinds = [{"operation": "report"}], ["reduce"]
            else:
                payloads = [
                    {"lo": lo, "hi": min(lo + chunk - 1, bounds["hi"]), "idx": index}
                    for index, lo in enumerate(range(bounds["lo"], bounds["hi"] + 1, chunk))
                ]
                kinds = ["partition"] * len(payloads)
                if stage in {"stats", "sort"}:
                    payloads.append({"operation": "reduce"})
                    kinds.append("reduce")
            task_rows.extend((job_id, stage, kind, idx, Json(payload))
                             for idx, (kind, payload) in enumerate(zip(kinds, payloads)))
            total += len(payloads)
        execute_values(cur, "INSERT INTO tasks (job_id, stage, kind, idx, payload) VALUES %s", task_rows)
    return {"id": job_id, "tasks": total, "stages": stages}


JOB_SUMMARY = """
SELECT j.id, j.type, j.status, j.created_at, j.started_at, j.finished_at,
       EXTRACT(EPOCH FROM (COALESCE(j.finished_at, now()) - j.started_at))::float AS elapsed_s,
       j.params ->> 'scenario' AS scenario,
       count(t.id) AS tasks,
       count(t.id) FILTER (WHERE t.status = 'done') AS done
FROM jobs j LEFT JOIN tasks t ON t.job_id = j.id
"""


@app.get("/api/jobs")
def list_jobs():
    with cursor() as cur:
        cur.execute(JOB_SUMMARY + " GROUP BY j.id ORDER BY j.id DESC LIMIT 25")
        return cur.fetchall()


@app.get("/api/jobs/{job_id}")
def get_job(job_id: int):
    with cursor() as cur:
        cur.execute(JOB_SUMMARY + " WHERE j.id = %s GROUP BY j.id", (job_id,))
        job = cur.fetchone()
        if not job:
            raise HTTPException(404, "Job not found")
        cur.execute("SELECT params, result, error, failing_stage FROM jobs WHERE id = %s", (job_id,))
        job.update(cur.fetchone())
        cur.execute(
            """SELECT COALESCE(node, '(unclaimed)') AS node, count(*) AS tasks,
                      count(*) FILTER (WHERE status = 'done') AS done,
                      COALESCE(sum(duration_ms), 0)::bigint AS busy_ms
               FROM tasks WHERE job_id = %s GROUP BY node ORDER BY node""", (job_id,))
        job["by_node"] = cur.fetchall()
        cur.execute(
            """SELECT sr.stage, sr.status, sr.depends_on, sr.started_at, sr.finished_at,
                      EXTRACT(EPOCH FROM (COALESCE(sr.finished_at, now()) - sr.started_at))::float AS duration_s,
                      count(t.id) AS total_tasks,
                      count(t.id) FILTER (WHERE t.status = 'done') AS completed_tasks,
                      count(t.id) FILTER (WHERE t.status = 'failed') AS failed_tasks
               FROM stage_runs sr LEFT JOIN tasks t ON t.job_id = sr.job_id AND t.stage = sr.stage
               WHERE sr.job_id = %s GROUP BY sr.job_id, sr.stage ORDER BY min(t.id)""", (job_id,))
        stages = cur.fetchall()
        for stage in stages:
            cur.execute(
                """SELECT COALESCE(node, '(unclaimed)') AS node, count(*) AS tasks,
                          count(*) FILTER (WHERE status = 'done') AS completed_tasks,
                          COALESCE(sum(duration_ms), 0)::bigint AS busy_ms
                   FROM tasks WHERE job_id = %s AND stage = %s GROUP BY node ORDER BY node""",
                (job_id, stage["stage"]))
            stage["by_node"] = cur.fetchall()
            cur.execute("SELECT id, error, attempts, worker, node FROM tasks "
                        "WHERE job_id=%s AND stage=%s AND error IS NOT NULL ORDER BY id",
                        (job_id, stage["stage"]))
            stage["errors"] = cur.fetchall()
        job["stages"] = stages
        return job
