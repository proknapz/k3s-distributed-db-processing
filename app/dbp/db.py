import os
import time

import psycopg2

SCHEMA = """
CREATE TABLE IF NOT EXISTS records (
    id        BIGSERIAL PRIMARY KEY,
    category  TEXT NOT NULL,
    key       TEXT NOT NULL,
    value     DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
    id          SERIAL PRIMARY KEY,
    type        TEXT NOT NULL,
    params      JSONB NOT NULL DEFAULT '{}',
    status      TEXT NOT NULL DEFAULT 'queued',   -- queued | running | completed | failed
    result      JSONB,
    error       TEXT,
    failing_stage TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at  TIMESTAMPTZ,
    finished_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS tasks (
    id          BIGSERIAL PRIMARY KEY,
    job_id      INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    stage       TEXT NOT NULL DEFAULT 'legacy',
    kind        TEXT NOT NULL DEFAULT 'partition', -- partition | reduce
    idx         INTEGER NOT NULL,
    payload     JSONB NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending',  -- pending | running | done | failed
    attempts    INTEGER NOT NULL DEFAULT 0,
    worker      TEXT,
    node        TEXT,
    claimed_at  TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    duration_ms INTEGER,
    result      JSONB,
    error       TEXT
);
CREATE INDEX IF NOT EXISTS tasks_pending_idx ON tasks (id) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS tasks_job_idx ON tasks (job_id);

-- One row per job and pipeline stage. depends_on is persisted per job so claim
-- eligibility is enforced in PostgreSQL even when workers race or restart.
CREATE TABLE IF NOT EXISTS stage_runs (
    job_id       INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    stage        TEXT NOT NULL,
    depends_on   TEXT[] NOT NULL DEFAULT '{}',
    status       TEXT NOT NULL DEFAULT 'queued', -- queued | running | completed | failed
    started_at   TIMESTAMPTZ,
    finished_at  TIMESTAMPTZ,
    error        TEXT,
    PRIMARY KEY (job_id, stage)
);
CREATE INDEX IF NOT EXISTS stage_runs_job_idx ON stage_runs (job_id, status);

-- Inspectable, stage-owned output. Deterministic (job, stage, key) keys make
-- retried writes idempotent; writers replace a stage's output transactionally.
CREATE TABLE IF NOT EXISTS stage_outputs (
    job_id       INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    stage        TEXT NOT NULL,
    output_key   TEXT NOT NULL,
    partition_idx INTEGER,
    data         JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, stage, output_key)
);

-- Materialized rows owned by data-preparation stages. source_id is retained so
-- each partition can be safely replaced on retry and audited by input record.
CREATE TABLE IF NOT EXISTS stage_records (
    job_id       INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    stage        TEXT NOT NULL,
    source_id    BIGINT NOT NULL,
    category     TEXT NOT NULL,
    key          TEXT NOT NULL,
    value        DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (job_id, stage, source_id)
);
CREATE INDEX IF NOT EXISTS stage_records_lookup_idx ON stage_records (job_id, stage, source_id);
"""


def connect():
    return psycopg2.connect(
        host=os.getenv("PGHOST", "postgres"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "dbp"),
        user=os.getenv("PGUSER", "dbp"),
        password=os.getenv("PGPASSWORD", "dbp"),
        connect_timeout=5,
    )


def wait_for_db(retries=60, delay=2):
    for attempt in range(retries):
        try:
            conn = connect()
            conn.close()
            return
        except psycopg2.OperationalError as exc:
            print(f"waiting for PostgreSQL ({attempt + 1}/{retries}): {exc}".strip(), flush=True)
            time.sleep(delay)
    raise RuntimeError("PostgreSQL is not reachable")


def init_schema():
    wait_for_db()
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            # Serialises schema creation when several pods start at once.
            cur.execute("SELECT pg_advisory_xact_lock(424242)")
            cur.execute(SCHEMA)
            # CREATE TABLE IF NOT EXISTS does not add columns to databases from
            # earlier versions; keep upgrades safe for existing installations.
            cur.execute("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS failing_stage TEXT")
            cur.execute("ALTER TABLE tasks ADD COLUMN IF NOT EXISTS stage TEXT NOT NULL DEFAULT 'legacy'")
            cur.execute("ALTER TABLE tasks ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'partition'")
            cur.execute("CREATE INDEX IF NOT EXISTS tasks_claim_idx ON tasks (stage, status, id)")
    finally:
        conn.close()
