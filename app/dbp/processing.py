"""Job splitting, CPU-intensive task execution and result reduction.

Each job type implements three steps:
  split  - turn a job into independent task payloads (runs in the API)
  run    - CPU-heavy work in Python over one chunk (runs in worker pods)
  reduce - merge the per-task results into the final job result (runs in a worker)
"""
import heapq
import math
import uuid
from collections import Counter

from psycopg2.extras import Json

JOB_TYPES = {
    "statistics": "Calculate Statistics",
    "duplicates": "Find Duplicates",
    "join": "Join Records on Key",
    "anomalies": "Detect Anomalies",
    "sort": "Sort Data",
    "report": "Generate Report",
    "full_pipeline": "Full pipeline",
}

TOP_N = 20


def _stream(conn, sql, args=()):
    """Stream rows through a server-side cursor so memory stays bounded."""
    cur = conn.cursor(name="c" + uuid.uuid4().hex)
    cur.itersize = 50000
    try:
        cur.execute(sql, args)
        yield from cur
    finally:
        cur.close()


# ---------------------------------------------------------------- split

def split(job_type, params, min_id, max_id):
    if job_type in {"duplicates", "join"}:
        parts = int(params.get("partitions", 8))
        return [{"part": p, "parts": parts} for p in range(parts)]
    chunk = int(params.get("chunk_size", 250000))
    return [
        {"lo": lo, "hi": min(lo + chunk - 1, max_id)}
        for lo in range(min_id, max_id + 1, chunk)
    ]


# ------------------------------------------------------------------ run

def run(job_type, params, payload, conn):
    return RUNNERS[job_type](params, payload, conn)


def _run_statistics(params, payload, conn):
    n, mean, m2 = 0, 0.0, 0.0  # Welford's online algorithm
    lo_v, hi_v = math.inf, -math.inf
    for (v,) in _stream(conn, "SELECT value FROM records WHERE id BETWEEN %s AND %s",
                        (payload["lo"], payload["hi"])):
        n += 1
        d = v - mean
        mean += d / n
        m2 += d * (v - mean)
        if v < lo_v:
            lo_v = v
        if v > hi_v:
            hi_v = v
    return {"n": n, "mean": mean, "m2": m2, "min": lo_v if n else None, "max": hi_v if n else None}


def _run_duplicates(params, payload, conn):
    counts = Counter()
    for (key,) in _stream(
        conn,
        "SELECT key FROM records WHERE mod(abs(hashtext(key)::bigint), %s) = %s",
        (payload["parts"], payload["part"]),
    ):
        counts[key] += 1
    dups = {k: c for k, c in counts.items() if c > 1}
    return {
        "rows": sum(counts.values()),
        "distinct": len(counts),
        "duplicate_keys": len(dups),
        "duplicate_rows": sum(dups.values()),
        "top": Counter(dups).most_common(TOP_N),
    }


def _run_join(params, payload, conn):
    values_by_key = {}
    for key, value in _stream(
        conn,
        "SELECT key, value FROM records WHERE mod(abs(hashtext(key)::bigint), %s) = %s",
        (payload["parts"], payload["part"]),
    ):
        values_by_key.setdefault(key, []).append(value)

    matched_pairs = 0
    value_difference = 0.0
    for values in values_by_key.values():
        for i, left in enumerate(values):
            for j in range(i + 1, len(values)):
                right = values[j]
                matched_pairs += 1
                value_difference += abs(left - right)

    return {
        "rows_scanned": sum(map(len, values_by_key.values())),
        "keys": len(values_by_key),
        "matched_pairs": matched_pairs,
        "sum_absolute_value_difference": value_difference,
    }


def _run_anomalies(params, payload, conn):
    threshold = float(params.get("z_threshold", 3.0))
    rows = list(_stream(conn, "SELECT id, value FROM records WHERE id BETWEEN %s AND %s",
                        (payload["lo"], payload["hi"])))
    n = len(rows)
    if n < 2:
        return {"n": n, "count": 0, "top": []}
    mean = sum(v for _, v in rows) / n
    std = math.sqrt(sum((v - mean) ** 2 for _, v in rows) / (n - 1)) or 1.0
    found = [(rid, v, (v - mean) / std) for rid, v in rows if abs(v - mean) / std > threshold]
    top = heapq.nlargest(TOP_N, found, key=lambda r: abs(r[2]))
    return {"n": n, "count": len(found), "mean": mean, "std": std, "top": top}


def _run_sort(params, payload, conn):
    column = "key" if params.get("column") == "key" else "value"
    desc = params.get("order", "desc") == "desc"
    rows = list(_stream(conn, f"SELECT id, {column} FROM records WHERE id BETWEEN %s AND %s",
                        (payload["lo"], payload["hi"])))
    rows.sort(key=lambda r: r[1], reverse=desc)  # full sort of the chunk is the CPU work
    return {"n": len(rows), "top": rows[:TOP_N]}


def _run_report(params, payload, conn):
    groups = {}
    for cat, v in _stream(conn, "SELECT category, value FROM records WHERE id BETWEEN %s AND %s",
                          (payload["lo"], payload["hi"])):
        g = groups.get(cat)
        if g is None:
            groups[cat] = [1, v, v, v]
        else:
            g[0] += 1
            g[1] += v
            if v < g[2]:
                g[2] = v
            if v > g[3]:
                g[3] = v
    return {"groups": groups}


RUNNERS = {
    "statistics": _run_statistics,
    "duplicates": _run_duplicates,
    "join": _run_join,
    "anomalies": _run_anomalies,
    "sort": _run_sort,
    "report": _run_report,
}


# --------------------------------------------------------------- reduce

def reduce(job_type, params, results):
    return REDUCERS[job_type](params, results)


def _reduce_statistics(params, results):
    n, mean, m2 = 0, 0.0, 0.0
    lows, highs = [], []
    for r in results:  # Chan et al. parallel variance merge
        if not r["n"]:
            continue
        total = n + r["n"]
        delta = r["mean"] - mean
        m2 += r["m2"] + delta * delta * n * r["n"] / total
        mean += delta * r["n"] / total
        n = total
        lows.append(r["min"])
        highs.append(r["max"])
    var = m2 / (n - 1) if n > 1 else 0.0
    return {"count": n, "mean": mean, "variance": var, "std_dev": math.sqrt(var),
            "min": min(lows) if lows else None, "max": max(highs) if highs else None}


def _reduce_duplicates(params, results):
    top = sorted((t for r in results for t in r["top"]), key=lambda t: -t[1])[:TOP_N]
    return {
        "total_rows": sum(r["rows"] for r in results),
        "distinct_keys": sum(r["distinct"] for r in results),
        "duplicate_keys": sum(r["duplicate_keys"] for r in results),
        "duplicate_rows": sum(r["duplicate_rows"] for r in results),
        "most_repeated": top,
    }


def _reduce_join(params, results):
    return {
        "join_condition": "records.key = records.key (distinct row pairs)",
        "rows_scanned": sum(r["rows_scanned"] for r in results),
        "keys": sum(r["keys"] for r in results),
        "matched_pairs": sum(r["matched_pairs"] for r in results),
        "sum_absolute_value_difference": sum(
            r["sum_absolute_value_difference"] for r in results
        ),
    }


def _reduce_anomalies(params, results):
    top = heapq.nlargest(TOP_N, (t for r in results for t in r["top"]), key=lambda t: abs(t[2]))
    return {
        "rows_scanned": sum(r["n"] for r in results),
        "anomalies": sum(r["count"] for r in results),
        "strongest": [{"id": i, "value": v, "z_score": z} for i, v, z in top],
    }


def _reduce_sort(params, results):
    desc = params.get("order", "desc") == "desc"
    merged = heapq.merge(*(r["top"] for r in results), key=lambda r: r[1], reverse=desc)
    top = [{"id": i, "value": v} for i, v in list(merged)[:TOP_N]]
    return {"rows_sorted": sum(r["n"] for r in results), "column": params.get("column", "value"),
            "order": "desc" if desc else "asc", "top": top}


def _reduce_report(params, results):
    merged = {}
    for r in results:
        for cat, (cnt, tot, lo, hi) in r["groups"].items():
            g = merged.get(cat)
            if g is None:
                merged[cat] = [cnt, tot, lo, hi]
            else:
                g[0] += cnt
                g[1] += tot
                g[2] = min(g[2], lo)
                g[3] = max(g[3], hi)
    rows = [{"category": c, "count": g[0], "sum": g[1], "avg": g[1] / g[0], "min": g[2], "max": g[3]}
            for c, g in sorted(merged.items())]
    return {"total_rows": sum(r["count"] for r in rows), "categories": rows}


def _reduce_seed_dataset(params, results):
    return results[0]


REDUCERS = {
    "statistics": _reduce_statistics,
    "duplicates": _reduce_duplicates,
    "join": _reduce_join,
    "anomalies": _reduce_anomalies,
    "sort": _reduce_sort,
    "report": _reduce_report,
    "seed_dataset": _reduce_seed_dataset,
}


# A stage performs one operation. Job selections stop at the corresponding
# stage; the API creates all prerequisite stages in this order.
STAGE_ORDER = ("validate", "clean", "dedupe", "stats", "anomaly", "sort", "report")
JOB_STAGE_END = {
    "duplicates": "dedupe",
    "statistics": "stats",
    "anomalies": "anomaly",
    "sort": "sort",
    "report": "report",
    "full_pipeline": "report",
}

STAGE_DEPENDENCIES = {
    "validate": (), "clean": ("validate",), "dedupe": ("clean",),
    "stats": ("dedupe",), "anomaly": ("stats",),
    "sort": ("anomaly",), "report": ("sort",), "join": ("clean",),
}


def stages_for(job_type):
    """Return the ordered prerequisite stages for a selected job type."""
    if job_type == "join":
        return ["validate", "clean", "join"]
    end = JOB_STAGE_END[job_type]
    return list(STAGE_ORDER[:STAGE_ORDER.index(end) + 1])


def _save_output(conn, job_id, stage, key, partition_idx, data):
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO stage_outputs (job_id, stage, output_key, partition_idx, data) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (job_id, stage, output_key) "
            "DO UPDATE SET partition_idx = EXCLUDED.partition_idx, data = EXCLUDED.data, "
            "created_at = now()",
            (job_id, stage, key, partition_idx, Json(data)))


def _range(payload):
    return int(payload["lo"]), int(payload["hi"])


def run_stage(stage, job_id, params, payload, conn):
    """Execute a single stage partition and persist its inspectable output."""
    part = int(payload.get("part", payload.get("idx", 0)))
    lo, hi = _range(payload) if "lo" in payload else (None, None)
    if stage == "validate":
        # Persist accepted source rows; invalid and blank values are excluded.
        with conn.cursor() as cur:
            cur.execute("DELETE FROM stage_records WHERE job_id=%s AND stage=%s AND source_id BETWEEN %s AND %s",
                        (job_id, stage, lo, hi))
            cur.execute(
                "INSERT INTO stage_records (job_id, stage, source_id, category, key, value) "
                "SELECT %s, %s, id, btrim(category), btrim(key), value FROM records "
                "WHERE id BETWEEN %s AND %s AND btrim(category) <> '' AND btrim(key) <> '' "
                "AND value > '-Infinity'::float8 AND value < 'Infinity'::float8 "
                "ON CONFLICT (job_id, stage, source_id) DO UPDATE SET "
                "category=EXCLUDED.category, key=EXCLUDED.key, value=EXCLUDED.value",
                (job_id, stage, lo, hi))
            written = cur.rowcount
        result = {"accepted_rows": written, "range": [lo, hi]}
    elif stage == "clean":
        with conn.cursor() as cur:
            cur.execute("DELETE FROM stage_records WHERE job_id=%s AND stage=%s AND source_id BETWEEN %s AND %s",
                        (job_id, stage, lo, hi))
            cur.execute(
                "INSERT INTO stage_records (job_id, stage, source_id, category, key, value) "
                "SELECT job_id, %s, source_id, lower(btrim(category)), upper(btrim(key)), value "
                "FROM stage_records WHERE job_id=%s AND stage='validate' AND source_id BETWEEN %s AND %s "
                "ON CONFLICT (job_id, stage, source_id) DO UPDATE SET "
                "category=EXCLUDED.category, key=EXCLUDED.key, value=EXCLUDED.value",
                (stage, job_id, lo, hi))
            written = cur.rowcount
        result = {"cleaned_rows": written, "range": [lo, hi]}
    elif stage == "dedupe":
        parts = int(payload["parts"])
        bucket = int(payload["part"])
        with conn.cursor() as cur:
            cur.execute("DELETE FROM stage_records WHERE job_id=%s AND stage=%s "
                        "AND mod(abs(hashtext(key)::bigint), %s)=%s", (job_id, stage, parts, bucket))
            cur.execute(
                "INSERT INTO stage_records (job_id, stage, source_id, category, key, value) "
                "SELECT DISTINCT ON (key) job_id, %s, source_id, category, key, value "
                "FROM stage_records WHERE job_id=%s AND stage='clean' "
                "AND mod(abs(hashtext(key)::bigint), %s)=%s ORDER BY key, source_id "
                "ON CONFLICT (job_id, stage, source_id) DO UPDATE SET "
                "category=EXCLUDED.category, key=EXCLUDED.key, value=EXCLUDED.value",
                (stage, job_id, parts, bucket))
            unique_rows = cur.rowcount
            cur.execute("SELECT count(*), count(DISTINCT key) FROM stage_records "
                        "WHERE job_id=%s AND stage='clean' AND mod(abs(hashtext(key)::bigint), %s)=%s",
                        (job_id, parts, bucket))
            input_rows, distinct_keys = cur.fetchone()
        result = {"input_rows": input_rows, "unique_rows": unique_rows,
                  "duplicate_rows": input_rows - distinct_keys, "part": bucket}
    elif stage == "stats":
        n, mean, m2 = 0, 0.0, 0.0
        lo_v, hi_v = math.inf, -math.inf
        for (value,) in _stream(conn, "SELECT value FROM stage_records WHERE job_id=%s "
                                "AND stage='dedupe' AND source_id BETWEEN %s AND %s",
                                (job_id, lo, hi)):
            n += 1
            delta = value - mean
            mean += delta / n
            m2 += delta * (value - mean)
            lo_v, hi_v = min(lo_v, value), max(hi_v, value)
        result = {"n": n, "mean": mean, "m2": m2,
                  "min": lo_v if n else None, "max": hi_v if n else None,
                  "lo": lo, "hi": hi}
    elif stage == "join":
        # Preserve the existing same-key pair-count operation as a stage that
        # consumes cleaned rows and persists its partition aggregate.
        values = {}
        for key, value in _stream(
                conn, "SELECT key, value FROM stage_records WHERE job_id=%s "
                      "AND stage='clean' AND mod(abs(hashtext(key)::bigint), %s)=%s",
                (job_id, int(payload["parts"]), int(payload["part"]))):
            values.setdefault(key, []).append(value)
        pairs = sum(len(v) * (len(v) - 1) // 2 for v in values.values())
        differences = sum(abs(left - right) for group in values.values()
                          for i, left in enumerate(group) for right in group[i + 1:])
        result = {"rows_scanned": sum(map(len, values.values())), "keys": len(values),
                  "matched_pairs": pairs, "sum_absolute_value_difference": differences}
    elif stage == "anomaly":
        with conn.cursor() as cur:
            cur.execute("SELECT data FROM stage_outputs WHERE job_id=%s AND stage='stats' "
                        "AND output_key='summary'", (job_id,))
            summary_row = cur.fetchone()
        if not summary_row:
            raise RuntimeError("stats summary is missing")
        summary = summary_row[0]
        threshold = float(params.get("z_threshold", 3.0))
        std = float(summary.get("std_dev", 0.0)) or 1.0
        found = []
        for record_id, value in _stream(
                conn, "SELECT source_id, value FROM stage_records WHERE job_id=%s "
                      "AND stage='dedupe' AND source_id BETWEEN %s AND %s", (job_id, lo, hi)):
            z = (value - float(summary.get("mean", 0.0))) / std
            if abs(z) > threshold:
                found.append({"id": record_id, "value": value, "z_score": z})
        with conn.cursor() as cur:
            cur.execute("DELETE FROM stage_outputs WHERE job_id=%s AND stage=%s AND partition_idx=%s",
                        (job_id, stage, part))
        for item in found:
            _save_output(conn, job_id, stage, f"anomaly:{item['id']}", part, item)
        result = {"anomalies": len(found), "range": [lo, hi]}
    elif stage == "sort":
        column = "key" if params.get("column") == "key" else "value"
        descending = params.get("order", "desc") == "desc"
        rows = list(_stream(conn, f"SELECT source_id, {column} FROM stage_records "
                            "WHERE job_id=%s AND stage='dedupe' AND source_id BETWEEN %s AND %s",
                            (job_id, lo, hi)))
        rows.sort(key=lambda row: row[1], reverse=descending)
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM stage_outputs WHERE job_id=%s AND stage='anomaly' "
                    "AND output_key LIKE 'anomaly:%%'", (job_id,))
            anomaly_count = cur.fetchone()[0]
        result = {"rows": len(rows), "top": rows[:TOP_N], "anomaly_count": anomaly_count,
                  "column": column, "order": "desc" if descending else "asc"}
    else:
        raise ValueError(f"unknown pipeline stage: {stage}")

    _save_output(conn, job_id, stage, f"partition:{part}", part, result)
    return result


def reduce_stage(stage, job_id, params, conn):
    """Perform a stage's merge operation and persist its inspectable result."""
    with conn.cursor() as cur:
        cur.execute("SELECT data FROM stage_outputs WHERE job_id=%s AND stage=%s "
                    "AND output_key LIKE 'partition:%%' ORDER BY partition_idx", (job_id, stage))
        parts = [row[0] for row in cur.fetchall()]
    if stage == "stats":
        result = _reduce_statistics(params, parts)
        _save_output(conn, job_id, stage, "summary", None, result)
    elif stage == "sort":
        desc = params.get("order", "desc") == "desc"
        merged = heapq.merge(*(part["top"] for part in parts), key=lambda row: row[1], reverse=desc)
        result = {"rows_sorted": sum(part["rows"] for part in parts),
                  "column": params.get("column", "value"), "order": "desc" if desc else "asc",
                  "top": [{"id": row[0], "value": row[1]} for row in list(merged)[:TOP_N]],
                  "anomalies": max((part["anomaly_count"] for part in parts), default=0)}
        _save_output(conn, job_id, stage, "summary", None, result)
    elif stage == "report":
        # The report consumes sorted stage output, including ordering, counts,
        # selected top rows, and anomaly totals.
        with conn.cursor() as cur:
            cur.execute("SELECT data FROM stage_outputs WHERE job_id=%s AND stage='sort' "
                        "AND output_key='summary'", (job_id,))
            row = cur.fetchone()
        if not row:
            raise RuntimeError("sort summary is missing")
        sorted_result = row[0]
        result = {"total_unique_rows": sorted_result["rows_sorted"],
                  "sort_column": sorted_result["column"], "sort_order": sorted_result["order"],
                  "top_rows": sorted_result["top"], "anomaly_count": sorted_result["anomalies"]}
        _save_output(conn, job_id, stage, "report", None, result)
    else:
        raise ValueError(f"stage {stage} has no reduce operation")
    return result
