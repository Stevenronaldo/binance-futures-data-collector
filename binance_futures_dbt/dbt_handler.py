"""Lambda entry point: run `dbt build` once and fail loudly if anything went wrong.

A raised exception marks the invocation as failed, so the Errors alarm fires.
The summary is printed (scheduled runs do not log return values) and returned
(a Lambda destination can pass it on to the paper bot).
"""
import json
import time
from collections import Counter
from datetime import datetime, timezone

import threading
from multiprocessing.context import BaseContext
# Lambda has no /dev/shm, so multiprocessing locks crash. dbt only uses threads,
# so normal thread locks are enough. This must run before dbt is imported.
BaseContext.Lock = lambda self: threading.Lock()
BaseContext.RLock = lambda self: threading.RLock()

from dbt.cli.main import dbtRunner, dbtRunnerResult

DBT_ARGS = ["build", "--target", "ci", "--project-dir", "/var/task"]
BAD = {"error", "fail"}          # statuses that mean this node is broken

def slowest_nodes(res: dbtRunnerResult, n=5):
    """Return the n slowest nodes in the result, as (name, execution_time) tuples."""
    return [(r.node.name, round(float(r.execution_time), 1)) for r in sorted(res.result, key=lambda r: r.execution_time or 0, reverse=True)[:n]]

def handler(event, context):
    start = time.monotonic()
    res: dbtRunnerResult = dbtRunner().invoke(DBT_ARGS)
    elapsed = round(time.monotonic() - start, 1)

    if res.result is None:
        raise RuntimeError(f"dbt could not run: {res.exception}")

    # One entry per model / test. str() turns dbt's status enum into plain text like "pass".
    statuses = {r.node.name: str(r.status) for r in res.result}
    counts = Counter(statuses.values())
    failed = [f"{name} ({s})" for name, s in statuses.items() if s in BAD]
    warned = [name for name, s in statuses.items() if s == "warn"]
    slowest = slowest_nodes(res, n=5)

    summary = {
        "status": "ok" if res.success else "failed",
        "counts": dict(counts),
        "failed": failed,
        "warned": warned,
        "slowest": slowest,
        "elapsed_s": elapsed,
        "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    print(json.dumps(summary))

    if not res.success:
        reason = "; ".join(failed) or str(res.exception)
        raise RuntimeError(f"dbt build failed: {reason}; {counts.get('skipped', 0)} skipped")

    return summary
