"""Entry point for one batch. The Fargate job and the local tests both call run_batch()."""
import argparse
import time
import uuid
from datetime import datetime, timezone

from . import bronze, gold, reconcile, silver
from .common import get_spark, log


def run_batch(spark, root, batch_id):
    run_id, run_ts, t0 = uuid.uuid4().hex[:12], datetime.now(timezone.utc), time.time()
    log("run_started", run_id=run_id, batch_id=batch_id)
    ingested = bronze.ingest(spark, root, batch_id, run_ts)
    stats = silver.run(spark, root, batch_id, run_ts)
    actions = gold.run(spark, root, batch_id, run_ts)
    reconcile.run(spark, root, batch_id, run_ts, run_id, stats, actions)
    summary = {"rows_ingested": sum(ingested.values()),
               "rows_quarantined": sum(s["quarantined"] for s in stats),
               "facts_inserted": sum(a["inserted"] for a in actions.values()),
               "facts_updated": sum(a["updated"] for a in actions.values()),
               "facts_deleted": sum(a["deleted"] for a in actions.values()),
               "duration_seconds": round(time.time() - t0, 1)}
    log("run_succeeded", run_id=run_id, batch_id=batch_id, **summary)
    return {"stats": stats, "actions": actions, "summary": summary}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data_root", required=True)     # s3a://bucket
    p.add_argument("--batch_id", required=True)
    args = p.parse_args()
    run_batch(get_spark(), args.data_root, args.batch_id)
