"""Runs when landing/<BATCH>/_READY is uploaded. Checks the batch, then starts the pipeline.

The marker is uploaded last, so the pipeline never starts on a half-uploaded batch.
"""
import json
import os
import re
from urllib.parse import unquote_plus

import boto3


def handler(event, _context):
    s3, sfn = boto3.client("s3"), boto3.client("stepfunctions")
    started = []
    for record in event["Records"]:
        bucket, obj = record["s3"]["bucket"]["name"], record["s3"]["object"]
        match = re.fullmatch(r"landing/([A-Za-z0-9_-]{1,40})/_READY", unquote_plus(obj["key"]))
        if not match:
            print(json.dumps({"event": "ignored", "key": obj["key"]}))
            continue
        batch = match.group(1)
        listed = s3.list_objects_v2(Bucket=bucket, Prefix=f"landing/{batch}/").get("Contents", [])
        files = [o["Key"] for o in listed if o["Size"] and o["Key"].endswith((".csv", ".json"))]
        if not files:
            raise ValueError(f"Batch {batch} has no CSV or JSON files")
        # S3 can deliver an event twice. The same name makes the second start a no-op.
        name = f"{batch}-{obj.get('sequencer', 'manual')}"[:80]
        sfn.start_execution(stateMachineArn=os.environ["STATE_MACHINE_ARN"], name=name,
                            input=json.dumps({"batch_id": batch}))
        print(json.dumps({"event": "pipeline_started", "batch_id": batch, "files": len(files)}))
        started.append(name)
    return {"started": started}
