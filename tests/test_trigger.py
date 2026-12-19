import importlib.util
import json
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

spec = importlib.util.spec_from_file_location("trigger", Path(__file__).parents[1] / "lambda" / "trigger.py")
trigger = importlib.util.module_from_spec(spec)
spec.loader.exec_module(trigger)


def event(key):
    return {"Records": [{"s3": {"bucket": {"name": "lake-test"}, "object": {"key": key, "sequencer": "01"}}}]}


@pytest.fixture
def aws(monkeypatch):
    for k, v in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(k, v)
    with mock_aws():
        s3, sfn = boto3.client("s3"), boto3.client("stepfunctions")
        s3.create_bucket(Bucket="lake-test")
        arn = sfn.create_state_machine(name="p", roleArn="arn:aws:iam::123456789012:role/r", definition=json.dumps(
            {"StartAt": "A", "States": {"A": {"Type": "Succeed"}}}))["stateMachineArn"]
        monkeypatch.setenv("STATE_MACHINE_ARN", arn)
        yield s3, sfn, arn


def test_marker_starts_pipeline_for_its_batch(aws):
    s3, sfn, arn = aws
    s3.put_object(Bucket="lake-test", Key="landing/DAY1/a.csv", Body=b"x")
    trigger.handler(event("landing/DAY1/_READY"), None)
    run = sfn.list_executions(stateMachineArn=arn)["executions"][0]
    assert json.loads(sfn.describe_execution(executionArn=run["executionArn"])["input"]) == {"batch_id": "DAY1"}


def test_empty_batch_is_refused(aws):
    with pytest.raises(ValueError):
        trigger.handler(event("landing/DAY9/_READY"), None)


def test_other_files_are_ignored(aws):
    assert trigger.handler(event("landing/DAY1/a.csv"), None) == {"started": []}
