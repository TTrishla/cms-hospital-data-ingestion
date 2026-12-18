"""Run cms_pipeline.py on AWS.

The pipeline keeps working on local files, as on your laptop. This wrapper
moves those files to and from S3 around each run:

  before: start with an empty work folder, download state.json from S3
  run:    cms_pipeline.main(), unchanged
  after:  upload new CSVs to bronze, then state.json, then the manifest LAST

Used by the Lambda handler (daily run) and by the Glue Python shell job
(full refresh, Lesson 1). Python 3.9 compatible, because Glue Python shell is 3.9.
"""
import json
import logging
import os
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

os.environ.setdefault("WORK_DIR", "/tmp/cms")   # must be set before cms_pipeline is imported

import boto3                                    # noqa: E402
from botocore.exceptions import ClientError     # noqa: E402

import cms_pipeline                             # noqa: E402

WORK = Path(os.environ["WORK_DIR"])
BUCKET = os.environ["BRONZE_BUCKET"]
STATE_KEY = "_state/state.json"
LOCK_TABLE = os.environ["LOCK_TABLE"]
s3 = boto3.client("s3")
locks = boto3.client("dynamodb")
log = logging.getLogger("cms_pipeline")


def _acquire_lock(owner: str, lease_seconds: int) -> bool:
    """One run at a time, across Lambda AND the Glue full refresh.
    The write succeeds only if no lock exists or the old one has expired,
    so a run that was killed (timeout) cannot block the pipeline forever."""
    now = int(time.time())
    try:
        locks.put_item(
            TableName=LOCK_TABLE,
            Item={"lock_id": {"S": "cms-ingest"}, "owner": {"S": owner},
                  "expires_at": {"N": str(now + lease_seconds)}},
            ConditionExpression="attribute_not_exists(lock_id) OR expires_at < :now",
            ExpressionAttributeValues={":now": {"N": str(now)}})
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise


def _release_lock(owner: str) -> None:
    try:
        locks.delete_item(TableName=LOCK_TABLE, Key={"lock_id": {"S": "cms-ingest"}},
                          ConditionExpression="#o = :me",
                          ExpressionAttributeNames={"#o": "owner"},
                          ExpressionAttributeValues={":me": {"S": owner}})
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise


def _fresh_workdir() -> None:
    """Lambda reuses /tmp between warm runs. Start clean so no old CSV,
    state file or lock file from an earlier run leaks into this one."""
    shutil.rmtree(WORK, ignore_errors=True)
    (WORK / "output").mkdir(parents=True)
    (WORK / "logs").mkdir()


def _reset_logging() -> None:
    """setup_logging() adds handlers every call. On a warm Lambda that would
    print each line twice, three times... so clear them first."""
    for handler in list(log.handlers):
        log.removeHandler(handler)
    log.propagate = False


def _download_state() -> None:
    try:
        s3.download_file(BUCKET, STATE_KEY, str(WORK / "state.json"))
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in ("404", "NoSuchKey"):
            raise
        print("No state.json in S3 yet: first run, full load")


def _upload_outputs(ingest_date: str) -> list:
    """Every CSV left in output/ was downloaded and checked in this run."""
    landed = []
    for csv_file in sorted((WORK / "output").glob("*.csv")):
        ident = csv_file.stem
        key = f"ingest_date={ingest_date}/dataset={ident}/{ident}.csv"
        s3.upload_file(str(csv_file), BUCKET, key)
        landed.append(ident)
    return landed


def _read_json(key: str):
    try:
        return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("404", "NoSuchKey"):
            return None
        raise


def _write_manifest(ingest_date: str, landed: list, summary: dict) -> dict:
    """Written LAST. Glue trusts a day only when its manifest says complete.
    A second run on the same day adds its datasets to the same manifest."""
    key = f"_manifests/ingest_date={ingest_date}/manifest.json"
    earlier = _read_json(key) or {}
    datasets = sorted(set(earlier.get("datasets", [])) | set(landed))
    manifest = {
        "ingest_date": ingest_date,
        "status": "complete",
        "datasets": datasets,
        "last_run_id": summary.get("run_id"),
        "written_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(manifest, indent=2).encode())
    return manifest


def run(full_refresh: bool = False, workers: int = 5, lease_seconds: int = 1200) -> dict:
    """lease_seconds: how long the lock lasts if this run dies without releasing
    it. 20 minutes covers Lambda's 15-minute maximum."""
    ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    owner = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
    if not _acquire_lock(owner, lease_seconds):
        print(json.dumps({"event": "lock_held", "detail": "another run is in progress, not starting"}))
        return {"status": "skipped", "reason": "lock_held"}
    try:
        return _run_locked(ingest_date, full_refresh, workers)
    finally:
        _release_lock(owner)


def _run_locked(ingest_date: str, full_refresh: bool, workers: int) -> dict:
    _fresh_workdir()
    _reset_logging()
    _download_state()

    sys.argv = ["cms_pipeline.py", "--workers", str(workers)]
    if full_refresh:
        sys.argv.append("--full-refresh")
    exit_code = cms_pipeline.main()             # saves state.json and runs.jsonl in WORK

    runs = (WORK / "logs" / "runs.jsonl").read_text().strip().splitlines()
    summary = json.loads(runs[-1]) if runs else {}

    # Order matters: data first, then state, then manifest. If an upload fails
    # half way, state in S3 still points at the last good run, so nothing is skipped.
    landed = _upload_outputs(ingest_date)
    s3.upload_file(str(WORK / "state.json"), BUCKET, STATE_KEY)
    s3.put_object(Bucket=BUCKET,
                  Key=f"_runs/ingest_date={ingest_date}/{summary.get('run_id', 'unknown')}.json",
                  Body=json.dumps(summary).encode())
    if landed:
        _write_manifest(ingest_date, landed, summary)

    print(json.dumps({"event": "run_summary", "ingest_date": ingest_date,
                      "landed": len(landed), **summary}))
    if exit_code != 0:
        # Raising marks the Lambda invocation as failed: the Errors metric
        # goes up, the alarm fires and the event goes to the dead-letter queue.
        raise RuntimeError(f"pipeline failed: {summary.get('error', 'see logs')}")
    return summary
