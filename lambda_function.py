"""Lambda handler. EventBridge Scheduler sends {} for the daily run.
For a manual test: aws lambda invoke --function-name cms-ingest out.json"""
import aws_entry


def handler(event, context):
    event = event or {}
    return aws_entry.run(full_refresh=bool(event.get("full_refresh", False)),
                         workers=int(event.get("workers", 5)))
