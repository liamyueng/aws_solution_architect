"""Consume one synthetic fault event from the Day 2 Standard queue."""

import argparse
import json
import os
from datetime import datetime

import boto3
import psycopg

from .demo import OPEN, enroll
from .store import FaultEvent, ingest, install_schema, snapshot


def parse_event(body):
    fields = json.loads(body)
    if not isinstance(fields, dict):
        raise ValueError("Expected a JSON object")
    for field in ("event_id", "vehicle_id", "event_type", "episode_id", "occurred_at"):
        if not isinstance(fields.get(field), str) or not fields[field].strip():
            raise ValueError(f"{field} must be a non-empty string")
    if type(fields.get("seq")) is not int or fields["seq"] < 0:
        raise ValueError("seq must be a non-negative integer")
    fields["occurred_at"] = datetime.fromisoformat(fields["occurred_at"])
    try:
        return FaultEvent(**fields)
    except TypeError as exc:
        raise ValueError("Message fields do not match FaultEvent") from exc


def consume_once(sqs, db, queue_url, device_subject, *, leave_unacked=False):
    if not db.autocommit:
        raise ValueError("Use an autocommit connection so ingest commits before SQS deletion")
    response = sqs.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=10,
        MessageSystemAttributeNames=["ApproximateReceiveCount"],
    )
    messages = response.get("Messages", [])
    if not messages:
        return None

    message = messages[0]
    event = parse_event(message["Body"])
    inserted = ingest(db, device_subject, event)
    if not leave_unacked:
        sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
    return {
        "message_id": message["MessageId"],
        "receive_count": message.get("Attributes", {}).get("ApproximateReceiveCount"),
        "event_id": event.event_id,
        "inserted": inserted,
        "deleted_from_queue": not leave_unacked,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queue-url", required=True)
    parser.add_argument("--region", default="eu-central-1")
    parser.add_argument("--leave-unacked", action="store_true",
                        help="Commit the event but skip deletion to demonstrate redelivery.")
    args = parser.parse_args()
    if not os.environ.get("DATABASE_URL"):
        parser.error("Set DATABASE_URL to your local lab database.")

    sqs = boto3.client("sqs", region_name=args.region)
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
        install_schema(db)
        device, operator = enroll(db, "alpha-sqs", OPEN.vehicle_id)
        try:
            result = consume_once(sqs, db, args.queue_url, device, leave_unacked=args.leave_unacked)
        except (ValueError, PermissionError) as exc:
            parser.exit(1, f"Message kept in SQS: {exc}\n")
        if result is None:
            print("No visible message received. Try after the visibility timeout.")
            return
        result.update(snapshot(db, operator, OPEN.vehicle_id, OPEN.ecu_id))
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
