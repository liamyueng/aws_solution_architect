import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from fleet_lab.demo import OPEN, RECOVERY, enroll, run_scenario
from fleet_lab.store import ingest, install_schema, snapshot


@pytest.fixture
def lab():
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        pytest.fail("Set DATABASE_URL to a local PostgreSQL test database; see README.")
    schema = sql.Identifier(f"test_{uuid4().hex}")
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            db.execute(sql.SQL("SET search_path TO {}").format(schema))
            install_schema(db)
            yield db
        finally:
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


@pytest.mark.parametrize("scenario", ["normal", "duplicate", "out-of-order", "cross-tenant"])
def test_acceptance_scenarios(lab, scenario):
    result = run_scenario(lab, scenario)
    assert result["accepted_this_run"] == 2
    assert result["state"] == "recovered"
    assert result["cursor"] == [3, 411]
    assert result["latest_event_id"] == RECOVERY.event_id
    assert result["incident_count"] == 1
    assert result["incidents"] == [
        {"episode_id": "ep-7", "status": "recovered", "duration_seconds": 300}
    ]
    if scenario == "cross-tenant":
        assert result["foreign_write_denied"] and result["foreign_read_denied"]
    assert run_scenario(lab, scenario)["accepted_this_run"] == 0
    assert lab.execute("SELECT COUNT(*) FROM event_inbox").fetchone()[0] == 2
    assert lab.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 2


def test_tenants_can_reuse_all_identifiers(lab):
    a_device, a_reader = enroll(lab, "alpha", OPEN.vehicle_id)
    b_device, b_reader = enroll(lab, "bravo", OPEN.vehicle_id)
    assert ingest(lab, a_device, OPEN)
    assert snapshot(lab, b_reader, OPEN.vehicle_id, OPEN.ecu_id)["state"] == "unknown"
    assert ingest(lab, b_device, OPEN)
    assert ingest(lab, b_device, RECOVERY)
    assert snapshot(lab, a_reader, OPEN.vehicle_id, OPEN.ecu_id)["state"] == "fault"
    assert snapshot(lab, b_reader, OPEN.vehicle_id, OPEN.ecu_id)["state"] == "recovered"


def test_reused_id_with_changed_payload_is_rejected(lab):
    device, _ = enroll(lab, "alpha", OPEN.vehicle_id)
    ingest(lab, device, OPEN)
    with pytest.raises(ValueError, match="different content"):
        ingest(lab, device, replace(OPEN, code="UNRELATED"))
    assert lab.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 1


def test_failed_transaction_leaves_no_partial_event_and_can_retry(lab):
    device, reader = enroll(lab, "alpha", OPEN.vehicle_id)
    ingest(lab, device, OPEN)
    invalid = replace(RECOVERY, occurred_at=OPEN.occurred_at - timedelta(seconds=1))
    with pytest.raises(psycopg.errors.CheckViolation):
        ingest(lab, device, invalid)
    assert lab.execute("SELECT COUNT(*) FROM event_inbox").fetchone()[0] == 1
    assert snapshot(lab, reader, OPEN.vehicle_id, OPEN.ecu_id)["state"] == "fault"
    assert ingest(lab, device, RECOVERY)


def test_one_recovery_does_not_close_another_episode(lab):
    device, reader = enroll(lab, "alpha", OPEN.vehicle_id)
    for event in (OPEN, replace(OPEN, event_id="evt-044", seq=412, episode_id="ep-8"), RECOVERY):
        ingest(lab, device, event)
    result = snapshot(lab, reader, OPEN.vehicle_id, OPEN.ecu_id)
    assert result["state"] == "fault"
    assert result["incident_count"] == 2
    assert result["cursor"] == [3, 412]


def test_simultaneous_redelivery_from_independent_connections(lab):
    device, reader = enroll(lab, "alpha", OPEN.vehicle_id)
    schema = lab.execute("SELECT current_schema()").fetchone()[0]

    def deliver(event):
        with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as connection:
            connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            return ingest(connection, device, event)

    with ThreadPoolExecutor(max_workers=4) as workers:
        accepted = list(workers.map(deliver, [RECOVERY, OPEN] * 4))
    assert sum(accepted) == 2
    result = snapshot(lab, reader, OPEN.vehicle_id, OPEN.ecu_id)
    assert result["incident_count"] == 1
    assert result["incidents"][0]["duration_seconds"] == 300
    assert result["latest_event_id"] == RECOVERY.event_id


def test_sqs_redelivery_after_commit_creates_one_incident(lab):
    import json
    from unittest.mock import Mock

    from fleet_lab.sqs_worker import consume_once

    queue_url = "https://sqs.example/queue"
    device, reader = enroll(lab, "alpha-sqs", OPEN.vehicle_id)
    sqs = Mock()
    first_delivery = {
        "MessageId": "sqs-message-1",
        "ReceiptHandle": "first-handle",
        "Attributes": {"ApproximateReceiveCount": "1"},
        "Body": json.dumps(OPEN.payload()),
    }
    second_delivery = {
        **first_delivery,
        "ReceiptHandle": "second-handle",
        "Attributes": {"ApproximateReceiveCount": "2"},
    }
    sqs.receive_message.side_effect = [
        {"Messages": [first_delivery]}, {"Messages": [second_delivery]},
    ]

    first = consume_once(sqs, lab, queue_url, device, leave_unacked=True)
    assert first["inserted"] and not first["deleted_from_queue"]
    sqs.delete_message.assert_not_called()

    schema = lab.execute("SELECT current_schema()").fetchone()[0]
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as independent:
        independent.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        assert snapshot(independent, reader, OPEN.vehicle_id, OPEN.ecu_id)["incident_count"] == 1
        second = consume_once(sqs, independent, queue_url, device)

    assert first["message_id"] == second["message_id"]
    assert second["receive_count"] == "2"
    assert not second["inserted"] and second["deleted_from_queue"]
    sqs.delete_message.assert_called_once_with(QueueUrl=queue_url, ReceiptHandle="second-handle")
    assert lab.execute("SELECT COUNT(*) FROM incident").fetchone()[0] == 1
    assert lab.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 1


def test_sqs_invalid_message_is_left_on_queue(lab):
    from unittest.mock import Mock

    from fleet_lab.sqs_worker import consume_once

    sqs = Mock()
    sqs.receive_message.return_value = {"Messages": [{"Body": '{"event_id":"evt-042"}'}]}
    device, _ = enroll(lab, "alpha-sqs", OPEN.vehicle_id)
    with pytest.raises(ValueError, match="vehicle_id"):
        consume_once(sqs, lab, "https://sqs.example/queue", device)
    sqs.delete_message.assert_not_called()
    assert lab.execute("SELECT COUNT(*) FROM event_inbox").fetchone()[0] == 0
