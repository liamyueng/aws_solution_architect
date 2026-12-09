from dataclasses import replace
from datetime import datetime, timedelta, timezone

from .store import FaultEvent, ingest, snapshot


SCENARIOS = ("normal", "duplicate", "out-of-order", "cross-tenant")
START = datetime(2026, 12, 9, 9, 0, tzinfo=timezone.utc)
OPEN = FaultEvent("evt-042", "fault.open", START, 410)
RECOVERY = FaultEvent("evt-043", "fault.recovered", START + timedelta(minutes=5), 411)


def enroll(db, tenant, vehicle):
    device = f"device/{tenant}/{vehicle}"
    reader = f"operator/{tenant}"
    with db.transaction():
        db.execute("INSERT INTO vehicle VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                   (tenant, vehicle, device))
        db.execute("INSERT INTO operator_membership VALUES (%s, %s) ON CONFLICT DO NOTHING",
                   (reader, tenant))
    return device, reader


def run_scenario(db, scenario):
    vehicle, ecu = OPEN.vehicle_id, OPEN.ecu_id
    device, reader = enroll(db, f"alpha-{scenario}", vehicle)
    deliveries = {
        "normal": (OPEN, RECOVERY),
        "duplicate": (OPEN, RECOVERY, OPEN),
        "out-of-order": (RECOVERY, OPEN, OPEN),
        "cross-tenant": (OPEN, RECOVERY),
    }[scenario]
    accepted = sum(ingest(db, device, event) for event in deliveries)
    result = {"scenario": scenario, "deliveries": len(deliveries), "accepted_this_run": accepted,
              **snapshot(db, reader, vehicle, ecu)}
    if scenario == "cross-tenant":
        other_device, other_reader = enroll(db, "bravo-cross-tenant", "AV-099")
        checks = (
            ("foreign_write_denied", lambda: ingest(db, other_device, replace(OPEN, event_id="forged"))),
            ("foreign_read_denied", lambda: snapshot(db, other_reader, vehicle, ecu)),
        )
        for name, operation in checks:
            try:
                operation()
            except PermissionError:
                result[name] = True
            else:
                raise AssertionError(f"Unexpected cross-tenant access: {name}")
    return result
