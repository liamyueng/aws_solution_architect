from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

from psycopg import Connection
from psycopg.types.json import Jsonb


@dataclass(frozen=True)
class FaultEvent:
    event_id: str
    event_type: Literal["fault.open", "fault.recovered"]
    occurred_at: datetime
    seq: int
    vehicle_id: str = "AV-017"
    ecu_id: str = "perception"
    episode_id: str = "ep-7"
    code: str = "SENSOR_FRAME_TIMEOUT"
    stream_epoch: int = 3
    release_id: str = "rel-48"
    attempt_id: str = "try-2"
    software_version: str = "4.8"
    schema_version: int = 1

    def payload(self) -> dict:
        if self.schema_version != 1 or self.event_type not in {"fault.open", "fault.recovered"}:
            raise ValueError("Unsupported event schema or type")
        if self.occurred_at.utcoffset() is None:
            raise ValueError("occurred_at must include a time zone")
        return {**asdict(self), "occurred_at": self.occurred_at.astimezone(timezone.utc).isoformat()}


def install_schema(db: Connection) -> None:
    with db.transaction():
        db.execute(Path(__file__).with_name("schema.sql").read_text(encoding="utf-8"))


def ingest(db: Connection, device_subject: str, event: FaultEvent) -> bool:
    """Apply one delivery atomically. Return False for an identical replay."""
    payload = event.payload()
    with db.transaction():
        binding = db.execute(
            "SELECT tenant_id FROM vehicle WHERE device_subject = %s AND vehicle_id = %s",
            (device_subject, event.vehicle_id),
        ).fetchone()
        if binding is None:
            raise PermissionError("Device is not enrolled for this vehicle")

        tenant = binding[0]
        identity = (tenant, event.vehicle_id, event.event_id)
        inserted = db.execute(
            """INSERT INTO event_inbox
                   (tenant_id, vehicle_id, event_id, ecu_id, stream_epoch, seq, payload)
               VALUES (%s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (tenant_id, vehicle_id, event_id) DO NOTHING
               RETURNING event_id""",
            (*identity, event.ecu_id, event.stream_epoch, event.seq, Jsonb(payload)),
        ).fetchone()
        if inserted is None:
            original = db.execute(
                """SELECT payload FROM event_inbox
                   WHERE tenant_id = %s AND vehicle_id = %s AND event_id = %s""",
                identity,
            ).fetchone()
            if original[0] != payload:
                raise ValueError("An existing event ID was reused with different content")
            return False

        is_open = event.event_type == "fault.open"
        updated = db.execute(
            """INSERT INTO incident
                   (tenant_id, vehicle_id, ecu_id, episode_id, code, opened_at, recovered_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (tenant_id, vehicle_id, ecu_id, episode_id) DO UPDATE SET
                   opened_at = LEAST(incident.opened_at, EXCLUDED.opened_at),
                   recovered_at = GREATEST(incident.recovered_at, EXCLUDED.recovered_at)
               WHERE incident.code = EXCLUDED.code
               RETURNING episode_id""",
            (tenant, event.vehicle_id, event.ecu_id, event.episode_id, event.code,
             event.occurred_at if is_open else None, None if is_open else event.occurred_at),
        ).fetchone()
        if updated is None:
            raise ValueError("An episode cannot change its diagnostic code")

        db.execute(
            """INSERT INTO ecu_state (tenant_id, vehicle_id, ecu_id, stream_epoch, seq, latest_event_id)
               VALUES (%s, %s, %s, %s, %s, %s)
               ON CONFLICT (tenant_id, vehicle_id, ecu_id) DO UPDATE SET
                   stream_epoch = EXCLUDED.stream_epoch, seq = EXCLUDED.seq,
                   latest_event_id = EXCLUDED.latest_event_id
               WHERE (EXCLUDED.stream_epoch, EXCLUDED.seq) > (ecu_state.stream_epoch, ecu_state.seq)""",
            (tenant, event.vehicle_id, event.ecu_id, event.stream_epoch, event.seq, event.event_id),
        )
        db.execute("INSERT INTO outbox (tenant_id, vehicle_id, event_id) VALUES (%s, %s, %s)", identity)
        return True


def snapshot(db: Connection, operator_subject: str, vehicle_id: str, ecu_id: str) -> dict:
    """Read the operator's fleet and all episodes for one ECU in one statement."""
    rows = db.execute(
        """SELECT s.latest_event_id, s.stream_epoch, s.seq, i.episode_id, i.opened_at, i.recovered_at,
                  EXTRACT(EPOCH FROM (i.recovered_at - i.opened_at)) AS duration_seconds
           FROM operator_membership AS m
           JOIN vehicle AS v ON v.tenant_id = m.tenant_id
           LEFT JOIN ecu_state AS s ON (s.tenant_id, s.vehicle_id) = (v.tenant_id, v.vehicle_id)
                                    AND s.ecu_id = %s
           LEFT JOIN incident AS i ON (i.tenant_id, i.vehicle_id, i.ecu_id) =
                                      (s.tenant_id, s.vehicle_id, s.ecu_id)
           WHERE m.subject = %s AND v.vehicle_id = %s
           ORDER BY i.episode_id""",
        (ecu_id, operator_subject, vehicle_id),
    ).fetchall()
    if not rows:
        raise PermissionError("Vehicle is unavailable to this operator")
    event_id, epoch, seq = rows[0][:3]
    incidents = [
        {"episode_id": episode, "status": "open" if recovered is None else "recovered",
         "duration_seconds": float(duration) if duration is not None else None}
        for _, _, _, episode, _, recovered, duration in rows if episode is not None
    ]
    state = "unknown"
    if event_id is not None:
        state = "fault" if any(item["status"] == "open" for item in incidents) else "recovered"
    return {"state": state, "latest_event_id": event_id, "cursor": [epoch, seq],
            "incident_count": len(incidents), "incidents": incidents}
