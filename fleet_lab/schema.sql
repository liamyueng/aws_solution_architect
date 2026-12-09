CREATE TABLE IF NOT EXISTS vehicle (
    tenant_id text NOT NULL,
    vehicle_id text NOT NULL,
    device_subject text NOT NULL UNIQUE,
    PRIMARY KEY (tenant_id, vehicle_id)
);

CREATE TABLE IF NOT EXISTS operator_membership (
    subject text PRIMARY KEY,
    tenant_id text NOT NULL
);

CREATE TABLE IF NOT EXISTS event_inbox (
    tenant_id text NOT NULL,
    vehicle_id text NOT NULL,
    event_id text NOT NULL,
    ecu_id text NOT NULL,
    stream_epoch bigint NOT NULL CHECK (stream_epoch >= 0),
    seq bigint NOT NULL CHECK (seq >= 0),
    payload jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, vehicle_id, event_id),
    UNIQUE (tenant_id, vehicle_id, ecu_id, stream_epoch, seq),
    FOREIGN KEY (tenant_id, vehicle_id) REFERENCES vehicle
);

CREATE TABLE IF NOT EXISTS incident (
    tenant_id text NOT NULL,
    vehicle_id text NOT NULL,
    ecu_id text NOT NULL,
    episode_id text NOT NULL,
    code text NOT NULL,
    opened_at timestamptz,
    recovered_at timestamptz,
    PRIMARY KEY (tenant_id, vehicle_id, ecu_id, episode_id),
    FOREIGN KEY (tenant_id, vehicle_id) REFERENCES vehicle,
    CHECK (opened_at IS NOT NULL OR recovered_at IS NOT NULL),
    CHECK (opened_at IS NULL OR recovered_at IS NULL OR opened_at <= recovered_at)
);

CREATE TABLE IF NOT EXISTS ecu_state (
    tenant_id text NOT NULL,
    vehicle_id text NOT NULL,
    ecu_id text NOT NULL,
    stream_epoch bigint NOT NULL,
    seq bigint NOT NULL,
    latest_event_id text NOT NULL,
    PRIMARY KEY (tenant_id, vehicle_id, ecu_id),
    FOREIGN KEY (tenant_id, vehicle_id, latest_event_id) REFERENCES event_inbox
);

CREATE TABLE IF NOT EXISTS outbox (
    tenant_id text NOT NULL,
    vehicle_id text NOT NULL,
    event_id text NOT NULL,
    PRIMARY KEY (tenant_id, vehicle_id, event_id),
    FOREIGN KEY (tenant_id, vehicle_id, event_id) REFERENCES event_inbox
);
