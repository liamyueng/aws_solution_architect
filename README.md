# Autonomous Vehicle Fleet Observability

A Python and PostgreSQL portfolio project for tracking OTA releases and investigating faults in a simulated autonomous test fleet. Day 1 implements the local fault-processing transaction. It runs without an AWS account. Later stages can deliver the same events through AWS IoT Core and SQS.

## Day 1 lab: the five-minute incident

At 09:00 UTC, the perception ECU on vehicle AV-017 reports SENSOR_FRAME_TIMEOUT. At 09:05 it recovers. After reconnecting, the vehicle sends the original fault again. What should the operator see if the recovery arrives first?

**Expected result:** one incident, 300 seconds, current state recovered. The latest cursor is epoch 3, sequence 411. The two independent event IDs remain in history even if the simulator delivers three messages.

## Run with Docker Compose

Install Docker with Compose v2 and start it. From the repository directory, run:

```sh
docker compose build lab
docker compose run --rm lab python -m fleet_lab --scenario out-of-order
docker compose run --rm lab python -m pytest -q
```

Run the four scenarios with `docker compose run --rm lab`. To stop the local database, run `docker compose down`. The named volume preserves your lab data. The synthetic events keep the same IDs on every run: a second replay accepts zero new events and returns the same incident.

If you already run PostgreSQL 16, use a Python 3.12 virtual environment, install `requirements.txt`, and set `DATABASE_URL` to a dedicated local lab database. Run `python -m fleet_lab` and `python -m pytest -q`. The demo user needs table-creation privileges. Tests create and remove a fresh PostgreSQL schema per test.

## What to verify

| Scenario | Delivery or action | Verified outcome on a fresh lab |
| --- | --- | --- |
| normal | Open, recovery | 2 accepted events, 1 recovered incident, 300 seconds |
| duplicate | Open, recovery, original open again | 2 accepted events, 1 recovered incident, 300 seconds |
| out-of-order | Recovery, open, original open again | 2 accepted events, latest event evt-043, 300 seconds |
| cross-tenant | Another fleet's reader and device try to access AV-017 | Foreign read and write denied; the original incident is unchanged |

The integration suite also checks independent tenants using identical IDs, conflicting payloads for one event ID, rollback followed by a valid retry, overlapping faults, and simultaneous deliveries on independent connections. Verified with Python 3.12 and PostgreSQL 16.2: **9 tests passed**.

## Event contract and transaction

A **tenant** is a fleet operator. A **vehicle** belongs to a tenant. An **ECU** is a component such as the perception unit. An **OTA attempt** is a single try at applying a release; `release_id` and `attempt_id` are carried as correlation fields. A **fault episode** links one occurrence of a diagnostic code to its recovery.

The trusted device subject stands in for a future certificate binding. Its enrollment determines the tenant. Reads use an enrolled operator subject. Both are local fixture identities; the lab exposes no network API. The synthetic producer preserves the original event ID, occurrence time and sequence when it resends a message. PostgreSQL separately timestamps the first accepted delivery.

One transaction in [store.py](fleet_lab/store.py) applies each delivery:

1. Look up the device and insert the event into the inbox under a tenant-scoped unique key. An identical replay returns immediately. Conflicting content with the same ID raises an error.
2. Upsert the incident by tenant, vehicle, ECU and episode. An early recovery creates the episode with an unknown start time; a late open fills in that time. The duration then becomes measurable.
3. Advance the ECU cursor only if the incoming epoch and sequence are newer. The read model checks for remaining open episodes so recovering one fault does not clear another.
4. Insert an outbox reference in the same commit. A future relay can publish committed events. Delivery acknowledgement belongs after commit.

[Schema](fleet_lab/schema.sql) · [Simulator](fleet_lab/demo.py) · [Integration tests](tests/test_day1.py)

## Your first exercise

Run the out-of-order scenario twice. Before the second run, predict which output field changes and which fields stay fixed. Then change the recovery interval in the simulator from 5 to 8 minutes **on your own branch** and rerun the tests. Predict the new duration, find the checks that catch the change, and explain why the ECU cursor stays the same. Use the isolated test schemas for modified payloads; the persistent demo intentionally rejects reuse of an event ID with changed content.
