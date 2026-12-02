"""LAB 18 Starter Template — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """TODO 1: Demonstrate that nightly batch misses hard-delete & intermediate states,
    while log-based CDC emits intermediate updates, delete event (op='d'), and tombstone (value=None).

    Expected return keys:
        - batch_shipment_ids: List[str]
        - batch_saw_delete: bool  (should be False)
        - batch_saw_intermediate_failed: bool  (should be False)
        - cdc_delete_events: List[Dict[str, Any]]  (events with op == 'd' for delete_shipment_id)
        - tombstone_events: List[Dict[str, Any]]  (events with key == delete_shipment_id and value is None)
        - cdc_hop_statuses: List[str]  (ordered statuses captured in WAL for hop_shipment_id)
    """
    path = Path(seed_path) if seed_path is not None else RAW_DATA_DIR / "logix_shipments_seed.json"
    seed: List[Dict[str, Any]] = json.loads(path.read_text(encoding="utf-8"))

    db = SourceDatabase()
    slot_name = "logix_m1_slot"
    db.create_replication_slot(slot_name, start_lsn=0)

    for shipment in seed:
        db.insert_shipment(shipment)

    # Every change happens after the seed timestamps, during the "day" between two batch runs.
    ts_ms = max(int(s["updated_at_ms"]) for s in seed)
    for status in ("IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"):
        ts_ms += 60_000
        db.update_shipment_status(hop_shipment_id, status, ts_ms)
    ts_ms += 60_000
    db.hard_delete_shipment(delete_shipment_id, ts_ms)

    # Nightly batch: one snapshot of the current state only.
    batch_rows = db.extract_nightly_batch()
    batch_ids = [row["shipment_id"] for row in batch_rows]
    batch_saw_delete = delete_shipment_id in batch_ids
    batch_saw_intermediate_failed = any(
        row["shipment_id"] == hop_shipment_id and row["status"] == "DELIVERY_FAILED"
        for row in batch_rows
    )

    # Log-based CDC: every committed change in WAL order, plus tombstones.
    cdc_events = db.read_cdc_events(slot_name, include_tombstones=True)
    tombstone_events: List[Dict[str, Any]] = []
    cdc_delete_events: List[Dict[str, Any]] = []
    cdc_hop_statuses: List[str] = []
    for evt in cdc_events:
        value = evt["value"]
        if value is None:  # tombstone: no payload, must be handled before reading fields
            if evt["key"] == delete_shipment_id:
                tombstone_events.append(evt)
            continue
        if evt["key"] == delete_shipment_id and value["op"] == "d":
            cdc_delete_events.append(evt)
        if evt["key"] == hop_shipment_id and value.get("after"):
            cdc_hop_statuses.append(value["after"]["status"])

    return {
        "batch_shipment_ids": batch_ids,
        "batch_saw_delete": batch_saw_delete,
        "batch_saw_intermediate_failed": batch_saw_intermediate_failed,
        "cdc_delete_events": cdc_delete_events,
        "tombstone_events": tombstone_events,
        "cdc_hop_statuses": cdc_hop_statuses,
        "cdc_event_count": len(cdc_events),
    }


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """TODO 2: Insert order into `cod_shipments` and outbox record into `outbox_events`
    inside ONE atomic SQLite transaction (`with db.transaction():`).

    If `fail_after_order=True`, raise RuntimeError AFTER inserting the order and BEFORE
    inserting the outbox record so the transaction rolls back BOTH writes.
    Return True on commit.
    """
    payload = {
        "shipment_id": order["shipment_id"],
        "depot_id": order["depot_id"],
        "cod_amount_vnd": int(order["cod_amount_vnd"]),
        "status": order["status"],
    }
    # insert_shipment / insert_outbox_event open their own transaction(); because we are
    # already inside one, the engine re-uses it, so both writes commit or roll back together.
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError(
                f"Injected failure after writing order {order['shipment_id']} "
                "and before writing its outbox event"
            )
        record: Dict[str, Any] = {
            "id": event_id,
            "aggregatetype": "Shipment",
            "aggregateid": order["shipment_id"],
            "type": event_type,
            "payload": payload,
        }
        if "updated_at_ms" in order:
            record["created_at_ms"] = int(order["updated_at_ms"])
        db.insert_outbox_event(record)
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """TODO 3: Simulate Debezium Outbox Event Router SMT.

    Routing rules:
        - Destination topic: f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
        - Kafka message key: outbox_record["aggregateid"] (guarantees per-shipment partition ordering)
        - Kafka message value: parsed JSON dict from outbox_record["payload"]
        - Headers: {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    """
    topic = f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
    raw_payload = outbox_record["payload"]
    value = json.loads(raw_payload) if isinstance(raw_payload, str) else dict(raw_payload)
    headers = {"event_id": str(outbox_record["id"]), "event_type": str(outbox_record["type"])}
    return broker.produce(topic, key=str(outbox_record["aggregateid"]), value=value, headers=headers)


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """TODO 4: Consume uncommitted messages from `broker` (in LSN order via `poll_ordered_by_lsn`)
    and apply them to `sink` using at-least-once semantics (write sink BEFORE committing offset).

    Requirements:
        1. Safely skip tombstone records (`msg.value is None`).
        2. For sink.mode == 'merge':
           - op in ('c', 'u', 'r'): call sink.upsert_shipment(...) using `after` fields + `lsn`
           - op == 'd': call sink.delete_shipment(shipment_id, lsn)
        3. For sink.mode == 'append':
           - op in ('c', 'u', 'r'): call sink.append_shipment(...) using `after` fields + `lsn`
           - op == 'd': ignore (append-only sink cannot delete existing rows)
        4. If `crash_after_n` is set and processed_count == crash_after_n:
           raise SimulatedCrashError(...) BEFORE committing offsets!
        5. After the batch completes without crashing, commit the next offset (`msg.offset + 1`)
           for every touched partition.
        6. Return number of processed messages.
    """
    messages = broker.poll_ordered_by_lsn(topic, group_id)
    next_offsets: Dict[int, int] = {}
    processed = 0

    for msg in messages:
        value = msg.value
        if value is not None:
            op = value.get("op")
            lsn = int(value["lsn"])
            after = value.get("after") or {}
            if op in ("c", "u", "r"):
                args = (
                    after["shipment_id"],
                    after["depot_id"],
                    int(after["cod_amount_vnd"]),
                    after["status"],
                    lsn,
                )
                if sink.mode == "merge":
                    sink.upsert_shipment(*args)
                else:
                    sink.append_shipment(*args)
            elif op == "d" and sink.mode == "merge":
                before = value.get("before") or {}
                sink.delete_shipment(before.get("shipment_id", msg.key), lsn)
            # op == 'd' on append sink: nothing to do (append-only cannot delete).
        # Tombstones (value is None) have no payload; they are only acknowledged.

        next_offsets[msg.partition] = max(next_offsets.get(msg.partition, 0), msg.offset + 1)
        processed += 1
        if crash_after_n is not None and processed == crash_after_n:
            raise SimulatedCrashError(
                f"Consumer crashed after {processed} messages on {topic}; offsets not committed"
            )

    for partition, next_offset in next_offsets.items():
        broker.commit_offset(topic, group_id, partition, next_offset)
    return processed


def _load_events_into_broker(events_path: Path, topic: str) -> LocalKafkaBroker:
    broker = LocalKafkaBroker()
    broker.create_topic(topic, num_partitions=6)
    for line in events_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        record = json.loads(line)
        broker.produce(topic, key=record["key"], value=record["value"])
    return broker


def _run_control(
    events_path: Path, mode: str, crash_after_n: Optional[int]
) -> Dict[str, Any]:
    """One control run on a fresh broker + sink; replay re-uses the same broker/group/sink."""
    topic = "logix.public.cod_shipments"
    group_id = f"cod-settlement-{mode}"
    broker = _load_events_into_broker(events_path, topic)
    sink = CodSinkTable(mode=mode)
    crashed = False
    first_pass = 0
    try:
        first_pass = consume_batch_with_sink(broker, topic, group_id, sink, crash_after_n=crash_after_n)
    except SimulatedCrashError:
        crashed = True
        first_pass = int(crash_after_n or 0)
    replayed = consume_batch_with_sink(broker, topic, group_id, sink) if crashed else 0
    return {
        "count": sink.row_count(),
        "total": sink.total_cod_vnd(),
        "sha256": sink.sha256_checksum(),
        "crashed": crashed,
        "first_pass": first_pass,
        "replayed": replayed,
        "uncommitted_left": len(broker.poll_all_uncommitted(topic, group_id)),
    }


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """TODO 5: Run the primary LAB 18 grading proof on `raw-data/logix_cod_events.jsonl`:
    1. Golden Run (Merge Sink, no crash) -> golden_count, golden_total_cod_vnd, golden_sha256
    2. Crash-and-Replay on Merge Sink (crash after `crash_after_n` msgs before offset commit,
       catch SimulatedCrashError, then replay from prior uncommitted offsets) -> merge_* metrics
    3. Append WITHOUT crash -> append_baseline_* control metrics
    4. Crash-and-Replay on Append Sink -> append_* metrics and replay_extra_rows

    Expected return keys:
        - golden_count: int
        - golden_total_cod_vnd: int
        - golden_sha256: str
        - merge_count: int
        - merge_total_cod_vnd: int
        - merge_sha256: str
        - merge_matches_golden: bool
        - append_count: int
        - append_total_cod_vnd: int
        - append_sha256: str
        - append_corrupted: bool
        - append_baseline_count: int (same append workload, no crash)
        - append_baseline_total_cod_vnd: int
        - append_baseline_sha256: str
        - replay_extra_rows: int (append_count - append_baseline_count)
    """
    path = Path(events_path) if events_path is not None else RAW_DATA_DIR / "logix_cod_events.jsonl"

    golden = _run_control(path, "merge", crash_after_n=None)
    merge = _run_control(path, "merge", crash_after_n=crash_after_n)
    append_baseline = _run_control(path, "append", crash_after_n=None)
    append = _run_control(path, "append", crash_after_n=crash_after_n)

    merge_matches_golden = (
        merge["count"] == golden["count"]
        and merge["total"] == golden["total"]
        and merge["sha256"] == golden["sha256"]
    )
    append_corrupted = (
        append["count"] != golden["count"]
        or append["total"] != golden["total"]
        or append["sha256"] != golden["sha256"]
    )

    return {
        "golden_count": golden["count"],
        "golden_total_cod_vnd": golden["total"],
        "golden_sha256": golden["sha256"],
        "merge_count": merge["count"],
        "merge_total_cod_vnd": merge["total"],
        "merge_sha256": merge["sha256"],
        "merge_matches_golden": merge_matches_golden,
        "append_count": append["count"],
        "append_total_cod_vnd": append["total"],
        "append_sha256": append["sha256"],
        "append_corrupted": append_corrupted,
        "append_baseline_count": append_baseline["count"],
        "append_baseline_total_cod_vnd": append_baseline["total"],
        "append_baseline_sha256": append_baseline["sha256"],
        "replay_extra_rows": append["count"] - append_baseline["count"],
        "replay_extra_cod_vnd": append["total"] - append_baseline["total"],
        "merge_crashed": merge["crashed"],
        "merge_replayed_messages": merge["replayed"],
        "append_crashed": append["crashed"],
        "append_replayed_messages": append["replayed"],
    }


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """TODO 6: Simulate stopped connector -> WAL retention alert -> recovery via heartbeat & drop slot.

    Steps:
        1. Create SourceDatabase and replication slot "logix_cod_slot" at LSN 0.
        2. Pause connector (`pause_connector`), then generate non-CDC WAL load (`write_noise_events`).
        3. Measure `lag_while_paused_bytes` and check `alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes`.
        4. Recovery A (Heartbeat): `resume_connector` -> `emit_heartbeat` -> measure `lag_after_heartbeat_bytes`.
        5. Recovery B (Long-term stop): `drop_replication_slot` -> `reclaim_wal` -> measure `retained_wal_after_drop_bytes`.
    """
    slot_name = "logix_cod_slot"
    db = SourceDatabase()
    db.create_replication_slot(slot_name, start_lsn=0)

    db.pause_connector(slot_name)
    db.write_noise_events(noise_writes)
    lag_while_paused = db.get_slot_lag_bytes(slot_name)
    alert_triggered = lag_while_paused > wal_alert_threshold_bytes

    # Recovery A: connector comes back; heartbeat advances confirmed_flush_lsn past non-CDC WAL.
    db.resume_connector(slot_name)
    heartbeat_lsn = db.emit_heartbeat(slot_name)
    lag_after_heartbeat = db.get_slot_lag_bytes(slot_name)
    retained_before_drop = db.total_retained_wal_bytes()

    # Recovery B: CDC stream no longer needed -> drop slot and let WAL be reclaimed.
    db.drop_replication_slot(slot_name)
    reclaimed_entries = db.reclaim_wal()
    retained_after_drop = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_while_paused,
        "alert_triggered": alert_triggered,
        "lag_after_heartbeat_bytes": lag_after_heartbeat,
        "retained_wal_after_drop_bytes": retained_after_drop,
        "wal_alert_threshold_bytes": wal_alert_threshold_bytes,
        "heartbeat_lsn": heartbeat_lsn,
        "retained_wal_before_drop_bytes": retained_before_drop,
        "reclaimed_wal_entries": reclaimed_entries,
    }


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """TODO 7: Validate `candidate_schema` against the latest registered schema under BACKWARD compatibility.

    BACKWARD rules (new consumer reading old producer data):
        - If no previous schema exists for `subject`: compatible=True, register and return.
        - Adding a new field WITH a `"default"` key (or `required=False` with default): ALLOWED.
        - Adding a new field WITHOUT `"default"` when `required=True`: BREAKING (reject).
        - Changing an existing field's `"type"`: BREAKING (reject).
        - If compatible, register via `registry.register_raw(subject, candidate_schema)`.

    Expected return keys:
        - compatible: bool
        - registered_version: Optional[int]
        - breaking_fields: List[str]
        - reasons: List[str]
    """
    latest = registry.get_latest_schema(subject)
    if latest is None:
        version = registry.register_raw(subject, candidate_schema)
        return {
            "compatible": True,
            "registered_version": version,
            "breaking_fields": [],
            "reasons": [f"No previous schema for '{subject}'; registered as baseline"],
        }

    old_fields = {f["name"]: f for f in latest.get("fields", [])}
    breaking_fields: List[str] = []
    reasons: List[str] = []

    for field in candidate_schema.get("fields", []):
        name = field["name"]
        old = old_fields.get(name)
        if old is not None:
            if old.get("type") != field.get("type"):
                breaking_fields.append(name)
                reasons.append(
                    f"Field '{name}' changed type {old.get('type')} -> {field.get('type')}; "
                    "old data cannot be read with the new type"
                )
        elif "default" not in field and field.get("required", False):
            breaking_fields.append(name)
            reasons.append(
                f"New field '{name}' is required without a default; "
                "old records lack it so a new consumer cannot fill it"
            )

    if breaking_fields:
        return {
            "compatible": False,
            "registered_version": None,
            "breaking_fields": breaking_fields,
            "reasons": reasons,
        }

    version = registry.register_raw(subject, candidate_schema)
    return {
        "compatible": True,
        "registered_version": version,
        "breaking_fields": [],
        "reasons": ["Only additive changes with defaults; BACKWARD compatible"],
    }


def main() -> None:
    """Smoke runner: executes M1-M5 and prints the measured evidence."""
    print("=== LAB 18 Smoke Run ===")
    m1 = run_delete_visibility_drill()
    print(
        f"[M1 Delete Visibility]  batch_rows={len(m1['batch_shipment_ids'])} "
        f"| batch_saw_delete={m1['batch_saw_delete']} "
        f"| batch_saw_intermediate_failed={m1['batch_saw_intermediate_failed']}"
    )
    print(
        f"                        cdc_events={m1['cdc_event_count']} "
        f"| cdc_delete_events={len(m1['cdc_delete_events'])} "
        f"| tombstones={len(m1['tombstone_events'])} "
        f"| hop_statuses={m1['cdc_hop_statuses']}"
    )

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(
        f"[M2 Outbox Atomic]      committed={m2_ok} | orders={len(db.get_all_orders())} "
        f"| outbox={len(db.get_all_outbox_events())}"
    )
    db_fail = SourceDatabase()
    try:
        write_order_and_outbox_atomic(
            db_fail,
            {"shipment_id": "LX-SMOKE-2", "depot_id": "HN-DD", "cod_amount_vnd": 200000, "status": "CREATED"},
            event_id="evt-smoke-2",
            fail_after_order=True,
        )
    except RuntimeError as err:
        print(f"[M2 Outbox Rollback]    error='{err}'")
    print(
        f"                        orders={len(db_fail.get_all_orders())} "
        f"| outbox={len(db_fail.get_all_outbox_events())}"
    )
    broker = LocalKafkaBroker()
    msg = route_outbox_event(broker, db.get_all_outbox_events()[0])
    print(
        f"[M2 Outbox Router]      topic={msg.topic} | key={msg.key} "
        f"| partition={msg.partition} | headers={msg.headers}"
    )

    m3 = run_crash_and_replay_proof()
    print("[M3 Crash & Replay]     crash_after_n=4")
    print(
        f"  1) merge, no crash    : count={m3['golden_count']} total={m3['golden_total_cod_vnd']} "
        f"sha256={m3['golden_sha256']}"
    )
    print(
        f"  2) merge, crash+replay: count={m3['merge_count']} total={m3['merge_total_cod_vnd']} "
        f"sha256={m3['merge_sha256']} replayed={m3['merge_replayed_messages']}"
    )
    print(
        f"  3) append, no crash   : count={m3['append_baseline_count']} "
        f"total={m3['append_baseline_total_cod_vnd']} sha256={m3['append_baseline_sha256']}"
    )
    print(
        f"  4) append, crash+replay: count={m3['append_count']} total={m3['append_total_cod_vnd']} "
        f"sha256={m3['append_sha256']} replayed={m3['append_replayed_messages']}"
    )
    print(
        f"  merge_matches_golden={m3['merge_matches_golden']} | append_corrupted={m3['append_corrupted']} "
        f"| replay_extra_rows={m3['replay_extra_rows']} | replay_extra_cod_vnd={m3['replay_extra_cod_vnd']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       lag_while_paused={m4['lag_while_paused_bytes']} "
        f"(threshold {m4['wal_alert_threshold_bytes']}) | alert_triggered={m4['alert_triggered']}"
    )
    print(
        f"                        lag_after_heartbeat={m4['lag_after_heartbeat_bytes']} "
        f"| retained_before_drop={m4['retained_wal_before_drop_bytes']} "
        f"| retained_after_drop={m4['retained_wal_after_drop_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        for key in (
            "v1_baseline",
            "v2_additive_with_default",
            "v3_breaking_required_no_default",
            "v4_breaking_type_change",
        ):
            r = check_schema_evolution_backward(reg, schemas["subject"], schemas[key])
            print(
                f"[M5 Schema BACKWARD]    {key}: compatible={r['compatible']} "
                f"version={r['registered_version']} breaking={r['breaking_fields']}"
            )
            for reason in r["reasons"]:
                print(f"                          - {reason}")
    print("Smoke run finished without crashing.")


if __name__ == "__main__":
    main()
