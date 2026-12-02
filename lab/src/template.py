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
    # TODO 1: Implement Milestone 1 using SourceDatabase:
    # 1. Load seed shipments from seed_path (default: RAW_DATA_DIR / "logix_shipments_seed.json")
    # 2. Create replication slot "logix_m1_slot" at start_lsn=0
    # 3. Insert all seed shipments
    # 4. Update hop_shipment_id: IN_TRANSIT -> DELIVERY_FAILED -> COD_COLLECTED
    # 5. Hard-delete delete_shipment_id
    # 6. Compare extract_nightly_batch() vs. read_cdc_events("logix_m1_slot", include_tombstones=True)
    path = Path(seed_path) if seed_path is not None else RAW_DATA_DIR / "logix_shipments_seed.json"
    seed = json.loads(path.read_text(encoding="utf-8"))

    db = SourceDatabase()
    slot = "logix_m1_slot"
    db.create_replication_slot(slot, start_lsn=0)

    for shipment in seed:
        db.insert_shipment(shipment)

    # Timestamps strictly after the latest seed row so updates/delete look like later changes.
    base_ts = max(int(s["updated_at_ms"]) for s in seed)
    db.update_shipment_status(hop_shipment_id, "IN_TRANSIT", base_ts + 1_000)
    db.update_shipment_status(hop_shipment_id, "DELIVERY_FAILED", base_ts + 2_000)
    db.update_shipment_status(hop_shipment_id, "COD_COLLECTED", base_ts + 3_000)
    db.hard_delete_shipment(delete_shipment_id, base_ts + 4_000)

    # Nightly batch only sees the final state of the table.
    batch_rows = db.extract_nightly_batch()
    batch_ids = [r["shipment_id"] for r in batch_rows]
    batch_statuses = {r["status"] for r in batch_rows if r["shipment_id"] == hop_shipment_id}

    # Log-based CDC replays every change from the WAL.
    events = db.read_cdc_events(slot, include_tombstones=True)
    cdc_delete_events = [
        e for e in events
        if e["key"] == delete_shipment_id and e["value"] is not None and e["value"]["op"] == "d"
    ]
    # Tombstones have value=None, so check for None before touching the payload.
    tombstone_events = [
        e for e in events if e["key"] == delete_shipment_id and e["value"] is None
    ]
    cdc_hop_statuses = [
        e["value"]["after"]["status"]
        for e in events
        if e["value"] is not None
        and e["key"] == hop_shipment_id
        and e["value"]["op"] == "u"
        and e["value"]["after"] is not None
    ]

    return {
        "batch_shipment_ids": batch_ids,
        "batch_saw_delete": delete_shipment_id in batch_ids,
        "batch_saw_intermediate_failed": "DELIVERY_FAILED" in batch_statuses,
        "cdc_delete_events": cdc_delete_events,
        "tombstone_events": tombstone_events,
        "cdc_hop_statuses": cdc_hop_statuses,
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
    # db.insert_shipment / db.insert_outbox_event open their own db.transaction(), but the
    # context manager is re-entrant (nested calls join the outer one), so both writes below
    # commit or roll back together, including their WAL rows.
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError("Injected failure between order write and outbox write")
        outbox = {
            "id": event_id,
            "aggregatetype": "Shipment",
            "aggregateid": order["shipment_id"],
            "type": event_type,
            "payload": {
                "shipment_id": order["shipment_id"],
                "depot_id": order["depot_id"],
                "cod_amount_vnd": int(order["cod_amount_vnd"]),
                "status": order["status"],
            },
        }
        if "updated_at_ms" in order:
            outbox["created_at_ms"] = int(order["updated_at_ms"])
        db.insert_outbox_event(outbox)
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
    # TODO 3: Replace placeholder with broker.produce(...) call using Outbox Event Router rules.
    topic = f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
    payload = outbox_record["payload"]
    value = json.loads(payload) if isinstance(payload, str) else payload
    return broker.produce(
        topic,
        key=outbox_record["aggregateid"],
        value=value,
        headers={"event_id": outbox_record["id"], "event_type": outbox_record["type"]},
    )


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
    processed = 0
    next_offsets: Dict[int, int] = {}

    for msg in messages:
        # Tombstones (value=None) carry no payload: skip applying them, but still count them and
        # commit their offset at the end so they are not redelivered forever.
        if msg.value is not None:
            op = msg.value.get("op")
            after = msg.value.get("after")
            lsn = int(msg.value["lsn"])
            if op in ("c", "u", "r") and after is not None:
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
                sink.delete_shipment(msg.key, lsn)
            # op == 'd' on an append sink is ignored: it cannot delete existing rows.
        processed += 1  # tombstones count as consumed messages too

        next_offsets[msg.partition] = max(next_offsets.get(msg.partition, 0), msg.offset + 1)

        # Crash AFTER the sink write but BEFORE any offset commit -> at-least-once redelivery.
        if crash_after_n is not None and processed == crash_after_n:
            raise SimulatedCrashError(
                f"Consumer crashed after {processed} messages before committing offsets"
            )

    for partition, next_offset in next_offsets.items():
        broker.commit_offset(topic, group_id, partition, next_offset)
    return processed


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
    lines = [ln for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    topic = "logix.cod.events"

    def load_broker() -> LocalKafkaBroker:
        broker = LocalKafkaBroker()
        broker.create_topic(topic, num_partitions=6)
        for ln in lines:
            rec = json.loads(ln)
            broker.produce(topic, key=rec["key"], value=rec["value"])
        return broker

    def metrics(sink: CodSinkTable) -> Dict[str, Any]:
        return {
            "count": sink.row_count(),
            "total": sink.total_cod_vnd(),
            "sha": sink.sha256_checksum(),
        }

    def crash_then_replay(sink: CodSinkTable, group_id: str) -> None:
        broker = load_broker()
        try:
            consume_batch_with_sink(broker, topic, group_id, sink, crash_after_n=crash_after_n)
        except SimulatedCrashError:
            pass  # offsets were never committed, so the replay re-reads from the start
        consume_batch_with_sink(broker, topic, group_id, sink)

    # 1. Golden: merge sink, no crash
    golden_sink = CodSinkTable(mode="merge")
    consume_batch_with_sink(load_broker(), topic, "golden", golden_sink)
    golden = metrics(golden_sink)

    # 2. Merge sink: crash + replay
    merge_sink = CodSinkTable(mode="merge")
    crash_then_replay(merge_sink, "merge-replay")
    merge = metrics(merge_sink)

    # 3. Append sink: no crash (control)
    baseline_sink = CodSinkTable(mode="append")
    consume_batch_with_sink(load_broker(), topic, "append-baseline", baseline_sink)
    baseline = metrics(baseline_sink)

    # 4. Append sink: crash + replay
    append_sink = CodSinkTable(mode="append")
    crash_then_replay(append_sink, "append-replay")
    append = metrics(append_sink)

    return {
        "golden_count": golden["count"],
        "golden_total_cod_vnd": golden["total"],
        "golden_sha256": golden["sha"],
        "merge_count": merge["count"],
        "merge_total_cod_vnd": merge["total"],
        "merge_sha256": merge["sha"],
        "merge_matches_golden": (
            merge["count"] == golden["count"]
            and merge["total"] == golden["total"]
            and merge["sha"] == golden["sha"]
        ),
        "append_count": append["count"],
        "append_total_cod_vnd": append["total"],
        "append_sha256": append["sha"],
        "append_corrupted": (
            append["count"] != golden["count"]
            or append["total"] != golden["total"]
            or append["sha"] != golden["sha"]
        ),
        "append_baseline_count": baseline["count"],
        "append_baseline_total_cod_vnd": baseline["total"],
        "append_baseline_sha256": baseline["sha"],
        "replay_extra_rows": append["count"] - baseline["count"],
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
    db = SourceDatabase()
    slot = "logix_cod_slot"
    db.create_replication_slot(slot, start_lsn=0)

    # Connector stops but the slot stays: it keeps pinning WAL while the source keeps writing.
    db.pause_connector(slot)
    db.write_noise_events(noise_writes)
    lag_while_paused = db.get_slot_lag_bytes(slot)
    alert_triggered = lag_while_paused > wal_alert_threshold_bytes

    # Recovery A: connector is back, heartbeat advances confirmed_flush_lsn past the noise.
    db.resume_connector(slot)
    db.emit_heartbeat(slot)
    lag_after_heartbeat = db.get_slot_lag_bytes(slot)

    # Recovery B: CDC no longer needed -> drop the slot, then WAL can be reclaimed.
    db.drop_replication_slot(slot)
    db.reclaim_wal()
    retained_after_drop = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_while_paused,
        "alert_triggered": alert_triggered,
        "lag_after_heartbeat_bytes": lag_after_heartbeat,
        "retained_wal_after_drop_bytes": retained_after_drop,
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
    previous = registry.get_latest_schema(subject)
    if previous is None:
        version = registry.register_raw(subject, candidate_schema)
        return {"compatible": True, "registered_version": version, "breaking_fields": [], "reasons": []}

    old_fields = {f["name"]: f for f in previous.get("fields", [])}
    breaking_fields: List[str] = []
    reasons: List[str] = []

    for field in candidate_schema.get("fields", []):
        name = field["name"]
        old = old_fields.get(name)
        if old is None:
            # New field: a new consumer reading old data has no value for it, so it needs a default.
            if "default" not in field and field.get("required", True):
                breaking_fields.append(name)
                reasons.append(f"Field '{name}' is required and has no default value")
        elif old.get("type") != field.get("type"):
            breaking_fields.append(name)
            reasons.append(
                f"Field '{name}' changed type from '{old.get('type')}' to '{field.get('type')}'"
            )

    if breaking_fields:
        return {
            "compatible": False,
            "registered_version": None,
            "breaking_fields": breaking_fields,
            "reasons": reasons,
        }

    version = registry.register_raw(subject, candidate_schema)
    return {"compatible": True, "registered_version": version, "breaking_fields": [], "reasons": []}


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 18 Smoke Run (Starter Template) ===")
    m1 = run_delete_visibility_drill()
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")
    print("Starter template ran cleanly without crashing. Now complete TODO 1-7!")


if __name__ == "__main__":
    main()
