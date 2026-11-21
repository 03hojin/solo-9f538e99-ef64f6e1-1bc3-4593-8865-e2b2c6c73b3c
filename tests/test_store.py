"""Store-level, migration, history-growth and concurrency properties."""

from __future__ import annotations

import json
import sqlite3
import threading

import pytest
from fastapi.testclient import TestClient

from app.engine import Engine
from app.main import create_app
from app.store import MemoryStore, SqliteStore, StoreConflict, SCHEMA_VERSION


def _reservation(reservation_id: str, status: str = "pending") -> dict:
    return {
        "reservation_id": reservation_id,
        "tunnel_id": "T1",
        "sequence": 1,
        "status": status,
        "charge": {"L2": 4},
        "created_at": "2026-01-01T00:00:00Z",
        "resolved_at": None if status == "pending" else "2026-01-01T00:01:00Z",
    }


# ------------------------------------------------------------------- stores
def test_sqlite_store_roundtrip(tmp_path):
    store = SqliteStore(str(tmp_path / "nested" / "dir" / "db.sqlite"))
    store.initialize()
    assert store.get("missing") is None
    assert store.get_reservation("missing", "res_nope") is None

    store.create({"rehearsal_id": "r1", "value": 1})
    document, version = store.get("r1")
    assert document == {"rehearsal_id": "r1", "value": 1}
    assert version == 1

    assert store.replace("r1", version, {"rehearsal_id": "r1", "value": 2}) == 2
    assert store.get("r1")[0]["value"] == 2

    with pytest.raises(StoreConflict):
        store.replace("r1", 1, {"rehearsal_id": "r1", "value": 3})
    with pytest.raises(StoreConflict):
        store.create({"rehearsal_id": "r1"})
    store.close()


def test_sqlite_store_reservation_roundtrip(tmp_path):
    store = SqliteStore(str(tmp_path / "db.sqlite"))
    store.initialize()
    store.create({"rehearsal_id": "r1", "pending": None})

    pending = _reservation("res_1")
    store.replace("r1", 1, {"rehearsal_id": "r1", "pending": "res_1"}, reservation=pending)
    assert store.get_reservation("r1", "res_1") == pending
    # Ids are scoped to their rehearsal.
    assert store.get_reservation("other_rehearsal", "res_1") is None

    resolved = _reservation("res_1", status="confirmed")
    store.replace("r1", 2, {"rehearsal_id": "r1", "pending": None}, reservation=resolved)
    stored = store.get_reservation("r1", "res_1")
    assert stored["status"] == "confirmed"
    assert stored["resolved_at"] == "2026-01-01T00:01:00Z"
    store.close()


def test_failed_replace_preserves_previous_state(tmp_path):
    """A compare-and-set loss writes nothing: no document, no reservation row."""
    store = SqliteStore(str(tmp_path / "db.sqlite"))
    store.initialize()
    store.create({"rehearsal_id": "r1", "pending": None})

    with pytest.raises(StoreConflict):
        store.replace(
            "r1",
            99,  # stale version -> the whole transaction must roll back
            {"rehearsal_id": "r1", "pending": "res_1"},
            reservation=_reservation("res_1"),
        )
    assert store.get("r1") == ({"rehearsal_id": "r1", "pending": None}, 1)
    assert store.get_reservation("r1", "res_1") is None
    store.close()


def test_mid_transaction_failure_rolls_back(tmp_path):
    """If the reservation write fails, the rehearsal document is untouched."""
    store = SqliteStore(str(tmp_path / "db.sqlite"))
    store.initialize()
    store.create({"rehearsal_id": "r1", "pending": None})

    with pytest.raises(KeyError):
        store.replace(
            "r1",
            1,
            {"rehearsal_id": "r1", "pending": "res_bad"},
            reservation={"reservation_id": "res_bad"},  # missing fields
        )
    assert store.get("r1") == ({"rehearsal_id": "r1", "pending": None}, 1)
    assert store.get_reservation("r1", "res_bad") is None

    # The connection is still usable after the rollback.
    store.replace("r1", 1, {"rehearsal_id": "r1", "pending": None}, reservation=None)
    assert store.get("r1")[1] == 2
    store.close()


def test_initialize_stamps_schema_version_and_is_idempotent(tmp_path):
    path = str(tmp_path / "fresh.db")
    store = SqliteStore(path)
    store.initialize()
    store.initialize()  # second call is a no-op
    store.close()

    conn = sqlite3.connect(path)
    assert conn.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
    tables = {
        row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }
    assert {"rehearsals", "reservations"} <= tables
    conn.close()


def test_state_survives_restart(tmp_path, swap_scenario):
    path = str(tmp_path / "state.db")

    with TestClient(create_app(SqliteStore(path))) as client:
        created = client.post("/rehearsals", json=swap_scenario).json()
        rid = created["rehearsal_id"]
        reservation = client.post(f"/rehearsals/{rid}/reservations").json()

    with TestClient(create_app(SqliteStore(path))) as client:
        view = client.get(f"/rehearsals/{rid}").json()
        assert view["pending"]["reservation_id"] == reservation["reservation_id"]
        confirmed = client.post(
            f"/rehearsals/{rid}/reservations/{reservation['reservation_id']}/confirm"
        )
        assert confirmed.status_code == 200


# ----------------------------------------------------------- v1 -> v2 upgrade
def _write_v1_database(path: str) -> None:
    """Recreate a database exactly as the pre-upgrade (schema v1) service did:
    one table, each document embedding the whole reservation history."""
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE rehearsals ("
        "rehearsal_id TEXT PRIMARY KEY, doc TEXT NOT NULL, version INTEGER NOT NULL)"
    )
    document = {
        "rehearsal_id": "reh_legacy",
        "created_at": "2026-01-01T00:00:00Z",
        "links": [
            {"link_id": "L1", "source": "A", "target": "B", "capacity": 10},
            {"link_id": "L2", "source": "A", "target": "B", "capacity": 10},
        ],
        "tunnels": [
            {
                "tunnel_id": "T1",
                "bandwidth": 4,
                "current_path": ["L1"],
                "target_path": ["L2"],
                "moved": False,
            },
            {
                "tunnel_id": "T2",
                "bandwidth": 3,
                "current_path": ["L2"],
                "target_path": ["L1"],
                "moved": False,
            },
        ],
        "order": ["T1", "T2"],
        # The drill kept cancelling and re-reserving the first step.
        "reservations": {
            "res_cancelled_1": {
                "reservation_id": "res_cancelled_1",
                "tunnel_id": "T1",
                "sequence": 1,
                "status": "cancelled",
                "charge": {"L2": 4},
                "created_at": "2026-01-01T00:01:00Z",
                "resolved_at": "2026-01-01T00:02:00Z",
            },
            "res_cancelled_2": {
                "reservation_id": "res_cancelled_2",
                "tunnel_id": "T1",
                "sequence": 1,
                "status": "cancelled",
                "charge": {"L2": 4},
                "created_at": "2026-01-01T00:03:00Z",
                "resolved_at": "2026-01-01T00:04:00Z",
            },
            "res_pending": {
                "reservation_id": "res_pending",
                "tunnel_id": "T1",
                "sequence": 1,
                "status": "pending",
                "charge": {"L2": 4},
                "created_at": "2026-01-01T00:05:00Z",
                "resolved_at": None,
            },
        },
        "pending": "res_pending",
    }
    conn.execute(
        "INSERT INTO rehearsals VALUES (?, ?, ?)",
        ("reh_legacy", json.dumps(document), 4),
    )
    conn.commit()
    conn.close()


def test_v1_database_upgrade_keeps_pending_ids_working(tmp_path):
    path = str(tmp_path / "legacy.db")
    _write_v1_database(path)

    with TestClient(create_app(SqliteStore(path))) as client:
        view = client.get("/rehearsals/reh_legacy").json()
        assert view["pending"]["reservation_id"] == "res_pending"
        assert view["pending"]["reserved"] == {"L2": 4}

        # Migrated history: stale ids are rejected with their specific reason.
        stale = client.post("/rehearsals/reh_legacy/reservations/res_cancelled_1/confirm")
        assert stale.status_code == 409
        assert stale.json()["error"] == "reservation_invalid"
        assert stale.json()["reason"] == "already_cancelled"

        # The pending id issued before the upgrade still resolves.
        done = client.post("/rehearsals/reh_legacy/reservations/res_pending/confirm")
        assert done.status_code == 200, done.text
        assert done.json()["status"] == "confirmed"
        assert done.json()["current_path"] == ["L2"]
        assert done.json()["released"] == {"L1": 4}

    # The upgrade persists across a service restart on the same file.
    with TestClient(create_app(SqliteStore(path))) as client:
        view = client.get("/rehearsals/reh_legacy").json()
        assert view["pending"] is None
        assert view["tunnels_moved"] == 1

        again = client.post("/rehearsals/reh_legacy/reservations/res_pending/cancel")
        assert again.status_code == 409
        assert again.json()["reason"] == "already_confirmed"

        unknown = client.post("/rehearsals/reh_legacy/reservations/res_never_existed/confirm")
        assert unknown.status_code == 409
        assert unknown.json()["reason"] == "unknown"

    # The legacy table is archived, not dropped, and the file is stamped v2.
    conn = sqlite3.connect(path)
    tables = {
        row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }
    assert {"rehearsals", "reservations", "rehearsals_v1"} <= tables
    archived = conn.execute(
        "SELECT doc FROM rehearsals_v1 WHERE rehearsal_id = 'reh_legacy'"
    ).fetchone()
    assert json.loads(archived[0])["reservations"]["res_pending"]["status"] == "pending"
    assert conn.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
    migrated = conn.execute(
        "SELECT status FROM reservations WHERE reservation_id = 'res_pending'"
    ).fetchone()
    assert migrated[0] == "confirmed"
    conn.close()


# ------------------------------------------------------------ history growth
def test_per_operation_work_does_not_grow_with_history(tmp_path, swap_scenario):
    """Repeated cancel/re-reserve cycles must not make later operations touch
    more reservation records: identical SQL statement counts at the start and
    after 30+ extra history rows, and every reservation read is by id."""
    store = SqliteStore(str(tmp_path / "history.db"))
    engine = Engine(store)
    engine.initialize()
    record = engine.create_rehearsal(
        [type("L", (), s) for s in swap_scenario["links"]],
        [type("T", (), s) for s in swap_scenario["tunnels"]],
    )
    rid = record.rehearsal_id

    statements: list[str] = []
    store._connect().set_trace_callback(statements.append)

    def drill_cycle(confirm: bool) -> int:
        """One view + reserve + resolve step; returns statements executed."""
        statements.clear()
        engine.view(rid)
        reservation = engine.reserve(rid)
        if confirm:
            engine.confirm(rid, reservation.reservation_id)
        else:
            engine.cancel(rid, reservation.reservation_id)
        return len(statements)

    first_confirm = drill_cycle(confirm=True)  # T1 moves; 1 history row
    first_cancel = drill_cycle(confirm=False)  # cancel/re-reserve T2 starts
    for _ in range(30):
        drill_cycle(confirm=False)
    last_cancel = drill_cycle(confirm=False)
    last_confirm = drill_cycle(confirm=True)  # T2 moves; rehearsal completes
    traced = list(statements)  # the last cycle's statements, before our checks

    # Same number of SQL statements at cycle #1 and after 30+ cancelled rows.
    assert first_cancel == last_cancel
    assert first_confirm == last_confirm

    # History really did accumulate -- one row per reservation ever made.
    rows = store._connect().execute("SELECT COUNT(*) FROM reservations").fetchone()[0]
    assert rows == 34

    # Every reservation read went by primary key; nothing scanned the history.
    for statement in traced:
        upper = statement.upper()
        if upper.startswith("SELECT") and "FROM RESERVATIONS" in upper:
            assert "RESERVATION_ID" in upper

    # The rehearsal document never grew: it carries no reservation history.
    document, _ = store.get(rid)
    assert "reservations" not in document
    assert len(json.dumps(document)) < 2000  # bounded by the scenario alone
    store.close()


# -------------------------------------------------------------- concurrency
def _engine():
    store = MemoryStore()
    engine = Engine(store)
    engine.initialize()
    return engine


def _create(engine, swap_scenario):
    return engine.create_rehearsal(
        [type("L", (), s) for s in swap_scenario["links"]],
        [type("T", (), s) for s in swap_scenario["tunnels"]],
    )


def test_only_one_of_many_parallel_reservations_wins(swap_scenario):
    engine = _engine()
    record = _create(engine, swap_scenario)
    results: list[str] = []
    barrier = threading.Barrier(8)

    def worker():
        barrier.wait()
        try:
            engine.reserve(record.rehearsal_id)
            results.append("ok")
        except Exception as exc:  # noqa: BLE001 - we inspect the type name
            results.append(type(exc).__name__)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert results.count("ok") == 1
    assert results.count("StepConflict") == 7
    view = engine.view(record.rehearsal_id)[0]
    assert view.pending is not None


def test_parallel_confirm_and_cancel_resolve_once(swap_scenario):
    engine = _engine()
    record = _create(engine, swap_scenario)
    reservation = engine.reserve(record.rehearsal_id)

    outcomes: list[str] = []
    barrier = threading.Barrier(6)

    def confirm_worker():
        barrier.wait()
        try:
            engine.confirm(record.rehearsal_id, reservation.reservation_id)
            outcomes.append("confirmed")
        except Exception as exc:  # noqa: BLE001
            outcomes.append(type(exc).__name__)

    def cancel_worker():
        barrier.wait()
        try:
            engine.cancel(record.rehearsal_id, reservation.reservation_id)
            outcomes.append("cancelled")
        except Exception as exc:  # noqa: BLE001
            outcomes.append(type(exc).__name__)

    threads = [threading.Thread(target=confirm_worker) for _ in range(3)]
    threads += [threading.Thread(target=cancel_worker) for _ in range(3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert (outcomes.count("confirmed") + outcomes.count("cancelled")) == 1
    assert outcomes.count("ReservationInvalid") == 5


def test_two_instances_sharing_one_sqlite_file_resolve_once(tmp_path, swap_scenario):
    """Two service instances (separate connections, one SQLite file): racing
    confirms/cancels of the same reservation have exactly one winner."""
    path = str(tmp_path / "shared.db")

    def make_engine() -> Engine:
        engine = Engine(SqliteStore(path))
        engine.initialize()
        return engine

    engine_a = make_engine()
    engine_b = make_engine()
    record = _create(engine_a, swap_scenario)
    reservation = engine_a.reserve(record.rehearsal_id)

    outcomes: list[str] = []
    barrier = threading.Barrier(8)

    def confirm_via(engine):
        barrier.wait()
        try:
            engine.confirm(record.rehearsal_id, reservation.reservation_id)
            outcomes.append("confirmed")
        except Exception as exc:  # noqa: BLE001
            outcomes.append(type(exc).__name__)

    def cancel_via(engine):
        barrier.wait()
        try:
            engine.cancel(record.rehearsal_id, reservation.reservation_id)
            outcomes.append("cancelled")
        except Exception as exc:  # noqa: BLE001
            outcomes.append(type(exc).__name__)

    threads: list[threading.Thread] = []
    for engine in (engine_a, engine_b):
        threads += [threading.Thread(target=confirm_via, args=(engine,)) for _ in range(2)]
        threads += [threading.Thread(target=cancel_via, args=(engine,)) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert outcomes.count("confirmed") + outcomes.count("cancelled") == 1
    assert outcomes.count("ReservationInvalid") == 7

    # Both instances read back the same final state.
    assert (
        engine_a.view(record.rehearsal_id)[0].to_document()
        == engine_b.view(record.rehearsal_id)[0].to_document()
    )
    engine_a.close()
    engine_b.close()
