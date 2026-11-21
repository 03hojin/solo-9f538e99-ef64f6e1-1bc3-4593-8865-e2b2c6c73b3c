"""Persistence for rehearsals and reservations.

Schema v2 (current) keeps the two kinds of state apart:

* ``rehearsals(rehearsal_id, doc, version)`` -- one JSON document per
  rehearsal holding the scenario (links, tunnels, order) and the progress
  (``moved`` flags, pending reservation id).  Its size only depends on the
  scenario, never on the drill's history.
* ``reservations(reservation_id PRIMARY KEY, rehearsal_id, ...)`` -- one row
  per reservation.  History accumulates here, but rows are only ever touched
  by primary-key lookup, so every operation reads, parses and rewrites a
  constant number of reservation records no matter how many cancel/re-reserve
  cycles the rehearsal has been through.

Schema v1 (legacy) stored everything -- including the whole reservation
history -- in a single JSON document per rehearsal, so every read parsed and
every write rewrote all historical reservations.  :meth:`SqliteStore.initialize`
upgrades a v1 file in one transaction: the old table is renamed to
``rehearsals_v1`` (kept as an archive) and its rows are split into the v2
tables.  Pending reservation ids keep working after the upgrade.

Writes go through :meth:`Store.replace`, which commits the rehearsal document
(compare-and-set on a monotonically increasing ``version``) and at most one
reservation upsert in a single ``BEGIN IMMEDIATE`` transaction.  Two
concurrent writers -- threads, or two service instances sharing the SQLite
file -- therefore cannot interleave: the loser gets :class:`StoreConflict`
and the engine retries its (pure, already validated) transition against the
fresh state.  A failed write rolls the transaction back, leaving the previous
document and reservation rows untouched.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from abc import ABC, abstractmethod
from typing import Any

SCHEMA_VERSION = 2


class StoreConflict(Exception):
    """The document changed between read and write (or the file was busy)."""


class Store(ABC):
    @abstractmethod
    def initialize(self) -> None: ...

    @abstractmethod
    def close(self) -> None: ...

    @abstractmethod
    def get(self, rehearsal_id: str) -> tuple[dict[str, Any], int] | None:
        """Return ``(document, version)`` or ``None``.

        The document holds the rehearsal's scenario and progress only; it
        never contains reservation history.
        """

    @abstractmethod
    def get_reservation(
        self, rehearsal_id: str, reservation_id: str
    ) -> dict[str, Any] | None:
        """Return one reservation record owned by the rehearsal, or ``None``."""

    @abstractmethod
    def create(self, document: dict[str, Any]) -> int:
        """Insert a new document; returns version 1."""

    @abstractmethod
    def replace(
        self,
        rehearsal_id: str,
        expected_version: int,
        document: dict[str, Any],
        reservation: dict[str, Any] | None = None,
    ) -> int:
        """Atomically replace ``document`` if the stored version matches.

        When ``reservation`` is given, that single reservation record is
        upserted in the same transaction, so the reservation outcome, the
        active paths and (derived) bandwidth usage take effect together.  If
        the version check fails, nothing is written.
        """


class MemoryStore(Store):
    def __init__(self) -> None:
        self._docs: dict[str, tuple[dict[str, Any], int]] = {}
        self._reservations: dict[str, tuple[str, dict[str, Any]]] = {}
        self._lock = threading.Lock()

    @staticmethod
    def _copy(document: dict[str, Any]) -> dict[str, Any]:
        return json.loads(json.dumps(document))

    def initialize(self) -> None:  # pragma: no cover - nothing to do
        pass

    def close(self) -> None:  # pragma: no cover - nothing to do
        pass

    def get(self, rehearsal_id: str) -> tuple[dict[str, Any], int] | None:
        with self._lock:
            entry = self._docs.get(rehearsal_id)
            if entry is None:
                return None
            return self._copy(entry[0]), entry[1]

    def get_reservation(
        self, rehearsal_id: str, reservation_id: str
    ) -> dict[str, Any] | None:
        with self._lock:
            entry = self._reservations.get(reservation_id)
            if entry is None or entry[0] != rehearsal_id:
                return None
            return self._copy(entry[1])

    def create(self, document: dict[str, Any]) -> int:
        with self._lock:
            rehearsal_id = document["rehearsal_id"]
            if rehearsal_id in self._docs:
                raise StoreConflict(rehearsal_id)
            self._docs[rehearsal_id] = (self._copy(document), 1)
            return 1

    def replace(
        self,
        rehearsal_id: str,
        expected_version: int,
        document: dict[str, Any],
        reservation: dict[str, Any] | None = None,
    ) -> int:
        with self._lock:
            entry = self._docs.get(rehearsal_id)
            if entry is None or entry[1] != expected_version:
                raise StoreConflict(rehearsal_id)
            version = expected_version + 1
            self._docs[rehearsal_id] = (self._copy(document), version)
            if reservation is not None:
                self._reservations[reservation["reservation_id"]] = (
                    rehearsal_id,
                    self._copy(reservation),
                )
            return version


class SqliteStore(Store):
    def __init__(self, path: str) -> None:
        self._path = path
        self._lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None

    def _connect(self) -> sqlite3.Connection:
        if self._conn is None:
            parent = os.path.dirname(os.path.abspath(self._path))
            os.makedirs(parent, exist_ok=True)
            self._conn = sqlite3.connect(
                self._path, check_same_thread=False, isolation_level=None
            )
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=FULL")
            self._conn.execute("PRAGMA busy_timeout=5000")
        return self._conn

    # ----------------------------------------------------------- transactions
    @staticmethod
    def _begin(conn: sqlite3.Connection, conflict_key: str) -> None:
        """Start a write transaction; a busy file is reported as a conflict."""
        try:
            conn.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower():
                raise StoreConflict(conflict_key) from exc
            raise

    @staticmethod
    def _rollback(conn: sqlite3.Connection) -> None:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass

    # --------------------------------------------------------------- schema
    @staticmethod
    def _create_tables(conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS rehearsals (
                rehearsal_id TEXT PRIMARY KEY,
                doc          TEXT    NOT NULL,
                version      INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS reservations (
                reservation_id TEXT PRIMARY KEY,
                rehearsal_id   TEXT NOT NULL,
                tunnel_id      TEXT NOT NULL,
                sequence       INTEGER NOT NULL,
                status         TEXT NOT NULL,
                charge_json    TEXT NOT NULL,
                created_at     TEXT NOT NULL,
                resolved_at    TEXT
            )
            """
        )

    @staticmethod
    def _has_table(conn: sqlite3.Connection, name: str) -> bool:
        return (
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
                (name,),
            ).fetchone()
            is not None
        )

    def _migrate_from_v1(self, conn: sqlite3.Connection) -> None:
        """Split legacy single-document rehearsals into the v2 tables."""
        if not self._has_table(conn, "rehearsals"):
            return  # fresh database, nothing to migrate
        if self._has_table(conn, "reservations"):
            return  # already split; only the version stamp was missing
        conn.execute("ALTER TABLE rehearsals RENAME TO rehearsals_v1")
        self._create_tables(conn)
        rows = conn.execute(
            "SELECT rehearsal_id, doc, version FROM rehearsals_v1"
        ).fetchall()
        for rehearsal_id, raw, version in rows:
            document = json.loads(raw)
            reservations = document.pop("reservations", None) or {}
            conn.execute(
                "INSERT INTO rehearsals (rehearsal_id, doc, version) VALUES (?, ?, ?)",
                (rehearsal_id, json.dumps(document), version),
            )
            for reservation_id, r in reservations.items():
                conn.execute(
                    """
                    INSERT INTO reservations (
                        reservation_id, rehearsal_id, tunnel_id, sequence,
                        status, charge_json, created_at, resolved_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        reservation_id,
                        rehearsal_id,
                        r["tunnel_id"],
                        r["sequence"],
                        r["status"],
                        json.dumps(r["charge"]),
                        r["created_at"],
                        r["resolved_at"],
                    ),
                )

    def initialize(self) -> None:
        with self._lock:
            conn = self._connect()
            # One transaction: concurrent service instances starting on the
            # same file serialize here, and a crash mid-migration rolls back.
            self._begin(conn, "schema")
            try:
                version = conn.execute("PRAGMA user_version").fetchone()[0]
                if version < SCHEMA_VERSION:
                    self._migrate_from_v1(conn)
                    conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
                self._create_tables(conn)
                conn.execute("COMMIT")
            except Exception:
                self._rollback(conn)
                raise

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    # ----------------------------------------------------------------- reads
    def get(self, rehearsal_id: str) -> tuple[dict[str, Any], int] | None:
        with self._lock:
            row = self._connect().execute(
                "SELECT doc, version FROM rehearsals WHERE rehearsal_id = ?",
                (rehearsal_id,),
            ).fetchone()
        if row is None:
            return None
        return json.loads(row[0]), row[1]

    def get_reservation(
        self, rehearsal_id: str, reservation_id: str
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._connect().execute(
                """
                SELECT tunnel_id, sequence, status, charge_json, created_at,
                       resolved_at
                FROM reservations
                WHERE reservation_id = ? AND rehearsal_id = ?
                """,
                (reservation_id, rehearsal_id),
            ).fetchone()
        if row is None:
            return None
        return {
            "reservation_id": reservation_id,
            "tunnel_id": row[0],
            "sequence": row[1],
            "status": row[2],
            "charge": json.loads(row[3]),
            "created_at": row[4],
            "resolved_at": row[5],
        }

    # ---------------------------------------------------------------- writes
    def create(self, document: dict[str, Any]) -> int:
        rehearsal_id = document["rehearsal_id"]
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(
                    "INSERT INTO rehearsals (rehearsal_id, doc, version) VALUES (?, ?, 1)",
                    (rehearsal_id, json.dumps(document)),
                )
            except sqlite3.IntegrityError as exc:
                raise StoreConflict(rehearsal_id) from exc
            return 1

    def replace(
        self,
        rehearsal_id: str,
        expected_version: int,
        document: dict[str, Any],
        reservation: dict[str, Any] | None = None,
    ) -> int:
        with self._lock:
            conn = self._connect()
            self._begin(conn, rehearsal_id)
            try:
                cursor = conn.execute(
                    "UPDATE rehearsals SET doc = ?, version = version + 1 "
                    "WHERE rehearsal_id = ? AND version = ?",
                    (json.dumps(document), rehearsal_id, expected_version),
                )
                if cursor.rowcount != 1:
                    raise StoreConflict(rehearsal_id)
                if reservation is not None:
                    conn.execute(
                        """
                        INSERT INTO reservations (
                            reservation_id, rehearsal_id, tunnel_id, sequence,
                            status, charge_json, created_at, resolved_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(reservation_id) DO UPDATE SET
                            status = excluded.status,
                            resolved_at = excluded.resolved_at
                        """,
                        (
                            reservation["reservation_id"],
                            rehearsal_id,
                            reservation["tunnel_id"],
                            reservation["sequence"],
                            reservation["status"],
                            json.dumps(reservation["charge"]),
                            reservation["created_at"],
                            reservation["resolved_at"],
                        ),
                    )
            except Exception:
                # Roll back both writes: the previous document and reservation
                # rows stay exactly as they were.
                self._rollback(conn)
                raise
            try:
                conn.execute("COMMIT")
            except sqlite3.Error as exc:
                self._rollback(conn)
                if isinstance(exc, sqlite3.OperationalError) and "locked" in str(exc).lower():
                    raise StoreConflict(rehearsal_id) from exc
                raise
            return expected_version + 1
