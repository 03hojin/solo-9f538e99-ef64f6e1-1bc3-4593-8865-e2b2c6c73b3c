"""Rehearsal engine.

All state transitions live here.  They run under a process-wide lock *and* are
committed through the store's compare-and-set transaction, so concurrent
requests (threads, or several service instances sharing the SQLite file) can
never interleave two half-applied transitions.  A lost race is retried: every
transition is a pure function of the freshly loaded state, and re-validation
is part of it, so a retry re-evaluates the world instead of replaying a stale
decision.

Each transition commits the rehearsal document and at most one reservation
record in a single store transaction, so the reservation outcome, the active
paths and the (derived) bandwidth usage always take effect together -- and a
failed write leaves the previous state untouched.  Reservation history lives
in its own table and is only ever read by id: loading a rehearsal never
parses historical reservations.

Invariants
----------
* At most one *pending* reservation per rehearsal.
* Reservation requests are accepted only for the next tunnel of the stored
  order; anything else is rejected and changes nothing.
* A pending reservation holds bandwidth only on the target-path links that are
  *not* on the current path.  Links shared by both paths are already occupied
  by the tunnel's old path, so they are counted once, not twice.
* The old path keeps occupying bandwidth until its reservation is confirmed.
* Confirming switches the tunnel and implicitly frees the bandwidth that only
  the old path used.
* Cancelling drops the pending reservation and nothing else, so the step can be
  retried.
* Unknown or stale reservation ids never change state, and are reported as
  ``unknown`` / ``already_confirmed`` / ``already_cancelled``.
"""

from __future__ import annotations

import threading
import uuid
from datetime import datetime, timezone

from .domain import RehearsalRecord, ReservationRecord, TunnelRecord
from .errors import (
    Infeasible,
    RehearsalNotFound,
    ReservationInvalid,
    StepConflict,
)
from .planner import explain_infeasible, find_order
from .store import Store, StoreConflict
from .validation import build_scenario

MAX_WRITE_RETRIES = 5


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


class Engine:
    def __init__(self, store: Store) -> None:
        self._store = store
        self._lock = threading.RLock()

    def initialize(self) -> None:
        self._store.initialize()

    def close(self) -> None:
        self._store.close()

    # ------------------------------------------------------------- load/store
    def _load(self, rehearsal_id: str) -> tuple[RehearsalRecord, int]:
        entry = self._store.get(rehearsal_id)
        if entry is None:
            raise RehearsalNotFound(f"rehearsal {rehearsal_id!r} does not exist")
        document, version = entry
        return RehearsalRecord.from_document(document), version

    def _read(self, rehearsal_id: str) -> RehearsalRecord:
        return self._load(rehearsal_id)[0]

    def _reservation(
        self, rehearsal_id: str, reservation_id: str
    ) -> ReservationRecord | None:
        document = self._store.get_reservation(rehearsal_id, reservation_id)
        if document is None:
            return None
        return ReservationRecord.from_document(document)

    # ---------------------------------------------------------------- create
    def create_rehearsal(self, link_specs, tunnel_specs) -> RehearsalRecord:
        scenario = build_scenario(link_specs, tunnel_specs)
        order = find_order(scenario.links, scenario.tunnels)
        if order is None:
            raise Infeasible(explain_infeasible(scenario.links, scenario.tunnels))

        record = RehearsalRecord(
            rehearsal_id=_new_id("reh"),
            created_at=_now(),
            links=scenario.links,
            tunnels=scenario.tunnels,
            order=tuple(order),
        )
        with self._lock:
            self._store.create(record.to_document())
        return record

    # --------------------------------------------------------------- helpers
    @staticmethod
    def _usage(record: RehearsalRecord) -> dict[str, int]:
        used = {link.link_id: 0 for link in record.links}
        for tunnel in record.tunnels:
            for link_id in tunnel.active_path:
                used[link_id] += tunnel.bandwidth
        return used

    def _check_reservable(self, record: RehearsalRecord, tunnel: TunnelRecord) -> None:
        used = self._usage(record)
        capacities = {link.link_id: link.capacity for link in record.links}
        for link_id, bandwidth in tunnel.charge().items():
            if used[link_id] + bandwidth > capacities[link_id]:
                raise StepConflict(
                    f"link {link_id!r} has {capacities[link_id] - used[link_id]} Mbps "
                    f"free but reserving tunnel {tunnel.tunnel_id!r} needs "
                    f"{bandwidth} Mbps"
                )

    # --------------------------------------------------------------- reserve
    def reserve(self, rehearsal_id: str, tunnel_id: str | None = None) -> ReservationRecord:
        for _ in range(MAX_WRITE_RETRIES):
            with self._lock:
                record, version = self._load(rehearsal_id)
                self._validate_reserve(record, tunnel_id)
                assert record.next_tunnel_id is not None
                tunnel = record.tunnel(record.next_tunnel_id)
                assert tunnel is not None
                self._check_reservable(record, tunnel)

                reservation = ReservationRecord(
                    reservation_id=_new_id("res"),
                    tunnel_id=tunnel.tunnel_id,
                    sequence=record.sequence_of(tunnel.tunnel_id),
                    status="pending",
                    charge=tunnel.charge(),
                    created_at=_now(),
                )
                record.pending = reservation.reservation_id
                try:
                    self._store.replace(
                        rehearsal_id,
                        version,
                        record.to_document(),
                        reservation=reservation.to_document(),
                    )
                except StoreConflict:
                    continue
                return reservation
        raise StepConflict("the rehearsal is being modified concurrently; retry the request")

    @staticmethod
    def _validate_reserve(record: RehearsalRecord, tunnel_id: str | None) -> None:
        if record.pending is not None:
            raise StepConflict(
                f"reservation {record.pending!r} is still pending; "
                "confirm or cancel it first"
            )
        if record.completed:
            raise StepConflict("every tunnel has already been migrated; nothing to reserve")
        expected = record.next_tunnel_id
        if expected is None:  # pragma: no cover - completed covers this
            raise StepConflict("nothing left to reserve")
        if tunnel_id is not None and tunnel_id != expected:
            raise StepConflict(
                f"tunnels must be migrated in the planned order; next is {expected!r}, "
                f"not {tunnel_id!r}"
            )

    # --------------------------------------------------------------- resolve
    def confirm(
        self, rehearsal_id: str, reservation_id: str
    ) -> tuple[ReservationRecord, TunnelRecord]:
        for _ in range(MAX_WRITE_RETRIES):
            with self._lock:
                record, version = self._load(rehearsal_id)
                reservation = self._require_pending(record, reservation_id)

                tunnel = record.tunnel(reservation.tunnel_id)
                if tunnel is None:  # pragma: no cover - validated at creation
                    raise ReservationInvalid(
                        "reservation references an unknown tunnel",
                        reason=ReservationInvalid.REASON_UNKNOWN,
                    )
                self._check_reservable(record, tunnel)

                updated = TunnelRecord(
                    tunnel_id=tunnel.tunnel_id,
                    bandwidth=tunnel.bandwidth,
                    current_path=tunnel.current_path,
                    target_path=tunnel.target_path,
                    moved=True,
                )
                record.replace_tunnel(updated)
                reservation.status = "confirmed"
                reservation.resolved_at = _now()
                record.pending = None
                try:
                    self._store.replace(
                        rehearsal_id,
                        version,
                        record.to_document(),
                        reservation=reservation.to_document(),
                    )
                except StoreConflict:
                    continue
                return reservation, updated
        raise StepConflict("the rehearsal is being modified concurrently; retry the request")

    def cancel(self, rehearsal_id: str, reservation_id: str) -> ReservationRecord:
        for _ in range(MAX_WRITE_RETRIES):
            with self._lock:
                record, version = self._load(rehearsal_id)
                reservation = self._require_pending(record, reservation_id)

                reservation.status = "cancelled"
                reservation.resolved_at = _now()
                record.pending = None
                try:
                    self._store.replace(
                        rehearsal_id,
                        version,
                        record.to_document(),
                        reservation=reservation.to_document(),
                    )
                except StoreConflict:
                    continue
                return reservation
        raise StepConflict("the rehearsal is being modified concurrently; retry the request")

    def _require_pending(
        self, record: RehearsalRecord, reservation_id: str
    ) -> ReservationRecord:
        reservation = self._reservation(record.rehearsal_id, reservation_id)
        if reservation is None:
            raise ReservationInvalid(
                f"reservation {reservation_id!r} is unknown to rehearsal "
                f"{record.rehearsal_id!r}",
                reason=ReservationInvalid.REASON_UNKNOWN,
            )
        if reservation.status == "confirmed":
            raise ReservationInvalid(
                f"reservation {reservation_id!r} was already confirmed",
                reason=ReservationInvalid.REASON_CONFIRMED,
            )
        if reservation.status == "cancelled":
            raise ReservationInvalid(
                f"reservation {reservation_id!r} was already cancelled",
                reason=ReservationInvalid.REASON_CANCELLED,
            )
        if record.pending != reservation_id:
            # Defensive: a pending row that is not the rehearsal's current
            # pending reservation.  Unreachable through this engine, which
            # commits the document and the reservation in one transaction.
            raise ReservationInvalid(
                f"reservation {reservation_id!r} is no longer the active "
                "reservation of this rehearsal",
                reason=ReservationInvalid.REASON_UNKNOWN,
            )
        return reservation

    # ------------------------------------------------------------------ view
    def view(
        self, rehearsal_id: str
    ) -> tuple[RehearsalRecord, dict[str, int], dict[str, int], ReservationRecord | None]:
        with self._lock:
            record = self._read(rehearsal_id)
            used = self._usage(record)
            reserved = {link.link_id: 0 for link in record.links}
            pending = None
            if record.pending is not None:
                pending = self._reservation(rehearsal_id, record.pending)
            if pending is not None:
                for link_id, bandwidth in pending.charge.items():
                    reserved[link_id] += bandwidth
            return record, used, reserved, pending
