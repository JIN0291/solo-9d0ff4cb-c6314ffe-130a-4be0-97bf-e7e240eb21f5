"""Prefetch engine with a strict two-block look-ahead window.

Semantics (from the task):

* The verifier always consumes one 4 KiB block at a time; ``next_block``
  returns the block at ``pointer`` and advances the pointer by one.
* ``seek(block)`` moves the pointer to an arbitrary block.
* Whenever there is a free slot the scheduler prefetches the two blocks
  starting at the read pointer (``pointer`` and ``pointer + 1``).
* A block that is already prefetched (ready) or is currently being
  prefetched (in flight) is never read from disk a second time: reads are
  coalesced per block index through futures.
* Active prefetch entries (in-flight + ready) total at most
  ``PREFETCH_WINDOW`` (2) blocks.
* After a seek, entries inside the new window ``[p, p+1]`` are retained;
  entries outside it are abandoned.  Their results are dropped when they
  arrive (``late_discarded``) or immediately when already ready
  (``dropped_ready``).
* A block demanded by ``next_block`` that has no covering entry is read
  on demand.  Demand reads do not occupy prefetch slots and are executed
  independently of old prefetch work, so after a jump outside the old
  range the new first block is served even while the old prefetch has
  not finished.

Short-read / disk-failure semantics (the retry fix):

* A backend read failure (short read, I/O error, ...) surfaces as
  :class:`BlockReadError` carrying the block index.  The pointer is **not**
  advanced and the failed coalesced entry is removed, so the next
  ``next_block`` issues a fresh read for the same block instead of
  replaying the cached exception.
* The background scheduler never restarts a failed prefetch by itself:
  the failed entry stays in the table as a poison marker until the
  verifier explicitly fetches that block (``_schedule_locked`` skips
  indices already present).  Retries are therefore driven only by
  ``next_block`` calls.
* While a retry read is in flight, every concurrent ``next_block`` call
  for the same pointer waits on the same ``Entry`` future and thus shares
  the single disk read.  If the shared read fails, the whole batch gets
  ``BlockReadError`` for that block and no automatic retry is started;
  the caller must issue a new request later.  If it succeeds, the waiting
  callers linearize through the pointer one block at a time, so concurrent
  fetches still advance in order and every block is delivered once.

The engine is thread-safe.  Pointer transitions are linearized by the
short-lived state lock ``_lock`` (RLock); it protects the entry tables
and counters and is never held while waiting on a backend read.
``_op_lock`` serializes ``seek`` / ``reset`` against each other;
``next_block`` deliberately does not hold it across I/O so concurrent
fetch requests can coalesce onto one in-flight read.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Set

from .blocks import BLOCK_SIZE

PREFETCH_WINDOW = 2


class ImageEOFError(RuntimeError):
    """Raised when ``next_block`` is called past the last block."""

    def __init__(self, pointer: int, block_count: int):
        super().__init__(f"end of image: pointer={pointer}, block_count={block_count}")
        self.pointer = pointer
        self.block_count = block_count


class BlockReadError(RuntimeError):
    """A backend read of the current block failed (e.g. a short read).

    The read pointer stays at :attr:`block_index`; the failed entry has
    been removed so the next ``next_block`` call performs a fresh retry.
    All concurrent callers attached to the same coalesced read receive
    the same error.  ``retriable`` is always true: the failure is treated
    as a transient medium error and the caller decides when to retry.
    """

    code = "BLOCK_READ_FAILED"
    retriable = True

    def __init__(self, block_index: int, cause: Optional[BaseException] = None):
        self.block_index = block_index
        self.cause = cause
        message = f"block {block_index} read failed"
        if cause is not None:
            message += f": {type(cause).__name__}: {cause}"
        super().__init__(message)


def _future_failed(future: Future) -> bool:
    """True if a completed future was cancelled or finished with an error."""
    if future.cancelled():
        return True
    if not future.done():
        return False
    try:
        return future.exception() is not None
    except BaseException:  # pragma: no cover - defensive around CancelledError
        return True


@dataclass
class Entry:
    """One coalesced block read owned by the engine."""

    index: int
    future: Future
    kind: str  # "prefetch", "demand" (first read), or "retry" (after failure)
    generation: int
    stale: bool = False
    was_ready_at_abandon: bool = False


class PrefetchEngine:
    def __init__(
        self,
        backend: Any,
        *,
        block_size: int = BLOCK_SIZE,
        window: int = PREFETCH_WINDOW,
        workers: int = 8,
    ) -> None:
        self.backend = backend
        self.block_size = block_size
        self.window = window
        self._pool = ThreadPoolExecutor(
            max_workers=workers, thread_name_prefix="block-read"
        )

        self._lock = threading.RLock()
        # Mutually serializes seek/reset (the pointer-reconciliation
        # operations).  ``next_block`` is deliberately not serialized here:
        # its read wait must stay shareable across concurrent callers, and
        # the pointer transition is linearized under ``_lock`` instead.
        self._op_lock = threading.Lock()

        self._pointer = 0
        # Active entries only (retained / current).  Abandoned entries move
        # to ``_orphans`` (in flight) or are accounted as ready-dropped.
        self._entries: Dict[int, Entry] = {}
        self._orphans: List[Entry] = []

        self._generation = 0
        self.late_discarded = 0
        self.dropped_ready = 0
        self.consumed_blocks = 0
        self.max_prefetch_occupancy = 0

        # Number of backend read attempts that ended in failure (one per
        # exceptional Entry future, i.e. one per actual disk read attempt).
        self.read_failures = 0
        # Structured info about the most recent failure surfaced to a
        # ``next_block`` caller (None after reset / successful reads... it
        # is kept as the last failure for observability).
        self.last_read_error: Optional[Dict[str, Any]] = None
        # Blocks whose most recent current-block read failed and whose
        # entry was removed; the next read for them is labelled "retry".
        self._retry_markers: Set[int] = set()
        # Gauge of ``next_block`` callers currently blocked on a read
        # future.  Lets tests/demos wait until a whole concurrent batch
        # has coalesced onto one in-flight read before releasing a hold.
        self._next_waiters = 0

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------

    def shutdown(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)
        close = getattr(self.backend, "close", None)
        if callable(close):
            close()

    # ------------------------------------------------------------------
    # scheduling internals (caller holds ``_lock``)
    # ------------------------------------------------------------------

    def _targets_locked(self, pointer: int) -> List[int]:
        count = self.backend.block_count
        if pointer >= count:
            return []
        return [i for i in (pointer, pointer + 1) if i < count]

    def _prefetch_occupancy_locked(self) -> int:
        return sum(1 for e in self._entries.values() if e.kind == "prefetch")

    def _start_locked(self, index: int, kind: str) -> Entry:
        generation = self._generation
        future: Future = self._pool.submit(
            self.backend.read_block, index, kind=kind
        )
        entry = Entry(index=index, future=future, kind=kind, generation=generation)
        self._entries[index] = entry
        if kind == "prefetch":
            occupancy = self._prefetch_occupancy_locked()
            if occupancy > self.max_prefetch_occupancy:
                self.max_prefetch_occupancy = occupancy
        future.add_done_callback(lambda _f, e=entry: self._on_read_done(e))
        return entry

    def _schedule_locked(self) -> List[int]:
        """Fill the two-block window from the current pointer."""
        started: List[int] = []
        for index in self._targets_locked(self._pointer):
            if index in self._entries:
                # Already ready, in flight (prefetch or transient demand).
                continue
            if self._prefetch_occupancy_locked() >= self.window:
                break  # no free prefetch slot
            self._start_locked(index, "prefetch")
            started.append(index)
        return started

    def _on_read_done(self, entry: Entry) -> None:
        """Completion callback: count failures and account for abandoned reads."""
        with self._lock:
            if entry.generation != self._generation:
                return  # belongs to a reset epoch; result is irrelevant
            failed = _future_failed(entry.future)
            if not entry.stale:
                # Active entry; its future carries the result/error that
                # ``next_block`` waits on.  Count the failed read attempt
                # exactly once (this callback fires once per Entry).
                if failed:
                    self.read_failures += 1
                return
            # Abandoned by a seek (or reset cleared us before marking).
            if failed:
                self.read_failures += 1
            elif not entry.was_ready_at_abandon and not entry.future.cancelled():
                exc = entry.future.exception()
                if exc is None:
                    self.late_discarded += 1
            try:
                self._orphans.remove(entry)
            except ValueError:
                pass

    def _on_current_read_failed(
        self, index: int, entry: Entry, exc: BaseException
    ) -> None:
        """Clean up after a ``next_block`` wait on a failed current read.

        Every waiter on the same coalesced future calls this; the table
        update is idempotent.  Only the entry that is still the active
        entry for the unchanged pointer is removed -- a concurrent seek
        or reset may already have invalidated it, in which case the
        caller still receives :class:`BlockReadError` for the block it
        asked for but no state is touched here.
        """
        with self._lock:
            if (
                entry.generation == self._generation
                and self._pointer == index
                and self._entries.get(index) is entry
            ):
                self._entries.pop(index, None)
                self._retry_markers.add(index)
                self.last_read_error = {
                    "block": index,
                    "error_type": type(exc).__name__,
                    "message": str(exc),
                    "ts": round(time.time(), 3),
                }

    # ------------------------------------------------------------------
    # public operations
    # ------------------------------------------------------------------

    def next_block(self) -> Dict[str, Any]:
        """Consume one 4 KiB block at the pointer and advance it.

        Concurrency / retry model
        -------------------------
        Each iteration looks up the entry covering the current pointer and
        waits on its future **outside** the state lock.  Reads are merged
        per block, so concurrent calls arriving while a (re)read is in
        flight share that one disk read.

        On success the caller atomically claims the pointer transition:
        only the call whose pointer still matches the entry consumes the
        block and advances; sibling waiters on the same shared read loop
        and take the next block.  Hence a concurrent batch advances in
        pointer order and every block is delivered exactly once.

        On failure :class:`BlockReadError` is raised for the requested
        block, the pointer stays put and the failed entry is removed;
        all waiters of the same failed read report the same block error.
        No retry is started automatically: the next caller gets a fresh
        read attempt (labelled ``retry`` in the read log).
        """
        while True:
            with self._lock:
                pointer_before = self._pointer
                if pointer_before >= self.backend.block_count:
                    raise ImageEOFError(pointer_before, self.backend.block_count)

                entry = self._entries.get(pointer_before)
                if (
                    entry is not None
                    and not entry.stale
                    and not _future_failed(entry.future)
                ):
                    # Covered by a ready/in-flight read: a prefetch entry,
                    # or a demand/retry read another caller started and the
                    # rest of this batch is coalescing onto.
                    origin = entry.kind
                    already_done = entry.future.done()
                else:
                    # No usable entry for the current block.  A completed
                    # failed entry (background prefetch error that reached
                    # the pointer) or a retry marker means this fresh read
                    # is the explicit retry of a failed block.
                    failed_entry = entry is not None and _future_failed(
                        entry.future
                    )
                    retrying = failed_entry or pointer_before in self._retry_markers
                    kind = "retry" if retrying else "demand"
                    self._retry_markers.discard(pointer_before)
                    entry = self._start_locked(pointer_before, kind)
                    origin = kind
                    already_done = False

            # Wait outside the state lock so completion callbacks and other
            # state operations can proceed.  Every concurrent caller that
            # found the same entry blocks here on the same future.
            with self._lock:
                self._next_waiters += 1
            try:
                data = entry.future.result()
            except Exception as exc:  # short read / OSError / device fault ...
                self._on_current_read_failed(pointer_before, entry, exc)
                raise BlockReadError(pointer_before, exc) from exc
            finally:
                with self._lock:
                    self._next_waiters -= 1

            with self._lock:
                # Linearization point for the pointer transition.  If a
                # sibling waiter on the shared read already consumed this
                # block, or a seek/reset moved the pointer / generation,
                # re-evaluate against the new state instead of consuming
                # the same block twice.
                if (
                    entry.generation != self._generation
                    or self._pointer != pointer_before
                ):
                    continue

                current = self._entries.get(pointer_before)
                if current is entry:
                    self._entries.pop(pointer_before, None)
                self._pointer = pointer_before + 1
                self.consumed_blocks += 1

                if origin == "prefetch":
                    served_from = (
                        "prefetch-ready" if already_done else "prefetch-inflight"
                    )
                    reused = True
                elif origin == "retry":
                    # Fresh read issued after a failure (possibly shared by
                    # a whole concurrent batch); it is not a prefetch reuse.
                    served_from = "retry"
                    reused = False
                else:
                    served_from = "demand"
                    reused = False

                started = self._schedule_locked()
                snapshot = self._snapshot_locked()

            return {
                "index": pointer_before,
                "data": data,
                "served_from": served_from,
                "reused_prefetch": reused,
                "pointer_before": pointer_before,
                "pointer_after": self._pointer,
                "schedule_started": started,
                "status": snapshot,
            }

    def seek(self, block: int) -> Dict[str, Any]:
        """Move the read pointer to ``block`` and reconcile prefetches."""
        if not isinstance(block, int) or isinstance(block, bool):
            raise ValueError("block must be an integer")
        if block < 0 or block > self.backend.block_count:
            raise ValueError(
                f"block {block} out of range [0, {self.backend.block_count}]"
            )

        with self._op_lock:
            with self._lock:
                pointer_before = self._pointer
                new_targets: Set[int] = set(self._targets_locked(block))

                retained: List[int] = []
                discarded: List[int] = []
                for index, entry in list(self._entries.items()):
                    if index in new_targets:
                        retained.append(index)
                        continue
                    # Out of the new window: abandon this prefetch.
                    entry.stale = True
                    self._entries.pop(index, None)
                    discarded.append(index)
                    if entry.future.done():
                        # Result already arrived and is simply not used.
                        entry.was_ready_at_abandon = True
                        self.dropped_ready += 1
                    else:
                        # Still in flight; its late result is dropped in
                        # ``_on_read_done``.
                        self._orphans.append(entry)

                self._pointer = block
                started = self._schedule_locked()
                snapshot = self._snapshot_locked()

        return {
            "pointer_before": pointer_before,
            "pointer_after": block,
            "retained_blocks": sorted(retained),
            "discarded_blocks": sorted(discarded),
            "started_prefetch": started,
            "snapshot": snapshot,
        }

    def reset(self) -> None:
        """Reset pointer, prefetch state and engine counters."""
        with self._op_lock:
            with self._lock:
                self._generation += 1
                for entry in list(self._entries.values()):
                    entry.stale = True
                    entry.future.cancel()
                for entry in self._orphans:
                    entry.stale = True
                self._entries.clear()
                self._orphans.clear()
                self._pointer = 0
                self.late_discarded = 0
                self.dropped_ready = 0
                self.consumed_blocks = 0
                self.max_prefetch_occupancy = 0
                self.read_failures = 0
                self.last_read_error = None
                self._retry_markers.clear()
        reset_counts = getattr(self.backend, "reset_counts", None)
        if callable(reset_counts):
            reset_counts()

    # ------------------------------------------------------------------
    # observability
    # ------------------------------------------------------------------

    def wait_idle(
        self, timeout: float = 5.0, include_orphans: bool = False
    ) -> Dict[str, Any]:
        """Wait until all active prefetch/demand reads have completed."""
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            with self._lock:
                active_inflight = [
                    e for e in self._entries.values() if not e.future.done()
                ]
                orphan_inflight = [
                    e for e in self._orphans if not e.future.done()
                ]
                if not active_inflight and not (
                    include_orphans and orphan_inflight
                ):
                    return self._snapshot_locked()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    f"engine did not settle within {timeout}s "
                    f"(active_inflight={len(active_inflight)}, "
                    f"orphan_inflight={len(orphan_inflight)})"
                )
            time.sleep(0.005)

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def _snapshot_locked(self) -> Dict[str, Any]:
        prefetch_entries = [
            e for e in self._entries.values() if e.kind == "prefetch"
        ]
        ready: List[int] = []
        in_flight: List[int] = []
        failed: List[int] = []
        for e in sorted(prefetch_entries, key=lambda x: x.index):
            if e.future.done():
                if _future_failed(e.future):
                    failed.append(e.index)
                else:
                    ready.append(e.index)
            else:
                in_flight.append(e.index)

        active_blocks = sorted(e.index for e in prefetch_entries)
        active_reads = [
            {
                "block": e.index,
                "kind": e.kind,
                "state": (
                    "failed"
                    if _future_failed(e.future)
                    else "ready"
                    if e.future.done()
                    else "in_flight"
                ),
            }
            for e in sorted(self._entries.values(), key=lambda x: x.index)
        ]
        return {
            "generation": self._generation,
            "pointer": self._pointer,
            "next_waiters": self._next_waiters,
            "block_count": self.backend.block_count,
            "block_size": self.block_size,
            "eof": self._pointer >= self.backend.block_count,
            "window_blocks": self.window,
            "prefetch": {
                "active_count": len(prefetch_entries),
                "active_blocks": active_blocks,
                "ready_blocks": ready,
                "in_flight_blocks": in_flight,
                "failed_blocks": failed,
                "max_occupancy_observed": self.max_prefetch_occupancy,
                "capacity": self.window,
            },
            "active_reads": active_reads,
            "last_read_error": dict(self.last_read_error)
            if self.last_read_error
            else None,
            "counters": {
                "consumed_blocks": self.consumed_blocks,
                "disk_reads": self.backend.read_count(),
                "read_failures": self.read_failures,
                "late_discarded_results": self.late_discarded,
                "dropped_ready_blocks": self.dropped_ready,
            },
            "orphans_in_flight": sorted(
                e.index for e in self._orphans if not e.future.done()
            ),
        }
