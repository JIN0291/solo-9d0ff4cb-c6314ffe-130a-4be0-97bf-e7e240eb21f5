"""Block sources and the instrumented read-only backend.

Two sources are supported behind one interface:

* :class:`FileSource` -- a local read-only disk image opened with
  ``O_RDONLY`` and read via ``os.pread`` (no shared offset, thread-safe).
* :class:`PatternSource` -- the built-in deterministic sample image used
  when ``IMAGE_PATH`` is unset.  Every block encodes its own index so
  reuse / jump correctness is directly observable.

:class:`InstrumentedBackend` wraps either source and adds:

* an exact ``disk_reads`` counter (one increment per 4 KiB block read
  issued to the source; the engine coalesces duplicate requests),
* a bounded read log for the "view actual disk reads" requirement,
* the :class:`~app.gate.PrefetchGate` hook that can pause one prefetch.
"""

from __future__ import annotations

import os
import struct
import threading
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional

from .gate import PrefetchGate

BLOCK_SIZE = 4096
_MAGIC = b"GSBPFIMG01"  # 10 bytes
_HOLD_TIMEOUT_DEFAULT = 60.0


@dataclass
class FaultRule:
    """Demo/test fault rule for one block.

    ``fail_left`` counts read attempts that must fail with a simulated
    short read.  ``hold_next`` makes the next read of the block block on
    ``hold_event`` (used to keep a retry in flight while concurrent
    ``next`` requests arrive and coalesce).
    """

    block: int
    fail_left: int = 0
    hold_next: bool = False
    hold_timeout: float = 30.0
    hold_active: bool = False
    hold_seq: int = 0


class FaultInjection:
    """Deterministic short-read / stuck-read injection for demos and tests.

    Completely inert until ``arm`` is called; the normal Compose demo and
    the shipped E2E scenarios never arm a rule, so production reads are
    unaffected.  It is the observable counterpart of the engine's
    short-read retry semantics:

    * ``arm(block, fail_times=n)`` makes the next ``n`` read attempts of
      that block raise ``OSError("short read ...")``.
    * ``arm(block, hold=True)`` blocks the next read of the block on an
      internal event until :meth:`release_hold`; a failure token attached
      to the same arm is consumed and raised only *after* the hold is
      released, which makes "one shared retry then the whole batch fails"
      deterministic.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._rules: Dict[int, FaultRule] = {}
        self._hold_events: Dict[int, threading.Event] = {}
        self._entered_events: Dict[int, threading.Event] = {}
        self._seq = 0

    def arm(
        self,
        block: int,
        *,
        fail_times: int = 1,
        hold: bool = False,
        hold_timeout: float = 30.0,
    ) -> Dict[str, Any]:
        if block < 0:
            raise ValueError("block must be >= 0")
        if fail_times < 0:
            raise ValueError("fail_times must be >= 0")
        with self._lock:
            rule = self._rules.get(block)
            if rule is None:
                rule = FaultRule(block=block)
                self._rules[block] = rule
            rule.fail_left += int(fail_times)
            if hold:
                rule.hold_next = True
                rule.hold_timeout = max(0.0, float(hold_timeout))
            return self.status_locked()

    def release_hold(self, block: Optional[int] = None) -> Dict[str, Any]:
        """Release held fault reads and cancel any pending one-shot hold."""
        events: List[threading.Event] = []
        with self._lock:
            for index, rule in list(self._rules.items()):
                if block is not None and index != block:
                    continue
                rule.hold_next = False
                event = self._hold_events.pop(index, None)
                self._entered_events.pop(index, None)
                if event is not None:
                    # Mark released synchronously; the blocked read thread
                    # performs the same idempotent cleanup after waking.
                    rule.hold_active = False
                    events.append(event)
            state = self.status_locked()
        for event in events:
            event.set()
        return state

    def clear(self) -> Dict[str, Any]:
        """Remove all rules and release every held fault read."""
        with self._lock:
            events = list(self._hold_events.values())
            self._rules.clear()
            self._hold_events.clear()
            self._entered_events.clear()
            state = self.status_locked()
        for event in events:
            event.set()
        return state

    def wait_entered(self, block: int, timeout: float = 5.0) -> bool:
        """Test/script helper: wait until a held read of ``block`` entered."""
        with self._lock:
            event = self._entered_events.get(block)
        return event.wait(timeout) if event is not None else False

    def before_read(self, index: int) -> Optional[str]:
        """Hook invoked by the backend before touching the source.

        Returns an error message when this attempt must fail with a
        simulated short read (the backend raises ``OSError``), otherwise
        ``None``.  May block on an armed hold.
        """
        hold_event: Optional[threading.Event] = None
        entered: Optional[threading.Event] = None
        hold_timeout = 30.0
        with self._lock:
            rule = self._rules.get(index)
            if rule is not None and rule.hold_next and not rule.hold_active:
                rule.hold_next = False
                rule.hold_active = True
                rule.hold_seq = self._seq + 1
                self._seq += 1
                hold_timeout = rule.hold_timeout
                hold_event = threading.Event()
                entered = threading.Event()
                self._hold_events[index] = hold_event
                self._entered_events[index] = entered

        if hold_event is not None:
            assert entered is not None
            entered.set()
            # Wait without holding the controller lock.  The safety timeout
            # mirrors the gate's valve so a forgotten release cannot pin a
            # block-read worker forever.
            env_timeout = os.environ.get("FAULT_HOLD_TIMEOUT_SECONDS", "").strip()
            timeout = float(env_timeout) if env_timeout else hold_timeout
            hold_event.wait(timeout)
            with self._lock:
                rule = self._rules.get(index)
                if rule is not None:
                    rule.hold_active = False
                self._hold_events.pop(index, None)
                self._entered_events.pop(index, None)

        with self._lock:
            rule = self._rules.get(index)
            if rule is not None and rule.fail_left > 0:
                rule.fail_left -= 1
                remaining = rule.fail_left
                return (
                    f"short read on block {index}: simulated fault "
                    f"(failures remaining for block: {remaining})"
                )
        return None

    def status(self) -> Dict[str, Any]:
        with self._lock:
            return self.status_locked()

    def status_locked(self) -> Dict[str, Any]:
        rules: List[Dict[str, Any]] = []
        held_block: Optional[int] = None
        for index, rule in sorted(self._rules.items()):
            held = rule.hold_active and index in self._hold_events
            if held and held_block is None:
                held_block = index
            rules.append(
                {
                    "block": index,
                    "fail_remaining": rule.fail_left,
                    "hold_armed": rule.hold_next,
                    "held": held,
                    "hold_seq": rule.hold_seq if held else None,
                }
            )
        return {
            "active": bool(rules),
            "held_block": held_block,
            "rules": rules,
        }


def block_pattern(index: int, block_size: int = BLOCK_SIZE) -> bytes:
    """Deterministic 4 KiB sample block whose header encodes ``index``."""
    if block_size < 32:
        raise ValueError("block_size must be at least 32")
    buf = bytearray(block_size)
    buf[0 : len(_MAGIC)] = _MAGIC
    struct.pack_into("<Q", buf, 16, index)
    struct.pack_into("<Q", buf, 24, block_size)
    fill = 0x41 + (index % 26)
    buf[32:block_size] = bytes([fill]) * (block_size - 32)
    return bytes(buf)


def decode_block_index(data: bytes) -> Optional[int]:
    """Return the encoded block index for a sample block, if present."""
    if len(data) >= 32 and data[: len(_MAGIC)] == _MAGIC:
        return struct.unpack_from("<Q", data, 16)[0]
    return None


class PatternSource:
    """In-memory deterministic sample disk (default built-in image)."""

    def __init__(self, block_count: int = 32, block_size: int = BLOCK_SIZE):
        if block_count < 1:
            raise ValueError("block_count must be >= 1")
        self.block_count = block_count
        self.block_size = block_size
        self.size_bytes = block_count * block_size
        self.label = f"pattern-sample:{block_count}blocks"
        self.path: Optional[str] = None
        self.read_only = True

    def read_raw(self, index: int) -> bytes:
        if not 0 <= index < self.block_count:
            raise IndexError(f"block {index} out of range 0..{self.block_count - 1}")
        return block_pattern(index, self.block_size)

    def close(self) -> None:  # pragma: no cover - nothing to release
        pass


class FileSource:
    """Read-only local image file accessed with positional ``pread``."""

    def __init__(self, path: str | os.PathLike[str], block_size: int = BLOCK_SIZE):
        self.path = Path(path)
        if not self.path.is_file():
            raise FileNotFoundError(f"disk image not found: {self.path}")
        self.block_size = block_size
        self.size_bytes = self.path.stat().st_size
        self.block_count = (self.size_bytes + block_size - 1) // block_size
        self.label = f"file:{self.path}"
        self.read_only = True
        # O_RDONLY is enforced by the open flag; compose also mounts :ro.
        self._fd = os.open(str(self.path), os.O_RDONLY)

    def read_raw(self, index: int) -> bytes:
        if not 0 <= index < self.block_count:
            raise IndexError(f"block {index} out of range 0..{self.block_count - 1}")
        offset = index * self.block_size
        wanted = min(self.block_size, self.size_bytes - offset)
        data = os.pread(self._fd, wanted, offset)
        if len(data) != wanted:  # pragma: no cover - defensive
            raise OSError(f"short read on block {index}: {len(data)}/{wanted}")
        if len(data) < self.block_size:
            # Zero-pad the final partial block to the fixed 4 KiB size.
            data = data + b"\x00" * (self.block_size - len(data))
        return data

    def close(self) -> None:
        try:
            os.close(self._fd)
        except OSError:
            pass


class InstrumentedBackend:
    """Counts and logs every block read and applies gate/fault hooks."""

    def __init__(
        self,
        source: Any,
        gate: Optional[PrefetchGate] = None,
        delay_ms: float = 0.0,
        log_max: int = 200,
        faults: Optional[FaultInjection] = None,
    ) -> None:
        self.source = source
        self.gate = gate or PrefetchGate()
        self.faults = faults or FaultInjection()
        self.delay_seconds = max(0.0, delay_ms) / 1000.0
        self.block_size = getattr(source, "block_size", BLOCK_SIZE)
        self.block_count = source.block_count
        self.label = getattr(source, "label", source.__class__.__name__)
        self.path = getattr(source, "path", None)
        self.read_only = getattr(source, "read_only", True)
        self._lock = threading.Lock()
        self._read_count = 0
        self._seq = 0
        self._log: Deque[Dict[str, Any]] = deque(maxlen=log_max)

    # -- counters / observability -------------------------------------

    def read_count(self) -> int:
        with self._lock:
            return self._read_count

    def reset_counts(self) -> None:
        with self._lock:
            self._read_count = 0
            self._seq = 0
            self._log.clear()

    def read_log(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._lock:
            items = [dict(r) for r in self._log]
        items.reverse()  # newest first
        return items[: max(0, limit)]

    # -- the actual block read ---------------------------------------

    def read_block(self, index: int, *, kind: str) -> bytes:
        """Read one 4 KiB block.

        ``kind`` is ``"prefetch"``, ``"demand"`` or ``"retry"`` (a fresh
        read issued by ``next`` after a failed attempt).  Every call is
        counted and logged exactly once, including failed reads.
        """
        with self._lock:
            self._read_count += 1
            self._seq += 1
            seq = self._seq
            record: Dict[str, Any] = {
                "seq": seq,
                "block": index,
                "kind": kind,
                "status": "issued",
                "held": False,
                "hold_timeout": False,
                "error": None,
                "duration_ms": None,
                "ts": round(time.time(), 3),
            }
            self._log.append(record)

        started = time.perf_counter()
        try:
            hold = None
            if kind == "prefetch":
                hold = self.gate.before_prefetch_read(index)
            if hold is not None:
                record["held"] = True
                timeout = float(
                    os.environ.get(
                        "GATE_HOLD_TIMEOUT_SECONDS", str(_HOLD_TIMEOUT_DEFAULT)
                    )
                )
                if not hold.wait(timeout):
                    # Safety valve so a forgotten pause cannot pin a worker forever.
                    record["hold_timeout"] = True

            # Demo/test short-read injection (inert unless armed).  May
            # block on a fault hold so concurrent retry callers coalesce.
            fault_error = self.faults.before_read(index) if self.faults else None
            if fault_error is not None:
                raise OSError(fault_error)

            if self.delay_seconds:
                time.sleep(self.delay_seconds)

            data = self.source.read_raw(index)
        except Exception as exc:
            record["status"] = "error"
            record["error"] = f"{type(exc).__name__}: {exc}"
            record["duration_ms"] = round(
                (time.perf_counter() - started) * 1000.0, 3
            )
            raise

        record["status"] = "done"
        record["duration_ms"] = round((time.perf_counter() - started) * 1000.0, 3)
        return data

    def close(self) -> None:
        close = getattr(self.source, "close", None)
        if callable(close):
            close()


def build_backend() -> InstrumentedBackend:
    """Build the backend from environment configuration.

    ``IMAGE_PATH`` unset/empty -> built-in deterministic sample image.
    ``IMAGE_PATH`` set      -> that local file opened read-only.
    """
    image_path = os.environ.get("IMAGE_PATH", "").strip()
    if image_path:
        source: Any = FileSource(image_path)
    else:
        try:
            blocks = int(os.environ.get("SAMPLE_BLOCKS", "32"))
        except ValueError:
            blocks = 32
        source = PatternSource(blocks)
    delay_ms = float(os.environ.get("SAMPLE_DELAY_MS", "0") or 0)
    return InstrumentedBackend(source, gate=PrefetchGate(), delay_ms=delay_ms)
