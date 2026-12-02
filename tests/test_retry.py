"""Tests for short-read failure handling and the current-block retry.

Covers the fix for the reported bug ("after a short read the disk recovers
but /v1/blocks/next keeps replaying the old error"):

* a failed read raises ``BlockReadError`` carrying the block number and
  leaves the pointer on that block;
* the next fetch issues a fresh retry read instead of replaying the cached
  failed future;
* a failed background prefetch is not refilled by the scheduler;
* concurrent ``next`` calls arriving while a retry is in flight share the
  single read;
* if the shared retry fails again the whole batch reports that block and no
  automatic retry happens;
* a successful shared retry lets concurrent fetches advance in pointer
  order, every block delivered once;
* the HTTP layer returns a structured ``BLOCK_READ_FAILED`` error with the
  block number and recovers on the next call.
"""

from __future__ import annotations

import base64
import threading
import time

import pytest
from fastapi.testclient import TestClient

from app.blocks import decode_block_index
from app.engine import BlockReadError, PrefetchEngine
from app.main import create_app

from tests.helpers import FaultyBackend, wait_until


def make_engine(block_count: int = 16, **kwargs):
    backend = FaultyBackend(block_count=block_count)
    engine = PrefetchEngine(backend, **kwargs)
    return engine, backend


# ---------------------------------------------------------------------------
# single-request failure / recovery
# ---------------------------------------------------------------------------


def test_failed_current_block_reports_block_and_keeps_pointer():
    engine, backend = make_engine(8)
    backend.fail_times(0, 1)
    try:
        with pytest.raises(BlockReadError) as excinfo:
            engine.next_block()

        err = excinfo.value
        assert err.block_index == 0
        assert err.code == "BLOCK_READ_FAILED"
        assert err.retriable is True
        assert isinstance(err.cause, OSError)
        assert "short read" in str(err)

        snap = engine.snapshot()
        assert snap["pointer"] == 0  # read point stays on the failed block
        assert snap["counters"]["read_failures"] == 1
        last_error = snap["last_read_error"]
        assert last_error is not None
        assert last_error["block"] == 0
        assert last_error["error_type"] == "OSError"
        assert "short read" in last_error["message"]
        assert isinstance(last_error["ts"], float)
        # The failed entry was removed: no exceptional future is cached.
        assert 0 not in engine._entries
        assert backend.kinds_for(0) == ["demand"]
        assert backend.read_indices().count(0) == 1
    finally:
        engine.shutdown()


def test_next_call_after_recovery_issues_fresh_retry_and_advances():
    engine, backend = make_engine(8)
    backend.fail_times(0, 1)
    try:
        with pytest.raises(BlockReadError):
            engine.next_block()

        # Disk recovered (failure quota consumed): the next fetch must read
        # the block again instead of replaying the old exception.
        r = engine.next_block()
        assert r["index"] == 0
        assert decode_block_index(r["data"]) == 0
        assert r["served_from"] == "retry"
        assert r["reused_prefetch"] is False
        assert r["pointer_before"] == 0
        assert r["pointer_after"] == 1

        assert backend.kinds_for(0) == ["demand", "retry"]
        assert backend.read_indices().count(0) == 2

        engine.wait_idle(2)
        snap = engine.snapshot()
        assert snap["pointer"] == 1
        assert snap["counters"]["read_failures"] == 1
        assert sorted(snap["prefetch"]["ready_blocks"]) == [1, 2]
    finally:
        engine.shutdown()


def test_repeated_failures_are_reported_per_request_until_caller_retries():
    engine, backend = make_engine(8)
    backend.fail_times(0, 3)
    try:
        for expected_failures in range(1, 4):
            with pytest.raises(BlockReadError) as excinfo:
                engine.next_block()
            assert excinfo.value.block_index == 0
            assert engine.snapshot()["pointer"] == 0
            assert backend.read_indices().count(0) == expected_failures

        # Quota exhausted ("disk recovered"): an explicit caller retry wins.
        r = engine.next_block()
        assert r["index"] == 0
        assert decode_block_index(r["data"]) == 0
        assert backend.read_indices().count(0) == 4
    finally:
        engine.shutdown()


# ---------------------------------------------------------------------------
# background prefetch failure must not trigger refill storms
# ---------------------------------------------------------------------------


def test_failed_background_prefetch_is_not_refilled_by_scheduler():
    engine, backend = make_engine(16)
    # Block 2's first attempt is the background prefetch started after
    # block 0 is consumed; it fails with a short read.
    backend.fail_times(2, 1)
    try:
        r0 = engine.next_block()  # block 0 demand; window {1,2} prefetched
        assert r0["index"] == 0
        engine.wait_idle(2)

        snap = engine.snapshot()
        assert 2 in snap["prefetch"]["failed_blocks"]
        assert snap["counters"]["read_failures"] == 1
        assert backend.read_indices().count(2) == 1

        # Consume block 1; the post-consume schedule covers [2,3].  The
        # failed entry for 2 is still in the table as a poison marker, so
        # the scheduler must skip it and only start block 3.
        r1 = engine.next_block()
        assert r1["index"] == 1
        engine.wait_idle(2)
        assert backend.read_indices().count(2) == 1  # no automatic re-read
        assert backend.read_indices().count(3) == 1
        assert backend.kinds_for(2) == ["prefetch"]

        # Only when the verifier explicitly fetches block 2 does a fresh
        # retry read happen.
        r2 = engine.next_block()
        assert r2["index"] == 2
        assert decode_block_index(r2["data"]) == 2
        assert r2["served_from"] == "retry"
        assert backend.read_indices().count(2) == 2
        assert backend.kinds_for(2) == ["prefetch", "retry"]

        engine.wait_idle(2)
        # The healthy later blocks are still delivered from prefetch.
        r3 = engine.next_block()
        assert r3["index"] == 3
        assert r3["reused_prefetch"] is True
    finally:
        engine.shutdown()


# ---------------------------------------------------------------------------
# concurrent requests sharing one retry read
# ---------------------------------------------------------------------------


def test_concurrent_nexts_share_one_retry_read_and_advance_in_order():
    engine, backend = make_engine(16)
    backend.fail_times(0, 1)  # the original short read on block 0
    try:
        with pytest.raises(BlockReadError):
            engine.next_block()
        assert engine.snapshot()["pointer"] == 0

        # Hold the NEXT read of block 0 (the recovery retry) in flight.
        release, entered = backend.hold(0)
        assert entered is not None
        results: list[dict] = []
        errors: list[BlockReadError] = []

        def worker() -> None:
            try:
                results.append(engine.next_block())
            except BlockReadError as exc:  # pragma: no cover - expected success
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(6)]
        threads[0].start()
        assert backend.wait_entered(0, timeout=5.0)
        # The single shared retry is already the only block-0 retry read.
        assert backend.kinds_for(0) == ["demand", "retry"]
        assert backend.read_indices().count(0) == 2

        for t in threads[1:]:
            t.start()
        # Wait until every batch caller is blocked on the shared future.
        assert wait_until(
            lambda: engine.snapshot()["next_waiters"] >= 6, timeout=5
        )

        release.set()
        for t in threads:
            t.join(timeout=10)
            assert not t.is_alive()

        assert errors == []
        assert len(results) == 6
        # The batch shares the block-0 retry, then linearizes through the
        # pointer: blocks 0..5 each delivered exactly once, in order.
        assert sorted(r["index"] for r in results) == list(range(6))
        by_index = {r["index"]: r for r in results}
        assert by_index[0]["served_from"] == "retry"
        for index in range(1, 6):
            assert by_index[index]["reused_prefetch"] is True, index
            assert by_index[index]["served_from"].startswith("prefetch")
            assert decode_block_index(by_index[index]["data"]) == index

        # Disk attempt accounting: block 0 was read twice (failed attempt +
        # the one shared retry); the sliding window issued 1..7 once each.
        counts: dict[int, int] = {}
        for index in backend.read_indices():
            counts[index] = counts.get(index, 0) + 1
        assert counts[0] == 2
        for index in range(1, 8):
            assert counts.get(index) == 1, (index, counts)
        assert backend.read_count() == 9
        assert engine.snapshot()["pointer"] == 6
    finally:
        backend.release_all()
        engine.shutdown()


def test_concurrent_batch_all_fail_when_shared_retry_fails_again():
    engine, backend = make_engine(16)
    backend.fail_times(0, 1)  # first attempt fails (the reported short read)
    try:
        with pytest.raises(BlockReadError):
            engine.next_block()
        assert engine.snapshot()["pointer"] == 0

        # The recovery retry is held and is programmed to fail once more.
        release, entered = backend.hold(0)
        backend.fail_times(0, 1)
        results: list[dict] = []
        errors: list[BlockReadError] = []

        def worker() -> None:
            try:
                results.append(engine.next_block())
            except BlockReadError as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(6)]
        threads[0].start()
        assert backend.wait_entered(0, timeout=5.0)
        for t in threads[1:]:
            t.start()
        assert wait_until(
            lambda: engine.snapshot()["next_waiters"] >= 6, timeout=5
        )
        assert backend.read_indices().count(0) == 2  # original + one retry

        release.set()
        for t in threads:
            t.join(timeout=10)
            assert not t.is_alive()

        # Every request in the batch reports the same failed block.
        assert results == []
        assert len(errors) == 6
        assert all(err.block_index == 0 for err in errors)
        assert all(err.code == "BLOCK_READ_FAILED" for err in errors)
        assert engine.snapshot()["pointer"] == 0

        # No automatic third attempt: wait and confirm the read count stays.
        time.sleep(0.3)
        assert backend.read_indices().count(0) == 2

        # The caller sends a new request after the failure batch; with the
        # failure quota exhausted the fresh retry succeeds.
        r = engine.next_block()
        assert r["index"] == 0
        assert decode_block_index(r["data"]) == 0
        assert backend.read_indices().count(0) == 3
        assert backend.kinds_for(0) == ["demand", "retry", "retry"]
        assert engine.snapshot()["pointer"] == 1
    finally:
        backend.release_all()
        engine.shutdown()


# ---------------------------------------------------------------------------
# HTTP layer
# ---------------------------------------------------------------------------


def test_http_next_failure_is_structured_and_next_call_recovers():
    backend = FaultyBackend(block_count=8)
    backend.fail_times(0, 1)
    app = create_app(engine=PrefetchEngine(backend))
    with TestClient(app) as client:
        failed = client.post("/v1/blocks/next")
        assert failed.status_code == 500
        detail = failed.json()["detail"]
        assert detail["code"] == "BLOCK_READ_FAILED"
        assert detail["block"] == 0
        assert detail["retriable"] is True
        assert "short read" in detail["message"]
        assert detail["pointer"] == 0  # pointer reported at the failed block

        status = client.get("/v1/status").json()
        assert status["pointer"] == 0
        assert status["last_read_error"]["block"] == 0
        assert status["counters"]["read_failures"] == 1

        # Recovery: the next HTTP call performs a fresh retry.
        ok = client.post("/v1/blocks/next")
        assert ok.status_code == 200, ok.text
        body = ok.json()
        assert body["block_index"] == 0
        assert body["served_from"] == "retry"
        assert decode_block_index(base64.b64decode(body["data_b64"])) == 0
        assert backend.read_indices().count(0) == 2


def test_fault_injection_api_drives_short_read_and_hold_release(client):
    # The default app wires InstrumentedBackend + FaultInjection.
    assert client.post("/v1/reset").status_code == 200

    arm = client.post(
        "/v1/control/faults", json={"block": 0, "fail_times": 1}
    )
    assert arm.status_code == 200
    assert arm.json()["faults"]["rules"][0]["block"] == 0
    assert arm.json()["faults"]["rules"][0]["fail_remaining"] == 1

    failed = client.post("/v1/blocks/next")
    assert failed.status_code == 500
    assert failed.json()["detail"]["code"] == "BLOCK_READ_FAILED"
    assert failed.json()["detail"]["block"] == 0

    faults = client.get("/v1/control/faults").json()
    assert faults["available"] is True
    assert faults["rules"][0]["fail_remaining"] == 0

    # The next call recovers via a labelled retry; the read log records the
    # failed short read and the successful retry.
    ok = client.post("/v1/blocks/next")
    assert ok.status_code == 200
    assert ok.json()["block_index"] == 0
    log = client.get("/v1/read-log?limit=50").json()["log"]
    block0 = [rec for rec in log if rec["block"] == 0]
    assert any(
        rec["status"] == "error" and "short read" in (rec["error"] or "")
        for rec in block0
    )
    assert any(
        rec["kind"] == "retry" and rec["status"] == "done" for rec in block0
    )

    cleared = client.post("/v1/control/faults/clear")
    assert cleared.status_code == 200
    assert cleared.json()["faults"]["active"] is False


def test_fault_hold_control_plane_holds_prefetch_until_release(client):
    # Fresh app/session: arm the hold for block 2 BEFORE the first next so
    # the [1,2] prefetch window actually enters the fault hold.
    assert client.post("/v1/reset").status_code == 200
    held_arm = client.post(
        "/v1/control/faults", json={"block": 2, "hold": True}
    )
    assert held_arm.status_code == 200
    assert held_arm.json()["faults"]["rules"][0]["hold_armed"] is True

    r0 = client.post("/v1/blocks/next")  # block 0 demand -> prefetch 1,2
    assert r0.status_code == 200
    assert wait_until(
        lambda: client.get("/v1/control/faults").json().get("held_block") == 2,
        timeout=5,
    )
    faults = client.get("/v1/control/faults").json()
    assert faults["rules"][0]["held"] is True

    release = client.post(
        "/v1/control/faults/release", json={"block": 2}
    )
    assert release.status_code == 200
    client.post("/v1/control/wait-idle", json={"timeout": 5})
    assert wait_until(
        lambda: client.get("/v1/control/faults").json()["held_block"] is None,
        timeout=5,
    )

    # Reset also disarms fault injection and releases held reads.
    client.post("/v1/control/faults", json={"block": 3, "fail_times": 2})
    client.post("/v1/reset")
    assert client.get("/v1/control/faults").json()["active"] is False
