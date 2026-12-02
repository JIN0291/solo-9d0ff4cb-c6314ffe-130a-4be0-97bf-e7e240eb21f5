#!/usr/bin/env python3
"""End-to-end verification for the short-read retry fix.

Runs against a LIVE server (the same uvicorn command used by the
Dockerfile / docker-compose.yml, ideally started with the real sample
image via ``IMAGE_PATH=.../sample-disk.img``) and drives the new fault
injection control plane to deterministically reproduce:

  D1  short read on the current block -> structured BLOCK_READ_FAILED
      with the block number; pointer stays on the block; the next call
      issues a fresh retry and recovers after the "disk" is healthy;
  D2  a retry read held in flight + 6 concurrent /v1/blocks/next calls
      -> all requests share the ONE retry disk read; on success the
      batch linearizes through the pointer and delivers blocks 0..5
      exactly once, while already-prefetched later blocks are reused;
  D3  the shared retry fails again -> the whole batch reports the same
      block failure, the pointer stays put, no automatic third read is
      issued; a later caller request recovers.

Usage:
    python scripts/e2e_retry_demo.py [BASE_URL]

Exits non-zero if any assertion fails.  Every step prints real API
values so the transcript can be pasted into the delivery report.
"""

from __future__ import annotations

import base64
import struct
import sys
import threading
import time

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    CHECKS.append((name, bool(condition), detail))
    print(f"  [{'PASS' if condition else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not condition:
        raise AssertionError(f"check failed: {name} {detail}")


def wait_for(fn, timeout: float = 10.0, interval: float = 0.05):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    return last


def block_index_from_b64(b64: str) -> int:
    raw = base64.b64decode(b64)
    return struct.unpack_from("<Q", raw, 16)[0]


def log_for_block(cli: httpx.Client, block: int) -> list[dict]:
    log = cli.get("/v1/read-log?limit=200").json()["log"]
    return [rec for rec in log if rec["block"] == block]


def post_next(cli: httpx.Client) -> dict:
    """POST /v1/blocks/next and normalize the response."""
    resp = cli.post("/v1/blocks/next")
    try:
        body = resp.json()
    except Exception:
        body = None
    return {"status": resp.status_code, "body": body, "text": resp.text[:300]}


def start_concurrent_next(base: str, count: int):
    """Start ``count`` concurrent next calls; return (threads, results).

    The caller must poll for the coalesced in-flight read and release the
    fault hold before calling ``join_batch``.
    """
    results: list[dict | None] = [None] * count
    threads: list[threading.Thread] = []

    def worker(i: int) -> None:
        # A per-thread client keeps the concurrency boundary explicit.
        with httpx.Client(base_url=base, timeout=60.0) as c:
            results[i] = post_next(c)

    for i in range(count):
        t = threading.Thread(target=worker, args=(i,))
        threads.append(t)
        t.start()
    return threads, results


def join_batch(threads: list[threading.Thread]) -> None:
    for t in threads:
        t.join(timeout=60)
    assert all(not t.is_alive() for t in threads), "concurrent next call hung"


def main() -> int:
    print(f"=== E2E short-read retry verification against {BASE} ===")
    with httpx.Client(base_url=BASE, timeout=15.0) as cli:
        health = cli.get("/healthz")
        check("GET /healthz 200", health.status_code == 200, health.text.strip())

        image = cli.get("/v1/image").json()
        print(f"  image: backend={image['backend']} source={image['source']} "
              f"blocks={image['block_count']}")
        check("service uses the sample disk image backend",
              image["block_size"] == 4096 and image["block_count"] >= 8)

        # OpenAPI exposes the new fault control surface in /docs.
        spec = cli.get("/openapi.json").json()
        for path in ("/v1/control/faults", "/v1/control/faults/release",
                     "/v1/control/faults/clear"):
            check(f"OpenAPI lists {path}", path in spec["paths"])
        docs = cli.get("/docs")
        check("GET /docs 200", docs.status_code == 200 and "swagger" in docs.text.lower())
        console = cli.get("/")
        check("console mentions fault injection",
              console.status_code == 200 and "短读故障注入" in console.text)

        # ----------------------------------------------------------------
        print("\n--- 场景 D1：短读失败 -> 明确错误+块号+读点不动 -> 恢复后直接重读 ---")
        cli.post("/v1/reset")

        arm = cli.post("/v1/control/faults", json={"block": 0, "fail_times": 1})
        check("arm short-read fault on block 0", arm.status_code == 200)

        failed = post_next(cli)
        print(f"  next while faulty: status={failed['status']} detail={failed['body'].get('detail') if failed['body'] else failed['text']}")
        check("failed next returns HTTP 500", failed["status"] == 500, str(failed["status"]))
        detail = failed["body"]["detail"]
        check("error code BLOCK_READ_FAILED", detail.get("code") == "BLOCK_READ_FAILED", str(detail))
        check("error carries block number 0", detail.get("block") == 0, str(detail))
        check("error is marked retriable", detail.get("retriable") is True)
        check("error message mentions short read", "short read" in detail.get("message", ""),
              detail.get("message", ""))
        check("error detail reports pointer still 0", detail.get("pointer") == 0, str(detail))

        st = cli.get("/v1/status").json()
        print(f"  after failure: pointer={st['pointer']} read_failures={st['counters']['read_failures']} "
              f"last_error={st['last_read_error']}")
        check("pointer stays at block 0", st["pointer"] == 0, f"pointer={st['pointer']}")
        check("engine counted one read failure", st["counters"]["read_failures"] >= 1)
        check("status last_read_error.block == 0",
              (st.get("last_read_error") or {}).get("block") == 0)

        # Disk recovered (failure quota consumed): the next call must read
        # the block fresh instead of replaying the cached error.
        recovered = post_next(cli)
        print(f"  next after recovery: status={recovered['status']} "
              f"index={recovered['body'].get('block_index') if recovered['body'] else None} "
              f"served_from={recovered['body'].get('served_from') if recovered['body'] else None}")
        check("retry next returns 200", recovered["status"] == 200, recovered["text"][:200])
        rb = recovered["body"]
        check("retry delivers block 0", rb["block_index"] == 0)
        check("retry content encodes block 0",
              block_index_from_b64(rb["data_b64"]) == 0)
        check("recovery read is labelled retry", rb["served_from"] == "retry",
              rb["served_from"])
        check("pointer advanced to 1 after successful retry",
              rb["pointer_after"] == 1)

        b0log = log_for_block(cli, 0)
        print(f"  block-0 read log: {[(r['seq'], r['kind'], r['status'], r['error']) for r in b0log]}")
        check("log records the failed short read",
              any(r["status"] == "error" and "short read" in (r["error"] or "") for r in b0log))
        check("log records exactly one successful retry",
              sum(1 for r in b0log if r["kind"] == "retry" and r["status"] == "done") == 1)

        # ----------------------------------------------------------------
        print("\n--- 场景 D2：重读在途时 6 个取块请求共用一次读盘；成功后依次推进 ---")
        cli.post("/v1/reset")
        cli.post("/v1/control/faults", json={"block": 0, "fail_times": 1})
        first_fail = post_next(cli)
        check("setup: initial short read fails", first_fail["status"] == 500)

        # Hold the next (retry) read of block 0 with no further failure.
        arm_hold = cli.post(
            "/v1/control/faults", json={"block": 0, "hold": True, "fail_times": 0}
        )
        check("arm hold on block-0 retry", arm_hold.status_code == 200)

        threads, batch = start_concurrent_next(BASE, 6)

        held = wait_for(
            lambda: cli.get("/v1/control/faults").json().get("held_block") == 0,
            timeout=8,
        )
        check("the shared retry read is held in flight", bool(held),
              str(cli.get("/v1/control/faults").json()))

        b0_during = log_for_block(cli, 0)
        print(f"  while held, block-0 log: {[(r['seq'], r['kind'], r['status']) for r in b0_during]}")
        check("only two block-0 attempts exist (failed + one shared retry)",
              len(b0_during) == 2, f"n={len(b0_during)}")
        check("the shared retry is exactly one 'retry' record",
              sum(1 for r in b0_during if r["kind"] == "retry") == 1)
        st_during = cli.get("/v1/status").json()
        retry_reads = [r for r in st_during.get("active_reads", [])
                       if r["block"] == 0 and r["kind"] == "retry"]
        check("status shows one in-flight retry read for block 0",
              len(retry_reads) == 1 and retry_reads[0]["state"] == "in_flight",
              str(retry_reads))
        waiters = wait_for(
            lambda: cli.get("/v1/status").json().get("next_waiters", 0) >= 6,
            timeout=8,
        )
        check("all 6 batch requests are blocked on the shared retry",
              bool(waiters),
              f"next_waiters={cli.get('/v1/status').json().get('next_waiters')}")

        rel = cli.post("/v1/control/faults/release", json={"block": 0})
        check("release the held retry", rel.status_code == 200)
        join_batch(threads)

        statuses = [r["status"] for r in batch]
        print(f"  batch HTTP statuses: {statuses}")
        check("all 6 concurrent requests succeed after shared retry",
              all(s == 200 for s in statuses), str(statuses))

        indices = sorted(r["body"]["block_index"] for r in batch if r and r["body"])
        print(f"  batch delivered indices (sorted): {indices}")
        check("concurrent batch advances 0..5 in pointer order, each once",
              indices == [0, 1, 2, 3, 4, 5], str(indices))

        by_index = {r["body"]["block_index"]: r["body"] for r in batch if r and r["body"]}
        check("block 0 served by the shared retry",
              by_index[0]["served_from"] == "retry", by_index[0]["served_from"])
        reuse_ok = all(
            by_index[i]["reused_prefetch"] is True
            and by_index[i]["served_from"].startswith("prefetch")
            for i in range(1, 6)
        )
        check("later blocks 1..5 reused the successful prefetch window", reuse_ok)
        content_ok = all(
            block_index_from_b64(by_index[i]["data_b64"]) == i for i in range(6)
        )
        check("every delivered block has the correct encoded index", content_ok)

        cli.post("/v1/control/wait-idle", json={"timeout": 10})
        st = cli.get("/v1/status").json()
        print(f"  after batch: pointer={st['pointer']} reads={st['counters']['disk_reads']}")
        check("pointer advanced to 6", st["pointer"] == 6, f"pointer={st['pointer']}")

        counts: dict[int, int] = {}
        for rec in cli.get("/v1/read-log?limit=200").json()["log"]:
            counts[rec["block"]] = counts.get(rec["block"], 0) + 1
        print(f"  per-block read counts: {dict(sorted(counts.items()))}")
        check("block 0 read exactly twice (failed attempt + one shared retry)",
              counts.get(0) == 2, f"counts={counts}")
        check("blocks 1..7 each read exactly once (sliding window)",
              all(counts.get(i) == 1 for i in range(1, 8)), str(counts))
        check("total disk reads == 9", st["counters"]["disk_reads"] == 9,
              f"reads={st['counters']['disk_reads']}")

        # ----------------------------------------------------------------
        print("\n--- 场景 D3：共享重读再次失败 -> 整批报块失败、读点不动、不自动补读 ---")
        cli.post("/v1/reset")
        cli.post("/v1/control/faults", json={"block": 0, "fail_times": 1})
        setup_fail = post_next(cli)
        check("setup attempt fails with block error",
              setup_fail["status"] == 500
              and setup_fail["body"]["detail"]["block"] == 0)

        cli.post("/v1/control/faults",
                 json={"block": 0, "hold": True, "fail_times": 1})
        threads2, batch2 = start_concurrent_next(BASE, 5)
        held2 = wait_for(
            lambda: cli.get("/v1/control/faults").json().get("held_block") == 0,
            timeout=8,
        )
        check("second-batch retry held in flight", bool(held2))
        b0_pre = log_for_block(cli, 0)
        check("before release: two block-0 attempts only", len(b0_pre) == 2,
              f"n={len(b0_pre)}")
        waiters2 = wait_for(
            lambda: cli.get("/v1/status").json().get("next_waiters", 0) >= 5,
            timeout=8,
        )
        check("all 5 batch requests are blocked on the shared retry",
              bool(waiters2),
              f"next_waiters={cli.get('/v1/status').json().get('next_waiters')}")

        cli.post("/v1/control/faults/release", json={"block": 0})
        join_batch(threads2)
        statuses2 = [r["status"] for r in batch2]
        details2 = [r["body"].get("detail") if r and r["body"] else None for r in batch2]
        print(f"  failing batch statuses: {statuses2}")
        print(f"  sample detail: {details2[0]}")
        check("all 5 batch requests report HTTP 500", all(s == 500 for s in statuses2),
              str(statuses2))
        check("every batch error names block 0",
              all(d and d.get("code") == "BLOCK_READ_FAILED" and d.get("block") == 0
                  for d in details2), str(details2))

        st = cli.get("/v1/status").json()
        check("pointer still at block 0 after the failed batch",
              st["pointer"] == 0, f"pointer={st['pointer']}")
        time.sleep(0.5)
        b0_post = log_for_block(cli, 0)
        check("no automatic third read after batch failure",
              len(b0_post) == 2, f"n={len(b0_post)}")
        check("both block-0 attempts logged as errors",
              sum(1 for r in b0_post if r["status"] == "error") == 2)

        # Caller sends a brand-new request after the failed batch; the fault
        # quota is exhausted and the disk is "recovered".
        final = post_next(cli)
        print(f"  caller retry after failed batch: status={final['status']} "
              f"served_from={final['body'].get('served_from') if final['body'] else None}")
        check("a later caller request recovers", final["status"] == 200, final["text"][:200])
        check("later request delivers block 0", final["body"]["block_index"] == 0)
        check("pointer now advances to 1", final["body"]["pointer_after"] == 1)
        b0_final = log_for_block(cli, 0)
        check("one fresh retry read was issued by the new request",
              len(b0_final) == 3 and b0_final[0]["kind"] == "retry"
              and b0_final[0]["status"] == "done",
              str([(r["kind"], r["status"]) for r in b0_final]))

        cli.post("/v1/control/faults/clear")
        cli.post("/v1/reset")

    print(f"\n=== ALL {len(CHECKS)} RETRY CHECKS PASSED ===")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except AssertionError as exc:
        print(f"\nRETRY E2E FAILED: {exc}", file=sys.stderr)
        raise SystemExit(1)
