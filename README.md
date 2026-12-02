# 盘镜像顺序校验 · 4 KiB 块预读 API（FastAPI + Docker Compose）

为“本地只读盘镜像的顺序校验器”提供预读服务。校验器每次取 **4 KiB** 并推进读点，
也可以把读点移到任意块（跳读）。服务维护**从读点起的两块**预读窗口：

- 有空位就预读读点起的两块；
- 已预读好 / 正在预读的块按块号合并，**绝不重复读盘**；
- 在途 + 已读好的预读合计**最多 2 块**；
- 跳读后保留仍落在新窗口 `[block, block+1]` 内的预读；范围外的结果晚到即丢弃；
- 跳到旧范围外时，新读点的首块由独立读路径/新窗口提供，**不必等旧预读结束**；
- 内置可暂停/放行**一笔预读**的样例闸门，并提供精确的**实际读盘次数**与读盘日志；
- **短读/读盘失败修复（本轮）**：失败返回带块号的结构化错误且读点留在原块；
  下一次取块直接发起新的重读，不再重放旧异常；后台预读失败不反复补读；
  重读在途时到达的并发取块请求**共用同一次读盘**；重读再失败则整批报告该块失败、
  不自动重试；重读成功后并发取块仍按读点依次推进、每块只交付一次；
  已预读成功的后续块照常使用。
- 另带**故障注入控制面**（模拟短读 / 按住一次重读），可在 `/docs` 与中文控制台
  确定性复现上述全部重试与并发共用场景。

启动后在 <http://localhost:8000/docs> 用 Swagger 试用；另有一个中文控制台
<http://localhost:8000/> 可点按钮完成全部演示（含“短读故障注入”卡片）。

---

## 1. 需求 → 实现对照

| 需求 | 实现 | 实测证据 |
| --- | --- | --- |
| 每次取 4 KiB 并推进读点 | `POST /v1/blocks/next` → `PrefetchEngine.next_block()`，固定 `BLOCK_SIZE=4096`，返回 `pointer` 处块并 `pointer += 1` | `tests/test_engine.py::test_sequential_reads_reuse...`；E2E 场景 A |
| 读点可移到指定块 | `POST /v1/seek {"block": n}` → `PrefetchEngine.seek()` | E2E 场景 B（seek→16/20）；API 校验越界 400、负数 422 |
| 有空位预读从读点起两块 | `_schedule_locked()` 覆盖 `[p, p+1]`，按容量补位 | 状态 `prefetch.active_blocks` 始终为窗口块 |
| 已预读/在途块不再读盘 | 每块一个 `Entry`+`Future`，按块号合并；后端每块只被调用一次 | E2E 每块读计数 `{0:1,1:1,2:1,16:1,17:1,18:1}`；引擎测试全镜像 16 块各读 1 次 |
| 在途+已读好 ≤ 2 块 | 调度前检查 `_prefetch_occupancy_locked() >= window(=2)` 即停；峰值占用指标 | 慢盘采样测试 `max_observed <= 2`，`max_occupancy_observed == 2` |
| 跳读保留新范围内预读 | seek 时 `new_targets={b,b+1}`，命中条目保留 | `test_seek_partial_overlap...`（seek 2 保留块 2 并复用） |
| 范围外晚到结果丢掉 | 弃置条目转 orphan，完成回调计数 `late_discarded_results`；已就绪的计 `dropped_ready_blocks` | E2E：暂停块 1 跳走后放行 → `late_discarded=1`、块 2 `dropped_ready=1` |
| 跳到旧范围外首块先于旧预读结束可取 | seek 立即放弃旧条目并启动新窗口；`next` 对未覆盖块走独立 demand/新预读 future，锁不跨 I/O 等待 | 引擎受控慢盘测试：旧两块被事件按住时 `next(16)` 秒回；E2E 实测 2 ms 返回时旧块 1 仍 `paused=true` |
| **短读失败返回明确错误+块号，读点留原块** | `BlockReadError(block_index, cause)`；路由映射 HTTP 500 `detail={code:"BLOCK_READ_FAILED", block, pointer, retriable}`；失败路径只清失败条目、**不推进 pointer** | `tests/test_retry.py` 9 项；Retry E2E D1：`500 detail.block=0, pointer=0`，`status.last_read_error.block=0` |
| **盘恢复后下次 next 直接重读，不再报旧错** | 失败条目弹出并打 `_retry_markers`；下次 `next` 发现无可用条目即启动新读，`kind="retry"`；旧 exceptional future 不会被 `.result()` 重放 | D1：恢复后 `next → 200 served_from=retry`；块 0 读日志 `[demand/error, retry/done]`；`test_next_call_after_recovery...` |
| **后台预读失败后不反复补读** | 失败的预读 `Entry` 留在 `_entries` 作为毒标记，`_schedule_locked` 见索引已存在即跳过；只有显式 `next` 到该块才发起一次 retry | `test_failed_background_prefetch_is_not_refilled...`：块 2 预读失败后消费块 1，块 2 读计数仍为 1；显式取块 2 才第 2 次读 |
| **重读在途时并发取块共用这次读盘** | `next_block` 改为“查条目→锁外等同一 Future→按读点线性化”的循环；并发调用命中同一 `Entry`；`next_waiters` 仪表可观测等待者数 | D2：6 并发在 `next_waiters=6` 时放行；块 0 仅 2 次读（失败 1 + 共用 retry 1）；`test_concurrent_nexts_share_one_retry_read...` |
| **重读再失败，这批请求都报该块失败，等调用方再发** | 共用 Future 异常传播给全部等待者；每个调用都收 `BlockReadError(块号)`；失败条目清除、不加自动重试 | D3：5 并发放行后 **5 个 500** 均 `BLOCK_READ_FAILED block=0`；0.5 s 后块 0 仍只有 2 次读；新请求才第 3 次读并成功；引擎批量失败测试同构 |
| **重读成功后并发取块按读点依次推进、每块只交付一次** | 成功后只有指针仍匹配的调用执行消费+推进；其余等待者循环到新指针，复用调度出的窗口条目 | D2：6 响应块号排序恰为 `[0,1,2,3,4,5]`；块 1..5 均 `reused_prefetch=true`；全盘计数 `{0:2, 1..7:1}`、`disk_reads=9` |
| **已预读成功的后续块照常使用** | retry 成功后的消费照常 `_schedule_locked()` 滑动窗口；已 ready/in-flight 的后续条目保留合并 | D2 块 1..5 全部 `prefetch-*` 复用；`test_failed_background_prefetch...` 中块 3 仍为 prefetch 复用 |
| 内置样例可暂停/放行一笔预读、查看读盘次数 | `app/gate.py` 一次性闸门 + `POST /v1/control/pause|release|status`；`InstrumentedBackend` 计数与日志 | E2E 45 项断言；`docs/e2e-run.txt` |
| 短读/并发重试可实测演示 | `app/blocks.py::FaultInjection` + `POST /v1/control/faults*`；控制台故障卡片；`scripts/e2e_retry_demo.py` | **Retry E2E 54 项断言全过**（`docs/e2e-retry-run.txt`，连跑 4 次稳定） |
| Docker Compose 启动、/docs 试用 | `Dockerfile` + `docker-compose.yml`（挂载 `./sample-images:/data/images:ro`） | Compose v2.32.4 `config` 渲染退出 0；同命令 uvicorn 实跑全部实测（见 §7.4、§8） |

## 2. 目录结构

```
/workspace
├── app/
│   ├── main.py              # FastAPI 路由、错误形态（含 BLOCK_READ_FAILED）、
│   │                        # 故障注入控制面、静态控制台、lifespan
│   ├── engine.py            # PrefetchEngine：读点、两块窗口、块号合并、跳读调和、
│   │                        # BlockReadError、失败清理、retry 合并与并发线性化、计数
│   ├── blocks.py            # FileSource(O_RDONLY+pread) / PatternSource /
│   │                        # InstrumentedBackend（读盘计数、日志、闸门+故障钩子）/
│   │                        # FaultInjection（短读配额 + 按住重读）
│   ├── gate.py              # PrefetchGate：一次性暂停/放行一笔预读
│   ├── schemas.py           # 请求模型（Seek/Pause/WaitIdle/FaultArm/FaultRelease）
│   └── static/index.html    # 中文单页控制台（含短读故障注入卡片，无外部依赖）
├── sample-images/
│   └── sample-disk.img      # 内置确定性样例镜像：32 × 4096 = 128 KiB（可由脚本再生成）
├── scripts/
│   ├── make_sample_image.py # 用同一 block_pattern 重新生成样例镜像
│   ├── e2e_demo.py          # 对活体服务跑 45 项断言的原有端到端实测脚本
│   └── e2e_retry_demo.py    # 短读恢复 + 并发共用重读 + 整批失败的 54 项实测脚本
├── tests/                   # 24 个 pytest（引擎语义 + HTTP API + 重试语义）
│   ├── conftest.py          # 共享 TestClient `client` fixture
│   ├── helpers.py           # ScriptedBackend / FaultyBackend（可按住、可注入短读配额）
│   ├── test_engine.py       # 8 个引擎基础/竞态测试
│   ├── test_api.py          # 7 个 HTTP API/闸门/跳读测试
│   └── test_retry.py        # 9 个短读重试/合并/批量失败/HTTP 错误测试
├── docs/
│   ├── e2e-run.txt          # 最近一次原有 E2E 完整输出（45 PASS）
│   ├── e2e-retry-run.txt    # 最近一次重试专项 E2E 完整输出（54 PASS）
│   ├── pytest-run.txt       # 最近一次 pytest 输出（24 passed）
│   └── VERIFICATION.md      # 交付核对单与两轮实测记录
├── Dockerfile
├── docker-compose.yml
├── requirements.txt         # 运行时锁定版本（fastapi 0.165.0 / uvicorn 0.55.0）
├── requirements-dev.txt      # + httpx / pytest（测试与 e2e 脚本）
├── pyproject.toml
└── README.md
```

## 3. 用 Docker Compose 启动（交付方式）

```bash
cd /workspace
docker compose up --build
# 首次构建约 1–3 分钟；健康检查通过后：
#   Swagger 文档 : http://localhost:8000/docs
#   中文控制台   : http://localhost:8000/
#   健康检查     : http://localhost:8000/healthz
docker compose logs -f      # 看访问日志
docker compose down         # 停止
```

Compose 把仓库内 `sample-images/` **只读**挂载到容器 `/data/images`，并设置
`IMAGE_PATH=/data/images/sample-disk.img`，因此服务直接对真实文件做 `pread` 读盘
（计数就是实际的 4 KiB 块读操作数）。容器以非 root 用户（uid 10001）运行，
带 `healthcheck`。

想换成自己的只读镜像：把镜像放到 `sample-images/`（或改 compose 挂载），
修改 `IMAGE_PATH` 即可；镜像大小非 4096 整数倍时，最后一个不足块会零填充到 4 KiB，
`block_count = ceil(size/4096)`。

环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `IMAGE_PATH` | 空（用内置内存样例） | 本地只读镜像文件路径；不存在则启动失败（fail fast） |
| `SAMPLE_BLOCKS` | `32` | 无 `IMAGE_PATH` 时内置 PatternSource 的块数 |
| `SAMPLE_DELAY_MS` | `0` | 给每次后端读加固定延迟（压测/观察用） |
| `GATE_HOLD_TIMEOUT_SECONDS` | `60` | 闸门暂停的安全超时；忘记放行时自动继续，避免线程永久挂起 |
| `FAULT_HOLD_TIMEOUT_SECONDS` | `30` | 故障注入“按住重读”的安全超时（可被请求体 `hold_timeout` 覆盖） |

## 4. 不用 Docker 时本地运行（本仓库实测方式）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt          # 测试另需：pip install -r requirements-dev.txt
python scripts/make_sample_image.py      # 已随仓库提供 sample-images/sample-disk.img
IMAGE_PATH=$PWD/sample-images/sample-disk.img \
  uvicorn app.main:app --host 0.0.0.0 --port 8000
```

测试与实测：

```bash
pytest -q                                # 24 passed
# 另开一个终端（服务在 8000）：
python scripts/e2e_demo.py http://127.0.0.1:8000          # 45 checks passed
python scripts/e2e_retry_demo.py http://127.0.0.1:8000    # 54 retry checks passed
```

## 5. 在 /docs 的推荐试用脚本

Swagger 里每个接口都有中文摘要；也可以直接用 curl：

```bash
B=http://localhost:8000
curl -s -X POST $B/v1/reset
curl -s $B/v1/image                     # 镜像信息
curl -s -X POST $B/v1/blocks/next        # 取块 0（demand），读点→1，后台预读 1、2
curl -s -X POST $B/v1/blocks/next        # 取块 1：served_from=prefetch-ready，不增加重复读
curl -s $B/v1/status                     # 读点/窗口/计数/闸门/故障/读盘日志
```

原有“暂停预读 → 跳读 → 晚到丢弃”流程见 git 历史版本与 `docs/e2e-run.txt`，
要点命令：

```bash
curl -s -X POST $B/v1/control/pause -H 'Content-Type: application/json' -d '{"block":1}'
curl -s -X POST $B/v1/blocks/next        # 取块 0；块 1 被闸门按住，块 2 正常读好
curl -s -X POST $B/v1/seek -H 'Content-Type: application/json' -d '{"block":16}'
curl -s -X POST $B/v1/blocks/next        # 块 16：旧预读仍暂停时毫秒级返回
curl -s -X POST $B/v1/control/release    # 放行块 1 → late_discarded=1
```

**本轮新增：短读恢复 + 并发共用一次重读（也可直接在控制台“短读故障注入”卡片点按）：**

```bash
# 1) 武装块 0 的一次短读失败，然后取块 —— 返回明确错误与块号，读点留在 0
curl -s -X POST $B/v1/control/faults -H 'Content-Type: application/json' \
  -d '{"block":0,"fail_times":1}'
curl -s -i -X POST $B/v1/blocks/next
#   HTTP/1.1 500 Internal Server Error
#   {"detail":{"code":"BLOCK_READ_FAILED","block":0,"pointer":0,
#              "retriable":true,"message":"block 0 read failed: ... short read ..."}}
curl -s $B/v1/status | python3 -c 'import sys,json;s=json.load(sys.stdin);print(s["pointer"],s["counters"]["read_failures"],s["last_read_error"])'
#   0 1 {'block': 0, 'error_type': 'OSError', ...}

# 2) 盘已恢复（失败配额耗尽）：再取一次 → 新的 retry 读成功，读点推进到 1
curl -s -X POST $B/v1/blocks/next | python3 -c 'import sys,json;r=json.load(sys.stdin);print(r["block_index"],r["served_from"],r["pointer_after"])'
#   0 retry 1

# 3) 按住下一次重读，并发 6 个取块请求 —— 它们共用同一次读盘
curl -s -X POST $B/v1/control/faults -H 'Content-Type: application/json' \
  -d '{"block":0,"hold":true,"fail_times":0}'
for i in $(seq 1 6); do curl -s -X POST $B/v1/blocks/next -o /tmp/r$i.json & done
sleep 1
curl -s $B/v1/status | python3 -c 'import sys,json;s=json.load(sys.stdin);print("waiters",s["next_waiters"],"held",s["faults"]["held_block"])'
#   waiters 6 held 0
curl -s -X POST $B/v1/control/faults/release -H 'Content-Type: application/json' -d '{}'
wait
for i in $(seq 1 6); do python3 -c 'import json;print(json.load(open("/tmp/r'$i'.json"))["block_index"])'; done | sort -n
#   0 1 2 3 4 5 （每块只交付一次；块 1..5 来自预读窗口）
curl -s -X POST $B/v1/control/faults/clear
```

> 确定性的“重读再失败 → 整批 500”场景由 `scripts/e2e_retry_demo.py` 场景 D3
> 自动执行（武装 `fail_times=1 + hold`，5 并发，等待 `next_waiters=5` 后放行）。

每个 `next` 成功响应包含：`block_index`、`sha256`、`data_b64`（4 KiB）、
`served_from`（`demand` / `retry` / `prefetch-ready` / `prefetch-inflight`）、
`reused_prefetch`、`pointer_before/after`、`disk_reads` 与最新 `status`。
失败响应为 HTTP 500 + 结构化 `detail`（见上）。

## 6. API 一览

| 方法与路径 | 作用 |
| --- | --- |
| `GET /healthz` | 健康检查 |
| `GET /` | 中文控制台（原生 JS，每秒自动刷新状态/日志/故障） |
| `GET /docs` / `/redoc` / `/openapi.json` | Swagger / ReDoc / OpenAPI（含 `fault-demo` 分组） |
| `GET /v1/image` | 镜像来源、只读标志、块大小、块数、字节数、当前读盘次数 |
| `GET /v1/status?log_limit=20` | 读点、EOF、`next_waiters`、预读窗口（ready/in-flight/active/峰值/`failed_blocks`）、`active_reads`、`last_read_error`、计数（含 `read_failures`）、闸门、**故障规则**、读盘日志 |
| `GET /v1/read-log?limit=50` | 最近实际读盘记录（seq/块/类型 `prefetch|demand|retry`/状态 `issued|done|error`/错误信息/是否被闸门暂停/耗时 ms） |
| `POST /v1/blocks/next` | 取读点处 4 KiB 并推进 1 块；EOF 返回 409 `END_OF_IMAGE`；**读盘失败返回 500 `BLOCK_READ_FAILED`（含 `block` 与 `pointer`），读点不动，下次调用自动发起新重读** |
| `POST /v1/seek` | `{"block": n}` 移动读点并调和预读；越界 400，负数 422 |
| `POST /v1/control/pause` | `{"block": n?}` 武装一次性闸门：暂停下一笔（或指定块的）**预读**；已有暂停时 409 |
| `POST /v1/control/release` | 放行被暂停的预读并取消未触发的武装 |
| `GET /v1/control/status` | 闸门状态（armed/target/paused/paused_block/年龄） |
| `POST /v1/control/faults` | `{"block":n,"fail_times":1,"hold":false,"hold_timeout":30}` 武装短读故障：指定块接下来 N 次读模拟短读；`hold=true` 再按住下一次读 |
| `POST /v1/control/faults/release` | `{"block":n?}` 放行被故障按住的块读并取消待触发按住 |
| `GET /v1/control/faults` | 故障规则与当前 `held_block` |
| `POST /v1/control/faults/clear` | 清除全部故障规则并放行所有按住的读 |
| `POST /v1/control/wait-idle` | `{"timeout":5,"include_orphans":false}` 等在途读结束（测试/脚本同步用） |
| `POST /v1/reset` | 读点归 0、清空窗口/孤儿/计数/日志、放行闸门并**清除故障注入** |

## 7. 实现要点

### 7.1 并发模型、合并与本次重试循环

- 路由为同步 `def`，由 FastAPI/Starlette 的线程池执行；阻塞读在引擎自己的
  `ThreadPoolExecutor`（8 worker）里跑，请求线程在 `Future.result()` 上等待，
  不阻塞事件循环。
- `_lock`（RLock）只保护条目表、读点与计数器，**等待 I/O 时不持有**；
  指针推进在锁内做原子线性化。`_op_lock` 仅串行化 `seek/reset`；
  `next_block` 不再跨 I/O 持有它，这样并发取块才能合并到同一次重读。
- 每个块号在 `_entries` 中至多有一个 `Entry`（含 `Future`），任何后端读都经
  `_start_locked()` 创建，天然完成“已预读/在途/在重试不重复读盘”的合并。
- `next_block()` 是一个“查条目 → 锁外等 future → 锁内认领推进 → 不匹配则重来”
  的循环：

  ```text
  next_block():
      loop:
          with _lock:
              P = pointer
              if P >= block_count: raise ImageEOFError
              e = _entries.get(P)
              if e 可用(未 stale 且 future 未失败):
                  origin = e.kind          # prefetch / demand / retry（可能是别的调用者启动的）
              else:
                  kind = "retry" if e 是失败 future 或 P 在 _retry_markers
                         else "demand"
                  e = start(P, kind)       # 失败后的新重读；并发者随后命中同一 e
          wait e.future.result()           # 所有并发调用共用这一次读
          with _lock:
              if 世代变化 or pointer != P: continue   # 被同批兄弟/seek/reset 抢先
              pop e; pointer = P+1; consumed++
              schedule([P+1, P+2])
              return P 的结果
  ```

  关键性质：
  - **失败**：`future` 异常被包成 `BlockReadError(P)`；失败清理仅在该 entry 仍是
    指针 P 的当前条目时弹出它并打 retry 标记（对同 future 的多个等待者幂等）。
    指针从不推进；同批所有等待者都收到同一个块号错误；引擎不做任何自动重试。
  - **成功**：只有指针仍等于 P 的那个调用执行消费；挂在同一读上的其余调用循环后
    依次取 P+1、P+2……因此 N 个并发请求得到连续 N 个块、每块一次。
  - `next_waiters` 仪表统计当前阻塞在读 future 上的 `next` 调用数，测试/演示据此
    等待整批请求都挂到同一次重读后再放行按住的 I/O，消除竞态。
- 调度伪代码（不变）：

  ```text
  schedule():
      for i in (pointer, pointer+1) 且 i < block_count:
          if i 已在 _entries: continue      # 含“失败毒标记”：后台失败不自动补读
          if 预读条目数 >= 2: break
          启动 kind="prefetch" 的后端读，登记 Entry
  ```

  占用计数只统计 `kind=="prefetch"` 的活跃条目；`demand`/`retry` 是当前块的
  瞬时读、不占预读槽。消费后条目移出表并再次调度，窗口滑动。

### 7.2 跳读调和与“晚到丢弃”

`seek(b)` 在同一把状态锁内：

1. 新窗口目标集合 `T = {b, b+1} ∩ [0, n)`；
2. 遍历现有预读条目：索引 ∈ T → 保留；否则标记 `stale`、移出活跃表：
   - future 已完成 → 立即计入 `dropped_ready_blocks`（结果不用）；
   - 仍在途 → 放入 `_orphans`，完成回调里确认成功后计入 `late_discarded_results`
     （结果丢弃，绝不进入缓存/返回）；失败的孤儿读只计入 `read_failures`；
3. `pointer=b`，重新调度新窗口（此时旧条目已不计入容量，新两块可立即启动）。

`reset()` 递增 `generation` 并清空表；旧 epoch 的完成回调直接忽略，避免复位后的
在途读污染新计数；同时清空失败计数/最近错误/retry 标记。HTTP `/v1/reset` 还会
放行闸门并 `faults.clear()`。

### 7.3 后端、计数、闸门与故障注入语义

- `FileSource`：`os.open(O_RDONLY)` + 每块 `os.pread(fd, 4096, offset)`，
  位置读无共享偏移、线程安全；Compose 再以 `:ro` 挂载。真实短读（`pread` 返回
  少于 `wanted`）原本就抛 `OSError("short read on block ...")`，现在被引擎统一
  包成 `BlockReadError`。
- `PatternSource` / `block_pattern()`：每块前 32 字节写入 magic、uint64 块号、
  uint64 块大小，其余为确定性填充，因此“返回的是不是正确块/是不是复用块”可直接
  校验。`scripts/make_sample_image.py` 用同一函数生成随仓库的
  `sample-disk.img`，两种来源内容一致。
- `InstrumentedBackend`：每次进入 `read_block` 原子自增 `disk_reads` 并写一条
  环形日志（最多 200 条）；读失败时记录 `status="error"` 与 `error` 文本并重新
  抛出。这是“实际发出的 4 KiB 块读操作数”，引擎保证同块合并，所以它等于真正到达
  后端的块读操作数。
- `PrefetchGate` 是演示/可观测性插桩：一次性、可指定块号，**只拦截
  `kind="prefetch"` 的读**；校验器的 demand/retry 读不受旧闸门影响。
- `FaultInjection`（本轮新增，同为演示插桩，**默认无规则、完全惰性**）：
  - `arm(block, fail_times=N)`：该块接下来 N 次实际读尝试在到达源之前抛
    `OSError("short read: simulated fault ...")`（计数与日志照常）；
  - `arm(block, hold=true, fail_times=K)`：该块下一次读进入时在事件上等待，
    可被 `release` 放行；失败配额在**放行之后**才消费/抛出，因此可以确定性地
    制造“整批共用的重读先被按住、放行后再失败”。
  - 故障钩子对 `prefetch/demand/retry` 三种 kind 都生效（重试读是 `retry`），
    这与只拦预读的闸门互补。真实文件模式下没有人为延迟时，它把毫秒级短读/并发
    竞态变成可在 /docs 手动复现的确定性场景。

### 7.4 实测结果（本机 Python 3.11.2 + 锁定依赖，uvicorn 实跑）

- **自动化测试：`24 passed`**（输出存 `docs/pytest-run.txt`）。原有 15 个全保留，
  新增 `tests/test_retry.py` 9 个：
  失败错误含块号且读点不动、恢复后 fresh retry 推进、连续失败逐次报告、
  HTTP 500 结构化错误与恢复、故障注入 API 与按住/放行/reset 解除、
  **后台预读失败不被调度器补读**、**6 线程共用一次 retry 并依次交付 0..5**、
  **5/6 线程在 retry 再失败时全部收到同块错误且无自动第三次读**。
  另把共享 `client` fixture 移到 `tests/conftest.py`。
- **原有活体 E2E：`45 CHECKS PASSED`**（`docs/e2e-run.txt`，服务以
  `IMAGE_PATH=.../sample-disk.img` 启动，真实 `pread` 文件后端），证明本轮改动
  对顺序复用、暂停/跳读/晚到丢弃、容量 ≤2 等既有语义零回归。
- **重试专项活体 E2E：`54 RETRY CHECKS PASSED`**（`docs/e2e-retry-run.txt`，
  同一真实文件服务；脚本 `scripts/e2e_retry_demo.py`，另连续重跑 3 次均 54/54，
  等待者仪表稳定报 `next_waiters=6/5`）。关键数字：
  - D1：武装块 0 失败 1 次 → `POST /next` 返回 **500**，
    `detail={code:"BLOCK_READ_FAILED", block:0, pointer:0, retriable:true}`；
    `GET /status`：`pointer=0, read_failures=1, last_read_error.block=0`；
    再 `POST /next` → **200 `served_from=retry`**，解出块号 0，`pointer_after=1`；
    读日志块 0 恰为 `[seq1 demand error(short read), seq2 retry done]`。
  - D2（共用成功）：reset 后先制造一次块 0 失败，再武装 `hold`；发起 **6 个并发
    `POST /next`**；轮询到 `held_block=0` 时块 0 只有 **2 条读记录**（失败的
    demand + 1 条 `retry/issued`），`active_reads` 显示 1 个 in-flight retry，
    `next_waiters=6`；放行后 6 个响应全 200，块号排序 **`[0,1,2,3,4,5]`**；
    块 0=`retry`，块 1..5 全部 `reused_prefetch=true` 且内容块号正确；
    最终 `pointer=6, disk_reads=9`，每块计数
    `{0:2, 1:1, 2:1, 3:1, 4:1, 5:1, 6:1, 7:1}`——失败尝试 1 次 + 共用重读 1 次，
    滑动窗口后续块各一次。
  - D3（整批失败）：reset 后武装 `fail_times=1` 的首次失败，再武装
    `hold+fail_times=1`；**5 个并发**请求在 `next_waiters=5` 时共用被按住的
    retry；放行后 **5 个响应全部 500**，且每条 detail 都是
    `BLOCK_READ_FAILED block=0`；`pointer` 仍为 0；等待 0.5 s 后块 0 读记录仍为
    **2 条且均 error**（无自动补读）；调用方随后单发一次 `next` → 200 `retry`，
    日志最新一条为 `retry/done`，块 0 共 3 次尝试，读点→1。
- **Compose 核对**：沙箱无 Docker daemon/CLI（无 `/var/run/docker.sock`、
  无 root），未能执行 `docker compose up --build`；但下载官方 Compose v2.32.4
  独立二进制执行 `docker-compose -f docker-compose.yml config` **退出 0**，
  渲染出 build context `/workspace`、`IMAGE_PATH=/data/images/sample-disk.img`、
  只读绑定挂载 `./sample-images:/data/images:ro`、`8000:8000` 与 healthcheck；
  并已用 Dockerfile 中**完全相同的 uvicorn 命令**（仅 host 用 127.0.0.1）配合
  Compose 同款环境变量与真实样例镜像完成上述全部实测。服务访问日志中除预期的
  409（闸门重复武装）与注入的 500 外无任何异常栈。

复现实验：

```bash
pytest -q                                   # 24 passed
IMAGE_PATH=$PWD/sample-images/sample-disk.img \
  /tmp/venv/bin/python -m uvicorn app.main:app --port 8000 &   # 或任意 python 环境
python scripts/e2e_demo.py http://127.0.0.1:8000          # 45 checks passed
python scripts/e2e_retry_demo.py http://127.0.0.1:8000    # 54 retry checks passed
# 或：docker compose up --build 后在 http://localhost:8000/docs 按 §5 脚本操作
```

## 8. 交付核对与余项

**本轮修复内容**：

1. `app/engine.py`：新增 `BlockReadError`（带 `block_index/cause/code/retriable`）；
   重写 `next_block()` 为可合并的“等待-认领-重估”循环——失败时清掉缓存的失败
   Entry、保留读点、打 retry 标记并把同一错误传播给同批所有等待者；成功时按读点
   线性化推进，并发批次每块交付一次；新增 `read_failures` 计数、`last_read_error`、
   `next_waiters` 仪表与 `active_reads` 快照；reset 清理新状态。
2. `app/blocks.py`：新增 `FaultInjection`（短读失败配额 + 可放行的按住读），
   `InstrumentedBackend` 接入故障钩子并把失败写入读盘日志（`status=error/error`）。
3. `app/main.py`：`/v1/blocks/next` 把 `BlockReadError` 映射为 500 结构化错误
   （`code/block/pointer/retriable/message`）；新增 4 个 `/v1/control/faults*`
   端点并纳入 OpenAPI 的 `fault-demo` 分组；`/v1/status` 与 `/v1/reset` 接入故障面。
4. `app/schemas.py`：`FaultArmRequest` / `FaultReleaseRequest` 校验模型。
5. `app/static/index.html`：新增“短读故障注入”卡片（武装/按住/放行/清除）、
   读盘失败次数与最近块错误、并发等待者数、日志 error/retry 渲染与结构化错误提示。
6. 测试与实测：新增 `tests/conftest.py`、`tests/test_retry.py`（9 测试）、
   `scripts/e2e_retry_demo.py`（54 断言）、`docs/e2e-retry-run.txt`；刷新
   `docs/pytest-run.txt`（24 passed）与 `docs/e2e-run.txt`（45 passed）；
   更新本 README 与 `docs/VERIFICATION.md`。
7. 未改动 `Dockerfile`、`docker-compose.yml`、`requirements*.txt`、`pyproject.toml`
   与样例镜像（新功能仅用标准库，无新依赖；Compose 启动方式不变）。按约定未自动提交 git。

**交付前核对**：`compileall` 通过；`pytest` **24 passed**；活体服务原有 E2E
**45 passed**、重试专项 E2E **54 passed**（并连跑稳定）；`docker-compose config`
（Compose v2.32.4）退出 0；服务日志无意外异常栈；改动文件已逐一复核。

**余项 / 限制（如实说明）**：

1. **本沙箱没有 Docker daemon 与 docker CLI、当前用户无 root**，因此仍未能真正执行
   `docker compose up --build`；本轮已用官方 Compose v2 二进制完成 `config` 渲染校验，
   并用容器同款 uvicorn 命令 + 真实样例镜像完成全部实测。请在有 Docker 的环境执行
   `docker compose up --build` 做最终验收（预期 `/docs`、控制台与两个 E2E 脚本均可直接使用）。
2. 故障注入与闸门都是**样例可观测性插桩**，默认关闭、不影响正常读盘；它们用于
   确定性复现短读/并发/竞态，不替代真实介质错误处理。生产挂真实 `IMAGE_PATH` 时，
   `FileSource` 的真实短读/I/O 异常会走同一条 `BlockReadError` 重试路径。
3. 引擎的重试是**由取块请求驱动的单次重读**（合并并发、不做后台自动重试循环、
   不做指数退避）；这与需求“等调用方再发请求”一致。若校验器希望自动退避重试，
   应在调用侧（或后续版本）实现。
4. `disk_reads` 统计引擎发出的 **4 KiB 块读尝试次数**（合并后每块每轮至多一次；
   失败尝试也计数），不是底层 syscall/字节数；读日志保留最近 200 条。
5. 服务为**单进程单会话**内存状态（一个镜像、一个读点），`/v1/reset` 可复位；
   未加鉴权与多租户，定位是本地只读镜像的校验辅助 API。
6. 浏览器控制台只做了页面/接口 200 与脚本级验证，未在无头浏览器中做点击自动化；
   其调用的接口全部经 pytest/HTTP/E2E 覆盖。
7. 非 4096 整数倍镜像的末块按零填充处理；随仓库样例镜像为精确 128 KiB。
