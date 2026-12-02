# 交付核对与实测记录

工作区：`/workspace`（git 初始提交 `25b60d2` “initial: platform archive”；
仓库内文件以工作区当前内容为准，按约定未自动提交）。

---

# 第二轮：短读失败重试修复（2026-12-02）

任务（原文要点）：镜像校验遇到短读，盘恢复后再调 `/v1/blocks/next` 仍报之前的错；
修好当前块的重试；读盘失败返回明确错误和块号、读点留在原块；下一次取块可直接重读；
后台预读失败后不反复补读；重读未结束时到达的取块请求共用这次读盘；重读再失败则这批
请求都报告该块失败、等调用方再发请求；重读成功后并发取块仍按读点依次推进、每块只
交付一次；已预读成功的后续块照常使用；沿用 Docker Compose 启动、在 /docs 演示；
交付前核对改动并写明修复内容、实测结果与未完成项。

## 1. 缺陷复现（修复前）

用一个“块 0 首次读抛 `OSError: short read`、之后恢复”的脚本后端直接驱动旧引擎，
复现了报告中的现象（输出存档于本次会话的 `/tmp/repro/repro_bug.py`，未入库）：

```text
first next raised OSError: short read on block 0: 0/4096
pointer after failure: 0
entries: {0: ('demand', True, OSError('short read on block 0: 0/4096'))}
second next STILL RAISES OSError: short read on block 0: 0/4096
block0 read count: 1 reads: [(0, 'demand')]
```

根因：`next_block()` 在 `entry.future.result()` 处等待；读失败后异常直接抛出，
**推进读点与移除 Entry 的收尾代码不执行**，失败的 `Entry`（含已完成的 exceptional
Future）永久留在 `_entries[pointer]`。下一次 `next` 命中同一 Entry 并再次
`.result()`，于是重放旧异常、不发出任何新读盘。HTTP 层则把未捕获异常变成无块号的
500 `Internal Server Error`。

## 2. 修复内容（改动核对）

| 文件 | 改动 |
| --- | --- |
| `app/engine.py` | 新增 `BlockReadError(block_index, cause)`（`code="BLOCK_READ_FAILED"`、`retriable=True`）与 `_future_failed()`；`next_block()` 重写为“查可用条目 → 锁外等同一 Future → 锁内原子认领推进 → 指针/世代不符则循环重估”的合并循环；失败时 `_on_current_read_failed()` 幂等弹出失败 Entry、置 `_retry_markers`、记录 `last_read_error`，指针不推进；新读按上下文标记 `demand`/`retry`；`_on_read_done()` 对每个失败 Entry 计一次 `read_failures`；新增 `_next_waiters` 仪表；快照新增 `next_waiters`、`active_reads`、`last_read_error`、`counters.read_failures`；`reset()` 清理新状态。`_op_lock` 现仅串行 seek/reset，next 不跨 I/O 持锁，从而允许并发请求合并到同一在途读。 |
| `app/blocks.py` | 新增 `FaultInjection`（按块的短读失败配额 `fail_times` 与可放行的一次性 `hold`，放行后才消费失败配额；带安全超时）；`InstrumentedBackend` 新增 `faults` 钩子并在 `read_block` 中 try/except 记录 `status="error"` 与 `error` 文本后重抛；默认构造即带 `FaultInjection`，无规则时完全惰性。 |
| `app/schemas.py` | 新增 `FaultArmRequest`（block≥0、fail_times 0..100、hold、hold_timeout）与 `FaultReleaseRequest`（block 可空）。 |
| `app/main.py` | `/v1/blocks/next` 捕获 `BlockReadError` → HTTP 500 结构化 `detail={code,message,block,pointer,retriable}`；新增 `GET/POST /v1/control/faults`、`POST /v1/control/faults/release`、`POST /v1/control/faults/clear`（OpenAPI 分组 `fault-demo`，中文摘要，/docs 可见）；`/v1/status` 增加 `faults`；`/v1/reset` 同时 `faults.clear()`；API 描述补充重试语义。 |
| `app/static/index.html` | 新增“短读故障注入”卡片（块号/失败次数/武装短读/武装并按住/放行/清除）；计数卡增加“读盘失败次数”“最近块错误”；窗口卡增加“正在共用读盘的取块请求”；读盘日志支持 `error` 红色徽标与错误文本、`retry` 类型“重试”；错误 toast 解析结构化 detail（显示 `[BLOCK_READ_FAILED] 块=N`）；retry 来源用黄色徽标。 |
| `tests/conftest.py` | 新增：共享 `client` fixture（从 `tests/test_api.py` 移出，供新测试复用）。 |
| `tests/helpers.py` | 新增 `FaultyBackend(ScriptedBackend)`：每块失败配额 + 可按住（先进入 hold、放行后再决定是否抛短读），计数/日志不与父类重复。 |
| `tests/test_retry.py` | 新增 9 个测试（见 §3）。 |
| `scripts/e2e_retry_demo.py` | 新增：对活体服务的 54 项断言专项脚本（D1 单块短读恢复、D2 6 并发共用成功、D3 5 并发共用失败整批报错、文档/接口面检查）；并发批次用 `next_waiters` 屏障保证整批挂载后才放行。 |
| `docs/e2e-retry-run.txt` | 新增：最终代码下的完整实测输出（54 PASS）。 |
| `docs/pytest-run.txt` / `docs/e2e-run.txt` | 用最终代码重新生成：24 passed / 原 E2E 45 PASS。 |
| `README.md` | 全面更新：需求对照增加 8 行重试语义证据、目录结构、环境变量、curl 复现脚本、API 表、§7.1 重试循环伪代码与 §7.3 故障注入、§7.4 实测数字、§8 修复清单与余项。 |
| `Dockerfile` / `docker-compose.yml` / `requirements*.txt` / `pyproject.toml` / `sample-images/` / `scripts/e2e_demo.py` | **未改动**：新功能仅用 Python 标准库，无新依赖；Compose 启动方式与挂载不变。 |

## 3. 自动化测试结果

命令：`/tmp/venv/bin/python -m pytest -q`（Python 3.11.2，依赖按
`requirements-dev.txt` 锁定版本安装于 `/tmp/venv`；`pyproject.toml` 配置
`pythonpath=["."]`）。

结果：**24 passed, 1 warning**（输出存档 `docs/pytest-run.txt`）。

- 原有 15 个全部保留通过：`tests/test_engine.py` 8 个、`tests/test_api.py` 7 个
  （仅把 `client` fixture 移到 `tests/conftest.py`）。
- 新增 `tests/test_retry.py` 9 个：
  1. `test_failed_current_block_reports_block_and_keeps_pointer`
     —— `BlockReadError.block_index=0`、cause 为 OSError(short read)、
     `pointer=0`、`read_failures=1`、`last_read_error.block=0`、失败 Entry 已移除；
  2. `test_next_call_after_recovery_issues_fresh_retry_and_advances`
     —— 第二次 `next` 200、`served_from="retry"`、`kinds_for(0)==["demand","retry"]`、
     块 0 读 2 次、读点→1、窗口 `[1,2]` ready；
  3. `test_repeated_failures_are_reported_per_request_until_caller_retries`
     —— 连续 3 次失败逐次报块 0 且读点不动、读计数 1/2/3；配额耗尽后第 4 次成功；
  4. `test_failed_background_prefetch_is_not_refilled_by_scheduler`
     —— 块 2 预读失败后 `failed_blocks=[2]`；消费块 1 触发 `schedule([2,3])` 时
     失败条目作毒标记被跳过，块 2 读计数保持 1、块 3 读 1 次；显式取块 2 才 retry
     （`kinds_for(2)==["prefetch","retry"]`）并正确返回；
  5. `test_http_next_failure_is_structured_and_next_call_recovers`
     —— TestClient 下 500 `detail.code=BLOCK_READ_FAILED/block=0/retriable/pointer=0`，
     下一次调用 200 `retry`；
  6. `test_fault_injection_api_drives_short_read_and_hold_release`
     —— 默认应用经 HTTP 武装故障→500→配额耗尽→retry 200，读日志含
     `error/short read` 与 `retry/done`，clear 生效；
  7. `test_fault_hold_control_plane_holds_prefetch_until_release`
     —— 先武装块 2 hold 再取块 0，轮询 `held_block=2`，release + wait-idle 后解除，
     reset 清除故障；
  8. `test_concurrent_nexts_share_one_retry_read_and_advance_in_order`
     —— 首次失败后按住块 0 的 retry，6 线程并发；`next_waiters>=6` 屏障后放行；
     6 个结果块号排序 `[0..5]`，块 0 为 retry、块 1..5 均 prefetch 复用；
     块计数 `{0:2,1..7:1}`、`read_count==9`、`pointer==6`；
  9. `test_concurrent_batch_all_fail_when_shared_retry_fails_again`
     —— retry 被按住且再注入 1 次失败，5（测试内为 6）个并发在
     `next_waiters>=6` 后放行；全部收到 `BlockReadError(0)`、无成功结果、
     `pointer=0`；0.3 s 后块 0 仍只有 2 次读（无自动第三次）；调用方新请求
     第 3 次读成功。

并发测试均用线程直接驱动引擎并以 `snapshot()["next_waiters"]` 作为“整批已挂载”
屏障，不依赖固定睡眠；整套测试多次运行稳定。

## 4. 活体服务实测（真实 pread 文件后端）

启动命令（与 `Dockerfile` CMD / `docker-compose.yml` 同款环境，仅 host 用回环）：

```bash
IMAGE_PATH=/workspace/sample-images/sample-disk.img \
SAMPLE_BLOCKS=32 GATE_HOLD_TIMEOUT_SECONDS=60 FAULT_HOLD_TIMEOUT_SECONDS=30 \
/tmp/venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

镜像为仓库自带 32×4096 确定性样例（`InstrumentedBackend(FileSource)`，真实
`os.pread`）。实测脚本与原始输出：

- `python scripts/e2e_retry_demo.py http://127.0.0.1:8000`
  → **ALL 54 RETRY CHECKS PASSED**（完整输出 `docs/e2e-retry-run.txt`，退出 0）。
  定稿代码下连续执行 4 轮（含开发期 3 轮压力复跑）全部 54/54；屏障观测值稳定为
  `next_waiters=6`（D2）与 `next_waiters=5`（D3）。
- `python scripts/e2e_demo.py http://127.0.0.1:8000`
  → **ALL 45 CHECKS PASSED**（`docs/e2e-run.txt` 已用定稿代码重新生成），
  证明顺序复用、暂停/跳读/晚到丢弃等既有能力无回归。
- 服务访问日志统计（定稿实例）：245 次 200、1 次预期 409（原 E2E 重复武装闸门）、
  32 次 500（= 4 轮重试 E2E × 每轮 8 次注入失败：D1 1 + D2  setup 1 + D3 setup 1
  + D3 批量 5）；**无任何 Traceback**。

关键实测数字（摘自 `docs/e2e-retry-run.txt`）：

1. **短读→明确错误+块号+读点不动**：武装 `{block:0,fail_times:1}` 后
   `POST /v1/blocks/next` → `500`，
   `detail={'code':'BLOCK_READ_FAILED','block':0,'pointer':0,'retriable':True,
   'message':'block 0 read failed: OSError: short read on block 0: simulated fault ...'}`；
   `GET /v1/status`：`pointer=0, counters.read_failures=1,
   last_read_error={'block':0,'error_type':'OSError',...}`。
2. **恢复后直接重读**：失败配额耗尽后再次 `next` → `200`，
   `block_index=0, served_from='retry', pointer_after=1`，base64 解出块号 0；
   读日志块 0 为 `[(seq2,'retry','done'), (seq1,'demand','error','OSError: short read ...')]`。
3. **6 并发共用一次重读且成功依次推进**：reset 后先制造 1 次失败，再武装
   `{block:0,hold:true}`；6 个并发 `next`；轮询时
   `faults.held_block=0`、块 0 日志仅 2 条（`demand/error` + `retry/issued`）、
   `active_reads=[{block:0,kind:retry,state:in_flight}]`、`next_waiters=6`；
   放行后 6 个 HTTP 响应全 200，交付块号排序 `[0,1,2,3,4,5]`；块 0
   `served_from=retry`，块 1..5 全部 `reused_prefetch=true` 且内容块号正确；
   结算 `pointer=6, disk_reads=9`，每块计数
   `{0:2, 1:1, 2:1, 3:1, 4:1, 5:1, 6:1, 7:1}`。
4. **重读再失败整批报错、不自动补读、调用方再请求才恢复**：D3 中 5 个并发在
   `next_waiters=5` 时共用被按住且被注入第 2 次失败的 retry；放行后状态码
   `[500,500,500,500,500]`，5 条 detail 全部 `BLOCK_READ_FAILED block=0`；
   `pointer=0`；`sleep 0.5` 后块 0 仍仅 2 条记录且均 `error`；随后单发
   `next` → 200 `retry`，日志最新一条 `('retry','done')`，块 0 尝试序列为
   `[retry/done(新请求), retry/error(整批共用), demand/error(首次)]`，读点→1。
5. **/docs 演示面**：`GET /docs` 200 且含 swagger；`/openapi.json` 列出
   `/v1/control/faults`、`/v1/control/faults/release`、
   `/v1/control/faults/clear`（共 14 个路径）；`GET /` 控制台 200 且含
   “短读故障注入”卡片。

## 5. Docker Compose 核对

本沙箱无 Docker daemon、无 `docker`/`docker-compose` 二进制、无
`/var/run/docker.sock`，当前用户 uid 1001 无 root，故**未能执行
`docker compose up --build`**（与第一轮交付时相同的环境限制）。本轮额外做了：

- 用 PyYAML 解析 `docker-compose.yml`：OK，服务 `prefetch-api`，
  `build: .`、端口 `8000:8000`、`IMAGE_PATH=/data/images/sample-disk.img`、
  绑定挂载 `./sample-images:/data/images:ro`、healthcheck 与重启策略齐全；
  挂载源 `sample-images/sample-disk.img` 存在。
- 下载官方 Docker Compose v2.32.4 独立二进制（`/tmp/compose-bin/docker-compose`，
  仓库外），执行 `docker-compose -f /workspace/docker-compose.yml config`
  **退出码 0**，完整渲染出上述配置（含只读 bind、healthcheck 命令、端口映射）。
- 应用层已用 Dockerfile CMD 同款 uvicorn 命令 + Compose 同款环境变量与挂载所指的
  同一镜像文件完成全部 pytest/E2E 实测。新增代码仅用标准库（`threading` 等），
  `requirements*.txt` 未变，镜像构建内容（`COPY app`）自动包含新代码。

## 6. 本轮核对命令汇总

| 核对项 | 命令 | 结果 |
| --- | --- | --- |
| 语法编译 | `/tmp/venv/bin/python -m compileall -q app scripts tests` | `COMPILE_OK` |
| 全量测试 | `/tmp/venv/bin/python -m pytest -q` | **24 passed**（`docs/pytest-run.txt`） |
| 原 E2E 回归 | `/tmp/venv/bin/python scripts/e2e_demo.py http://127.0.0.1:8000` | **45 CHECKS PASSED**（`docs/e2e-run.txt`） |
| 重试专项 E2E | `/tmp/venv/bin/python scripts/e2e_retry_demo.py http://127.0.0.1:8000` | **54 RETRY CHECKS PASSED**（`docs/e2e-retry-run.txt`），连跑稳定 |
| Compose 配置 | `docker-compose -f docker-compose.yml config`（Compose v2.32.4） | 退出 0，渲染正确 |
| 服务日志 | 检查 `/tmp/uvicorn-final.log` | 无 Traceback；500/409 均为预期注入/闸门场景 |
| 改动复核 | 逐文件 Read 复核 engine/blocks/main/schemas/HTML/测试/脚本 | 见 §2 改动表 |

## 7. 未完成项 / 限制（如实说明）

1. **未在本沙箱真正 `docker compose up --build`**（无 Docker daemon/CLI、无 root）；
   已用 Compose v2 `config` 静态渲染 + 容器同款 uvicorn 实跑 + 真实镜像完成验证。
   需在有 Docker 的环境做一次最终容器验收（预期 `docker compose up --build` 后
   /docs、控制台、两个 E2E 脚本均可用；故障端点为新增、默认惰性）。
2. 重试策略是“请求驱动的单次重读 + 并发合并”，**不含后台自动重试/退避**——这正是
   需求要求的“等调用方再发请求”；若校验器需要自动退避，应在调用侧或后续迭代实现。
3. 故障注入与闸门是演示插桩，默认关闭；它们模拟短读/按住，不模拟真实设备的全部
   故障形态（如长 I/O 挂死的所有变体）；真实 `FileSource` 的短读/I/O 异常走同一
   `BlockReadError` 路径，但未在真实损坏镜像上做端到端注入（样例镜像是完好的
   确定性文件；可通过故障端点在真实 `pread` 后端上注入等效短读）。
4. 控制台未做无头浏览器点击自动化；页面逻辑调用的接口已由 pytest/HTTP/E2E 覆盖。
5. 单进程单会话、无鉴权；`disk_reads` 为 4 KiB 块读尝试次数（失败也计数），
   读日志环形保留 200 条。

---

# 附录：第一轮基线交付（2026-12-01，仍然有效）

首轮为全新项目（初始仓库只有一个平台归档提交），交付 `app/`（FastAPI + 两块窗口
预读引擎 + 可暂停闸门 + 中文控制台）、`tests/`（当时 15 个 pytest）、
`scripts/e2e_demo.py`（45 项断言）、`sample-images/sample-disk.img`
（32×4096 确定性镜像）、`Dockerfile`、`docker-compose.yml`、锁定依赖与
`README.md`。首轮实测：`pytest 15 passed`、活体 E2E `45 CHECKS PASSED`
（关键：顺序复用块序列 `[0..5]` 每块一次；慢盘占用 ≤2；暂停块 1 → seek 16 →
块 16 在 2.0 ms 返回且旧块仍 paused → 放行后 `late_discarded=1, dropped_ready=1`；
每块读计数 `{0:1,1:1,2:1,16:1,17:1,18:1}`）。本轮在其上修复短读重试并新增
9 个测试与 54 项专项 E2E，原 15 测试与 45 项 E2E 全部保持通过。首轮关于
“沙箱无 Docker、未实跑 compose up”“闸门为演示插桩”“单进程单会话无鉴权”
“控制台未做浏览器自动化”“末块零填充”等余项说明继续有效，见 README §8。
