# vLLM 0.8.5 — Patch for Kubernetes Health Probes

**Date:** 2026-04-14
**Base:** `v0.8.5.post1` (HEAD detached)
**Goal:** Make Kubernetes liveness/readiness probes against `/health` reliably fail when the vLLM engine is dead, so pods get restarted instead of silently serving no traffic.

## Context

In `v0.8.5.post1` the `/health` endpoint always returns 200 as long as the HTTP server process is alive, even when the underlying engine core (or its TP workers) has crashed. This is a known upstream issue, fixed in two separate PRs:

- **PR #19821** (merged into vLLM 0.9.2, 2025-06-18, commit `e2148dc5e`) — makes `AsyncLLM.check_health()` reactive: raises `EngineDeadError` when `self.errored` is true. Two lines in `vllm/v1/engine/async_llm.py`.
- **PR #21728** (merged into vLLM 0.10.1, 2025-07-28, commit `bccc43c033`) — adds a client-side watchdog thread in `MPClient` that blocks on `multiprocessing.connection.wait(sentinels)` and sets `engine_dead=True` if the engine core process dies unexpectedly (SIGKILL / SIGSEGV / OOM-kill). ~41 lines in `vllm/v1/engine/core_client.py` plus a smaller fix to `AsyncMPClient.process_outputs_socket`.

Both PRs are needed together:
- #19821 alone only catches Python-level exceptions inside `run_engine_core`, which are already propagated via the `ENGINE_CORE_DEAD` ZMQ marker sent from the `except`-handler. It does NOT catch the engine core process being killed before that marker can be sent.
- #21728 alone would set `engine_dead=True` but `check_health` would still be a no-op, so the HTTP probe wouldn't see it.

TP-worker deaths (OOM-kill on a single TP worker process) are **already covered in 0.8.5** via the existing `MultiprocWorkerMonitor` in `vllm/v1/executor/multiproc_executor.py` → `executor_fail_callback` → `EXECUTOR_FAILED` → `RuntimeError` in `run_engine_core` → `_send_engine_dead()`. The only thing missing for that path to end up visible in `/health` is PR #19821.

## Scope

Backport both PRs to the local 0.8.5 fork, applied as regular commits on top of `v0.8.5.post1`. No tests added. No other upstream changes pulled in — in particular, the `+45 lines` to `vllm/v1/executor/multiproc_executor.py` that accompanied PR #21728 upstream are **not** backported, because they are tangential shutdown-corner-case improvements, and the worker-monitor infrastructure already exists in 0.8.5.

## Out of Scope

- Tests (neither upstream test backports nor new watchdog tests).
- `vllm/v1/executor/multiproc_executor.py` changes from PR #21728.
- Engine-core deadlock detection (live process that stops responding) — not addressed by either upstream PR and requires a separate mechanism.
- Changes to `manifest_builder.py` (external tool, not in this repo).

## Patch Composition

Two files, four modification sites, ~50 lines total.

### File 1: `vllm/v1/engine/async_llm.py`

**Site 1** — `check_health` method, currently at lines 466–467:

```python
async def check_health(self) -> None:
    logger.debug("Called check_health.")
    if self.errored:
        raise self.dead_error
```

Two lines added. `self.errored` and `self.dead_error` already exist in 0.8.5 (properties at lines 527 and 531).

### File 2: `vllm/v1/engine/core_client.py`

**Site 2** — top-of-file import:

```python
import multiprocessing
```

(currently the module uses `zmq`, `weakref`, `queue`, `asyncio`, etc., but not `multiprocessing` directly).

**Site 3** — `MPClient.__init__`, at the end of the `try` block, after `self.pending_messages = deque(...)` and before `success = True`:

```python
self.start_engine_core_monitor()
```

**Site 4** — new method `MPClient.start_engine_core_monitor`, placed immediately after `MPClient.shutdown` (currently at line 457):

```python
def start_engine_core_monitor(self):
    """Start a daemon thread monitoring engine core processes for
    unexpected deaths (SIGKILL/SIGSEGV/OOM-kill). Regular Python-level
    failures are already propagated via the ENGINE_CORE_DEAD ZMQ marker
    from run_engine_core's except-handler; this watchdog handles the
    cases where no marker is sent."""
    core_engines = self.resources.core_engines
    if not core_engines:
        return
    engine_processes = [eng.proc_handle.proc for eng in core_engines]
    self_ref = weakref.ref(self)

    def monitor_engine_cores():
        sentinels = [proc.sentinel for proc in engine_processes]
        died = multiprocessing.connection.wait(sentinels)
        _self = self_ref()
        if not _self or _self.resources.engine_dead:
            return
        _self.resources.engine_dead = True
        proc_name = next(proc.name for proc in engine_processes
                         if proc.sentinel == died[0])
        logger.error(
            "Engine core proc %s died unexpectedly, "
            "shutting down client.", proc_name)
        _self.shutdown()

    Thread(target=monitor_engine_cores,
           daemon=True,
           name="MPClientEngineMonitor").start()
```

**The only adaptation from upstream** is the line that collects the list of processes. Upstream 0.10.1 uses `self.resources.engine_manager.processes` (the `CoreEngineProcManager` / `CoreEngineActorManager` abstraction introduced after 0.8.5). In 0.8.5 the equivalent is `[eng.proc_handle.proc for eng in self.resources.core_engines]`, where `proc_handle` is `BackgroundProcHandle` and `proc_handle.proc` is a `multiprocessing.Process` with a valid `.sentinel`.

**Site 5** — `AsyncMPClient.process_outputs_socket`, around line 700 where the current code has:

```python
except Exception as e:
    outputs_queue.put_nowait(e)
```

Add a separate handler above the `except Exception` (or alongside it) for `asyncio.CancelledError`:

```python
except asyncio.CancelledError:
    outputs_queue.put_nowait(EngineDeadError())
```

Purpose: when `BackgroundResources.__call__()` cancels `output_queue_task` during shutdown, any coroutine currently awaiting `outputs_queue.get()` would otherwise hang indefinitely. This makes it unblock with an `EngineDeadError`.

## Execution Order & Race Analysis

### Successful startup (happy path)

`MPClient.__init__` sequence:
1. `BackgroundResources` created, `_finalizer` registered via `weakref.finalize`.
2. ZMQ sockets bound.
3. `_init_core_engines` — each `CoreEngine` constructs its `BackgroundProcHandle`, which calls `proc.start()`.
4. `_wait_for_engine_startup` blocks until every engine sends `READY` (or raises if any fails to start).
5. **New:** `self.start_engine_core_monitor()` — at this point all `proc.sentinel` values are valid, all processes are alive.
6. `success = True`.

Watchdog starts **after** `_wait_for_engine_startup`, so startup failures are handled exactly as they are today: the `finally` block runs `_finalizer()` without the watchdog ever existing.

### Subclass construction

`SyncMPClient.__init__` and `AsyncMPClient.__init__` both call `super().__init__(...)` first, then build their own output-queue and output thread/task. This means the watchdog is running before the subclass finishes constructing. If the engine were to die in the microsecond window between `super().__init__` returning and the subclass finishing, the watchdog would trigger `shutdown()` while the subclass is still wiring up sockets.

**Verdict:** theoretical race, not reachable in practice. The engine has just completed a successful `READY` handshake a few lines earlier, and the subclass initialization does no GPU work — it's pure Python object wiring that takes microseconds. Recorded here as a known limitation, not a blocker.

### Normal shutdown

`BackgroundResources.__call__()` executes in this order (verified in `core_client.py:314`):
1. `self.engine_dead = True` — **first**.
2. For each `core_engine`: `core_engine.close()` → `proc_handle.shutdown()` → `terminate()` + `join(5)` + potential `kill_process_tree`.
3. Cancel `output_queue_task`.
4. Close sockets.

The watchdog thread wakes up when sentinels close (step 2), reads `self.resources.engine_dead` (already `True` from step 1), and returns without doing anything. **No double-shutdown path.**

### Unexpected engine death (the target scenario)

1. Kernel delivers SIGKILL / SIGSEGV / OOM-kill to the engine core process, or the process segfaults.
2. Sentinel fd closes.
3. `multiprocessing.connection.wait()` returns.
4. `self_ref()` returns a live `MPClient` (the client is still serving HTTP traffic).
5. `engine_dead` is currently `False` — check passes.
6. Set `engine_dead = True`.
7. `logger.error("Engine core proc EngineCore_0 died unexpectedly, shutting down client.")`.
8. `_self.shutdown()` → `self._finalizer()` → idempotent via `weakref.finalize()`:
   - `engine_dead` already true, no-op.
   - `terminate()` on already-dead processes is a no-op.
   - Sockets closed.
9. Next `/health` call from k8s: `self.errored` evaluates `engine_core.resources.engine_dead` → `True` → `raise EngineDeadError()`. FastAPI endpoint converts to 5xx. K8s liveness probe fails, pod gets restarted after `failureThreshold` attempts.

**Detection latency:** dominated by `periodSeconds` on the liveness probe, typically 10s by default. Watchdog itself fires within milliseconds of sentinel closure.

### Ray executor

In Ray-executor configurations, `MPClient` is still created (the ZMQ client path is universal), and the engine core still runs as a subprocess via `BackgroundProcHandle`, so `proc.sentinel` remains valid and the watchdog works identically. TP workers under Ray are Ray actors, not multiprocessing processes, so this watchdog does not observe them — but they are already monitored by Ray's own actor-death machinery, which feeds the same `executor_fail_callback` path.

### Idempotency & thread leaks

- `weakref.ref(self)` does not keep the client alive. If the client is garbage-collected before the watchdog wakes, `self_ref()` returns `None` and the thread exits cleanly.
- `Thread(daemon=True)` means the watchdog dies with the process; no leaks on interpreter shutdown.
- `_finalizer()` is registered via `weakref.finalize()`, which guarantees single invocation even under races.

## Validation (Manual, in k8s)

Three scenarios to run on a single pod after rebuilding the image. Each is one command, one check. Automated tests are out of scope per explicit user decision.

### 1. Python-level exception in engine core

Trigger: force a `torch.cuda.OutOfMemoryError` (or similar) by sending a request with a deliberately oversized context (`--max-model-len` high, prompt near the limit). The exception is caught in `run_engine_core`, `_send_engine_dead()` puts `ENGINE_CORE_DEAD` in the output queue, the client receives the marker, sets `engine_dead=True`.

**Expected:** `curl localhost:8000/health` returns 5xx immediately after the failed request. Before patch: returns 200.

### 2. TP-worker SIGKILL (only if TP > 1)

Trigger: `kubectl exec <pod> -- bash -c 'kill -9 $(pgrep -f "VllmWorker")'`

Path: existing `MultiprocWorkerMonitor` inside engine core → `executor_fail_callback` → `EXECUTOR_FAILED` → `RuntimeError` in busy loop → `_send_engine_dead()` → client marker.

**Expected:** `curl /health` → 5xx. Before patch: already `engine_dead=True` but `check_health` was a no-op, so still returned 200.

### 3. Engine core SIGKILL (the new watchdog path)

Trigger: `kubectl exec <pod> -- bash -c 'kill -9 $(pgrep -f "EngineCore_0")'`

Path: kernel closes the sentinel → `connection.wait()` unblocks → watchdog sets `engine_dead=True`, logs the error, calls `shutdown()`.

**Expected:**
- Client logs contain `"Engine core proc EngineCore_0 died unexpectedly, shutting down client."` (watchdog signature).
- `curl /health` → 5xx.
- After `failureThreshold × periodSeconds`, k8s restarts the pod.

Before patch: no log line, `/health` still returns 200, pod never restarts.

## What We Do Not Validate

- Engine core deadlock (live process, unresponsive) — not handled by either PR; out of scope.
- Performance impact — a single daemon thread blocked on `multiprocessing.connection.wait` has zero CPU cost; no benchmark needed.
- Upstream test parity — tests not backported per explicit user decision.

## Risks & Known Limitations

1. **`check_health` contract change.** Now raises `EngineDeadError` when `self.errored=True`, which includes not only `engine_dead` but also `not is_running` (i.e. after the output handler completes normally during shutdown). Any existing code that calls `check_health` and expects it to never raise will now see the exception on shutdown. Verified in 0.8.5: the only in-repo caller is the FastAPI `/health` endpoint, which already has `try/except` protection.
2. **Microsecond race in subclass constructors.** See "Subclass construction" above. Not reachable in practice.
3. **No test coverage.** Deliberate decision. Validation is manual in k8s via the three scenarios above.
4. **Does not cover engine core deadlocks.** A hung-but-alive engine core will not be detected. This is a separate class of problem outside the scope of both upstream PRs and this patch.
5. **Minor divergence from upstream.** Two lines in `start_engine_core_monitor` that collect `engine_processes` differ from the 0.10.1 version. If/when this fork is rebased onto 0.9.x or later, these two lines will conflict and should be deleted in favor of upstream's (which uses `self.resources.engine_manager.processes`).

## References

- PR #19821: https://github.com/vllm-project/vllm/pull/19821
- PR #21728: https://github.com/vllm-project/vllm/pull/21728
- 0.8.5 `async_llm.py` `check_health`: `vllm/v1/engine/async_llm.py:466`
- 0.8.5 `BackgroundResources` + `MPClient`: `vllm/v1/engine/core_client.py:298`
- 0.8.5 `BackgroundProcHandle`: `vllm/v1/utils.py:95`
- 0.8.5 existing `MultiprocWorkerMonitor`: `vllm/v1/executor/multiproc_executor.py:107`
- 0.8.5 `run_engine_core` except-handler → `_send_engine_dead`: `vllm/v1/engine/core.py:394`
