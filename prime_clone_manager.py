#!/usr/bin/env python3
"""
PRIME SRC v8.1 — Continuous Clone Project Scanner, Task Queue & Per-Item Controller

Solves:
1. Clone Project Continuous Scanning:
   - Automatically scans batch after batch until `end_msg_id` (if > 0) or end of source chat.
   - Zero manual button presses between batches.
   - Producer-consumer bounded `asyncio.Queue` separating scanning from concurrent download/upload workers.
   - One large file or failed item never blocks the entire Clone Project.
   - Contiguous watermark checkpointing (`ContiguousWatermark`) guarantees safe restart recovery
     with zero duplicate processing and zero skipped in-flight items.

2. STOP THIS / SKIP THIS Bug Fix:
   - Immediate single-tap cancellation without double-confirmation dialogs.
   - Immediate callback query acknowledgment before any message edit.
   - Proper `asyncio.Task` cancellation + `cancel_event` propagation + safe temp cleanup.
   - `STOP THIS` cancels ONLY the current item (does NOT cancel the entire Clone Project).
   - `SKIP THIS` cancels the current item, marks it skipped, and automatically continues to the next item.
"""

import asyncio
import logging
import time
from typing import Any, Callable, Dict, Optional, Set, Tuple

logger = logging.getLogger("prime_clone_manager")


# =============================================================================
#  CONTIGUOUS CHECKPOINT WATERMARK (SAFE CONCURRENT RESTART RECOVERY)
# =============================================================================
class ContiguousWatermark:
    """Tracks in-flight and completed message IDs so `last_msg_id` in SQLite
    never jumps past an unfinished concurrent item (e.g. a large file still downloading).
    On restart, unfinished IDs are resumed while already-finished IDs above the watermark
    are skipped cleanly by `ps_is_already_cloned`."""

    def __init__(self, initial_watermark: int = 0):
        self.watermark = int(initial_watermark or 0)
        self._in_flight: Set[int] = set()
        self._done: Set[int] = set()

    def mark_started(self, msg_id: int):
        mid = int(msg_id)
        self._in_flight.add(mid)

    def mark_finished(self, msg_id: int) -> int:
        mid = int(msg_id)
        self._in_flight.discard(mid)
        self._done.add(mid)
        return self._advance()

    def _advance(self) -> int:
        min_inflight = min(self._in_flight) if self._in_flight else None
        advanced = sorted(
            mid for mid in self._done
            if (min_inflight is None or mid < min_inflight)
        )
        for mid in advanced:
            if mid > self.watermark:
                self.watermark = mid
            self._done.discard(mid)
        return self.watermark

    @property
    def in_flight_ids(self) -> Set[int]:
        return set(self._in_flight)


# =============================================================================
#  PER-ITEM STOP THIS / SKIP THIS CONTROLLER (ZERO DOUBLE CONFIRMATION)
# =============================================================================
class CloneItemController:
    """Manages per-item `asyncio.Task` handles and `cancel_event`s for active Clone Projects
    and Bulk Tasks so `STOP THIS` and `SKIP THIS` act immediately and race-free."""

    def __init__(self):
        # key: (scope, owner_id) e.g. ("clone", pid) or ("bulk", tid)
        # value: dict[msg_id, {"task": Task, "cancel_event": Event, "action": str|None, "started_at": float}]
        self._items: Dict[Tuple[str, int], Dict[int, Dict[str, Any]]] = {}

    def register_item(self, scope: str, job_id: int, msg_id: int, task: asyncio.Task, cancel_event: asyncio.Event):
        bucket = self._items.setdefault((scope, int(job_id)), {})
        bucket[int(msg_id)] = {
            "task": task,
            "cancel_event": cancel_event,
            "action": None,
            "started_at": time.monotonic(),
        }

    def unregister_item(self, scope: str, job_id: int, msg_id: int):
        bucket = self._items.get((scope, int(job_id)))
        if bucket is not None:
            bucket.pop(int(msg_id), None)
            if not bucket:
                self._items.pop((scope, int(job_id)), None)

    def get_item_action(self, scope: str, job_id: int, msg_id: int) -> Optional[str]:
        entry = self._items.get((scope, int(job_id)), {}).get(int(msg_id))
        return entry["action"] if entry else None

    def _pick_target(self, scope: str, job_id: int, msg_id: Optional[int] = None) -> Tuple[Optional[int], Optional[Dict[str, Any]]]:
        bucket = self._items.get((scope, int(job_id)))
        if not bucket:
            return None, None
        if msg_id is not None and int(msg_id) in bucket:
            return int(msg_id), bucket[int(msg_id)]
        # Pick the oldest running item (most likely the large file currently active)
        oldest_mid = min(bucket.keys(), key=lambda m: bucket[m]["started_at"])
        return oldest_mid, bucket[oldest_mid]

    def cancel_item(self, scope: str, job_id: int, action: str, msg_id: Optional[int] = None) -> Tuple[bool, Optional[int]]:
        """Immediately cancel the running item's asyncio task (`action` is 'stop_item' or 'skip_item').
        Does NOT cancel the parent Clone Project or Bulk Task."""
        target_mid, entry = self._pick_target(scope, job_id, msg_id)
        if entry is None:
            return False, None
        entry["action"] = action
        entry["cancel_event"].set()
        task = entry.get("task")
        if task is not None and not task.done():
            task.cancel()
        return True, target_mid

    def cancel_all_items(self, scope: str, job_id: int, action: str = "project_stop"):
        bucket = self._items.get((scope, int(job_id)), {})
        for entry in list(bucket.values()):
            entry["action"] = action
            entry["cancel_event"].set()
            task = entry.get("task")
            if task is not None and not task.done():
                task.cancel()


# Global singleton used by bot.py callbacks and runners
CLONE_ITEM_CONTROLLER = CloneItemController()


# =============================================================================
#  CONTINUOUS MULTI-BATCH CLONE PROJECT ENGINE (PRODUCER-CONSUMER TASK QUEUE)
# =============================================================================
async def run_continuous_clone_engine(
    *,
    pid: int,
    proj: Dict[str, Any],
    rt: Dict[str, Any],
    scan_client: Any,
    scan_entity: Any,
    dest_entity: Any,
    dest_title: str,
    dest_is_forum: bool,
    src_is_forum: bool,
    source_topics_map: Dict[int, str],
    bot_src_ent: Any,
    uclient: Any,
    user_src_ent: Any,
    ed_cfg: Any,
    rn_cfg: Any,
    # Injected PRIME SRC callbacks so this module stays 100% decoupled & testable
    is_already_cloned_fn: Callable,
    record_cloned_fn: Callable,
    transfer_fn: Callable,
    db_update_fn: Callable,
    resolve_topic_fn: Optional[Callable] = None,
    extract_src_topic_fn: Optional[Callable] = None,
    topic_action_types: tuple = (),
    rate_limiter: Any = None,
    tracker_factory: Optional[Callable] = None,
    msg_signature_fn: Optional[Callable] = None,
    batch_size: int = 100,
    worker_count: int = 2,
    item_controller: Optional[CloneItemController] = None,
) -> Dict[str, Any]:
    """Continuously scan and process Clone Project `pid` until `end_msg_id` (or end of channel).

    - Scans in consecutive batches of `batch_size` without stopping between batches.
    - Enqueues pending items into a bounded `asyncio.Queue` consumed by `worker_count` workers.
    - Supports immediate per-item `STOP THIS` and `SKIP THIS` via `item_controller`.
    - Handles failed items without stopping the project.
    - Advances `last_msg_id` via `ContiguousWatermark` for exact crash/restart recovery.
    """
    ctrl = item_controller or CLONE_ITEM_CONTROLLER
    uid = int(proj["user_id"])
    src_chat = proj["source_chat"]
    dst_chat = proj["dest_chat"]
    end_msg_id = int(proj.get("end_msg_id") or 0)
    start_msg_id = max(1, int(proj.get("start_msg_id") or 1))
    initial_cursor = max(int(proj.get("last_msg_id") or 0), start_msg_id - 1)

    watermark = ContiguousWatermark(initial_watermark=initial_cursor)
    batch_size = max(10, int(batch_size or 100))
    worker_count = max(1, min(4, int(worker_count or 2)))

    work_queue: asyncio.Queue = asyncio.Queue(maxsize=max(batch_size, worker_count * 8))
    stats_lock = asyncio.Lock()
    stats = {
        "scanned": 0,
        "batches": 0,
        "cloned": 0,
        "skipped": 0,
        "failed": 0,
        "stopped_items": 0,
        "last_msg_id": initial_cursor,
        "reached_end": False,
        "final_status": "completed",
    }

    current_tracker = None
    if tracker_factory is not None:
        current_tracker = tracker_factory(total_msgs=batch_size)
        rt["tracker"] = current_tracker

    def _project_stopped() -> bool:
        return rt.get("control") in ("stop", "cancel")

    async def _wait_if_paused():
        while rt.get("control") == "pause":
            await db_update_fn("status", pid, status="paused")
            await asyncio.sleep(0.5)

    async def _scanner_producer():
        cursor_id = initial_cursor
        while not _project_stopped():
            await _wait_if_paused()
            if _project_stopped():
                break
            if end_msg_id > 0 and cursor_id >= end_msg_id:
                stats["reached_end"] = True
                break

            batch = []
            try:
                iter_kwargs = {"min_id": cursor_id, "reverse": True, "limit": batch_size}
                if end_msg_id > 0:
                    # Telethon max_id is exclusive, so end_msg_id + 1 includes end_msg_id
                    iter_kwargs["max_id"] = end_msg_id + 1
                async for m in scan_client.iter_messages(scan_entity, **iter_kwargs):
                    if m is not None and getattr(m, "id", None) is not None:
                        mid = int(m.id)
                        if end_msg_id > 0 and mid > end_msg_id:
                            continue
                        batch.append(m)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                await db_update_fn("error", pid, error=f"Scan error: {type(e).__name__}: {str(e)[:120]}")
                break

            if not batch:
                stats["reached_end"] = True
                break

            stats["batches"] += 1
            batch.sort(key=lambda x: int(x.id))
            max_in_batch = int(batch[-1].id)

            if current_tracker is not None:
                async with stats_lock:
                    new_total = stats["scanned"] + len(batch)
                    current_tracker.total_msgs = max(current_tracker.total_msgs, new_total)

            for m in batch:
                if _project_stopped():
                    break
                await _wait_if_paused()
                if _project_stopped():
                    break
                mid = int(m.id)
                stats["scanned"] += 1
                watermark.mark_started(mid)

                # Duplicate protection
                if await is_already_cloned_fn(pid, src_chat, mid, dst_chat):
                    async with stats_lock:
                        stats["skipped"] += 1
                        wm = watermark.mark_finished(mid)
                        stats["last_msg_id"] = wm
                    if current_tracker is not None:
                        current_tracker.skipped_msgs = stats["skipped"]
                    await db_update_fn("skipped", pid, last_msg_id=wm)
                    continue

                # Handle service / topic action messages synchronously in scanner
                act = getattr(m, "action", None)
                if act is not None:
                    if topic_action_types and isinstance(act, topic_action_types) and resolve_topic_fn is not None:
                        try:
                            src_tid = extract_src_topic_fn(m) if extract_src_topic_fn else 1
                            t_title = str(getattr(act, "title", "") or "").strip()
                            if t_title:
                                source_topics_map[src_tid] = t_title
                                await resolve_topic_fn(src_tid, t_title, sample_text="")
                        except Exception:
                            pass
                        async with stats_lock:
                            wm = watermark.mark_finished(mid)
                            stats["last_msg_id"] = wm
                        await db_update_fn("cursor", pid, last_msg_id=wm)
                    else:
                        async with stats_lock:
                            stats["skipped"] += 1
                            wm = watermark.mark_finished(mid)
                            stats["last_msg_id"] = wm
                        if current_tracker is not None:
                            current_tracker.skipped_msgs = stats["skipped"]
                        await db_update_fn("skipped", pid, last_msg_id=wm)
                    continue

                await work_queue.put(m)

            cursor_id = max(cursor_id, max_in_batch)
            if end_msg_id > 0 and cursor_id >= end_msg_id:
                stats["reached_end"] = True
                break
            if len(batch) < batch_size:
                # Reached end of available messages in source chat
                stats["reached_end"] = True
                break

        # Signal all workers to exit once queue drains
        for _ in range(worker_count):
            await work_queue.put(None)

    async def _worker_consumer(worker_idx: int):
        while True:
            m = await work_queue.get()
            if m is None:
                work_queue.task_done()
                break

            mid = int(m.id)
            try:
                if _project_stopped():
                    watermark.mark_finished(mid)
                    continue
                await _wait_if_paused()
                if _project_stopped():
                    watermark.mark_finished(mid)
                    continue

                dest_topic_id = None
                if src_is_forum and resolve_topic_fn is not None:
                    try:
                        src_tid = extract_src_topic_fn(m) if extract_src_topic_fn else 1
                        dest_topic_id = await resolve_topic_fn(
                            src_tid,
                            source_topics_map.get(src_tid),
                            sample_text=(getattr(m, "text", "") or ""),
                        )
                    except Exception:
                        dest_topic_id = None

                if current_tracker is not None:
                    async with stats_lock:
                        done_so_far = stats["cloned"] + stats["failed"] + stats["skipped"] + stats["stopped_items"]
                    current_tracker.set_file_index(done_so_far + 1, max(current_tracker.total_msgs, stats["scanned"]))

                rl_tok = None
                if rate_limiter is not None:
                    rl_tok = await rate_limiter.acquire_slot(uid, "PRIVATE_SAVE")

                item_cancel_ev = asyncio.Event()
                item_cancel_fn = lambda: bool(item_cancel_ev.is_set() or _project_stopped())

                async def _run_item():
                    return await transfer_fn(
                        uid=uid,
                        source_chat=src_chat,
                        msg_id=mid,
                        destination=dest_entity,
                        reply_to_topic_id=dest_topic_id,
                        ed_cfg=ed_cfg,
                        rn_cfg=rn_cfg,
                        tracker=current_tracker,
                        bot_source_entity=bot_src_ent,
                        user_client=uclient,
                        user_source_entity=user_src_ent,
                        cancel_checker=item_cancel_fn,
                        cancel_event=item_cancel_ev,
                        task_id=f"ps_clone_{pid}_{mid}",
                    )

                item_task = asyncio.create_task(_run_item())
                ctrl.register_item("clone", pid, mid, item_task, item_cancel_ev)
                rt["current_item_id"] = mid

                res_code = "failed:unknown"
                sent_obj = None
                route_used = "NONE"
                item_action = None
                try:
                    res_code, sent_obj, route_used = await item_task
                except asyncio.CancelledError:
                    item_action = ctrl.get_item_action("clone", pid, mid)
                    if _project_stopped() or item_action == "project_stop":
                        if rate_limiter is not None and rl_tok is not None:
                            await rate_limiter.release_slot(uid, rl_tok)
                        raise
                    if item_action == "skip_item":
                        res_code = "skipped_by_user"
                    elif item_action == "stop_item":
                        res_code = "stopped_by_user"
                    else:
                        res_code = "stopped_by_user"
                except Exception as exc:
                    res_code = f"failed:{type(exc).__name__}"
                    logger.warning("Clone #%s msg %s failed: %r", pid, mid, exc)
                finally:
                    ctrl.unregister_item("clone", pid, mid)

                if res_code == "saved":
                    if rate_limiter is not None and rl_tok is not None:
                        await rate_limiter.commit_slot(uid, rl_tok, "PRIVATE_SAVE", op_id=f"ps_clone:{pid}:{mid}")
                    dest_mid = int(getattr(sent_obj, "id", 0) or 0)
                    sig = msg_signature_fn(m) if msg_signature_fn else ""
                    await record_cloned_fn(
                        project_id=pid,
                        user_id=uid,
                        source_chat=src_chat,
                        source_msg_id=mid,
                        dest_chat=dst_chat,
                        dest_msg_id=dest_mid,
                        dest_topic_id=int(dest_topic_id or 0),
                        route=route_used,
                        content_sig=sig,
                    )
                    async with stats_lock:
                        stats["cloned"] += 1
                        wm = watermark.mark_finished(mid)
                        stats["last_msg_id"] = wm
                    if current_tracker is not None:
                        current_tracker.completed_msgs = stats["cloned"]
                    await db_update_fn("cloned", pid, last_msg_id=wm)
                elif res_code in ("skipped", "missing", "skipped_by_user"):
                    if rate_limiter is not None and rl_tok is not None:
                        await rate_limiter.release_slot(uid, rl_tok)
                    async with stats_lock:
                        stats["skipped"] += 1
                        wm = watermark.mark_finished(mid)
                        stats["last_msg_id"] = wm
                    if current_tracker is not None:
                        current_tracker.skipped_msgs = stats["skipped"]
                    await db_update_fn("skipped", pid, last_msg_id=wm)
                elif res_code == "stopped_by_user":
                    # STOP THIS: item cancelled & cleaned up; project continues safely without cancelling project
                    if rate_limiter is not None and rl_tok is not None:
                        await rate_limiter.release_slot(uid, rl_tok)
                    async with stats_lock:
                        stats["stopped_items"] += 1
                        wm = watermark.mark_finished(mid)
                        stats["last_msg_id"] = wm
                    if current_tracker is not None:
                        current_tracker.skipped_msgs = stats["skipped"] + stats["stopped_items"]
                    await db_update_fn("cursor", pid, last_msg_id=wm)
                else:
                    if rate_limiter is not None and rl_tok is not None:
                        await rate_limiter.release_slot(uid, rl_tok)
                    async with stats_lock:
                        stats["failed"] += 1
                        wm = watermark.mark_finished(mid)
                        stats["last_msg_id"] = wm
                    if current_tracker is not None:
                        current_tracker.failed_msgs = stats["failed"]
                    await db_update_fn("failed", pid, last_msg_id=wm, error=res_code[:160])

                if current_tracker is not None:
                    await current_tracker.refresh()
                await asyncio.sleep(0.05)
            except asyncio.CancelledError:
                if _project_stopped():
                    break
            finally:
                work_queue.task_done()

    producer_task = asyncio.create_task(_scanner_producer())
    worker_tasks = [asyncio.create_task(_worker_consumer(i)) for i in range(worker_count)]

    try:
        await producer_task
        await asyncio.gather(*worker_tasks, return_exceptions=True)
    except asyncio.CancelledError:
        ctrl.cancel_all_items("clone", pid, action="project_stop")
        for wt in worker_tasks:
            if not wt.done():
                wt.cancel()
        await asyncio.gather(*worker_tasks, return_exceptions=True)
        raise
    finally:
        if not producer_task.done():
            producer_task.cancel()
            await asyncio.gather(producer_task, return_exceptions=True)
        for wt in worker_tasks:
            if not wt.done():
                wt.cancel()
        await asyncio.gather(*worker_tasks, return_exceptions=True)

    if rt.get("control") == "stop":
        stats["final_status"] = "stopped"
        await db_update_fn("status", pid, status="stopped")
    elif rt.get("control") == "cancel":
        stats["final_status"] = "cancelled"
        await db_update_fn("status", pid, status="cancelled")
    elif stats["reached_end"]:
        stats["final_status"] = "completed"
        await db_update_fn("initial_done", pid, last_msg_id=stats["last_msg_id"], end_reached=(end_msg_id > 0))

    return stats
