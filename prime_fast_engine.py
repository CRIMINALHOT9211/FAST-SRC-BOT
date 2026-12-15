#!/usr/bin/env python3
"""
PRIME SRC v8.1 — Fast MTProto Download & Upload Engine (Pure Telethon)

Adapted from SaveRestrict's pipelined MTProto GetFile/CDN architecture into
PRIME SRC's native Telethon codebase (zero Pyrogram mixing).

Key capabilities:
- Direct MTProto `upload.GetFileRequest` pipelined chunk downloading (1 MB chunks)
- Adaptive concurrent window (4 -> 16 in-flight chunks, auto-throttled on FloodWait/timeout)
- CDN download support (`FileCdnRedirect` -> `GetCdnFileRequest` + AES-256-CTR decrypt + `ReuploadCdnFileRequest`)
- Multiple session utilization with cross-DC auth export/import & dead-socket replacement
- Reliable retry & 4-round failed-chunk recovery with `FileReferenceExpired` refresh
- Optimized MTProto `SaveBigFilePartRequest` / `SaveFilePartRequest` parallel uploads
- Streaming positional disk I/O (`os.pwrite` / `os.pread` in executor) — zero full-file RAM buffering
- Accurate live speed, average speed (excluding FloodWait), and ETA tracking
- Strict routing helper preserving bot-admin public channel & direct-save workflows
"""

import asyncio
import hashlib
import logging
import math
import os
import random
import tempfile
import threading
import time
from collections import deque
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from telethon import TelegramClient, errors, helpers as tl_helpers
from telethon.network import ConnectionTcpFull
from telethon.sessions import StringSession
from telethon.tl import functions, types

logger = logging.getLogger("prime_fast_engine")

# =============================================================================
#  CONSTANTS & CONFIGURATION
# =============================================================================
DL_CHUNK_SIZE = int(os.getenv("PG_FAST_DL_CHUNK_BYTES", str(1024 * 1024)))  # 1 MB aligned MTProto chunk
DL_MIN_WINDOW = max(2, int(os.getenv("PG_FAST_DL_MIN_WIN", "4")))
DL_INIT_WINDOW = max(DL_MIN_WINDOW, int(os.getenv("PG_FAST_DL_INIT_WIN", "8")))
DL_MAX_WINDOW = max(DL_INIT_WINDOW, int(os.getenv("PG_FAST_DL_MAX_WIN", "16")))
DL_RPC_TIMEOUT = float(os.getenv("PG_FAST_DL_RPC_TIMEOUT", "25.0"))
DL_RECOVERY_ROUNDS = max(1, int(os.getenv("PG_FAST_DL_RECOVERY_ROUNDS", "4")))
DL_MIN_MULTISESSION_PART = 2 * 1024 * 1024  # 2 MB minimum per-session range

UL_PART_SIZE_KB = max(64, min(512, int(os.getenv("PG_UPLOAD_CHUNK_SIZE_KB", "512"))))
UL_PART_SIZE = UL_PART_SIZE_KB * 1024
UL_RPC_TIMEOUT = float(os.getenv("PG_FAST_UL_RPC_TIMEOUT", "30.0"))
UL_MAX_RETRIES = max(3, int(os.getenv("PG_UPLOAD_MAX_RETRIES", "5")))
UL_MAX_WORKERS = max(2, min(16, int(os.getenv("PG_UPLOAD_MAX_WORKERS", "10"))))
UL_MIN_WORKERS = max(1, min(UL_MAX_WORKERS, int(os.getenv("PG_UPLOAD_MIN_WORKERS", "4"))))

_FILE_REF_ERRORS = tuple(
    e for e in (
        getattr(errors, "FileReferenceExpiredError", None),
        getattr(errors, "FileReferenceInvalidError", None),
        getattr(errors, "FileReferenceEmptyError", None),
    )
    if e is not None
)
_AUTH_BYTES_ERR = getattr(errors, "AuthBytesInvalidError", Exception)
_FILE_MIGRATE_ERR = getattr(errors, "FileMigrateError", Exception)
_FLOOD_ERRORS = tuple(
    e for e in (
        getattr(errors, "FloodWaitError", None),
        getattr(errors, "FloodPremiumWaitError", None),
    )
    if e is not None
)

# Public-channel bot-admin check cache: (bot_id, chat_id) -> (is_admin, monotonic_ts)
_BOT_ADMIN_CACHE: Dict[Tuple[int, str], Tuple[bool, float]] = {}
_BOT_ADMIN_CACHE_TTL = 300.0


# =============================================================================
#  ACCURATE LIVE SPEED, AVERAGE SPEED & ETA TRACKER
# =============================================================================
class SpeedMetricsTracker:
    """Computes accurate real-time sliding-window speed, active average speed
    (excluding FloodWait pauses), peak speed, and ETA from actual transferred bytes."""

    def __init__(self, total_bytes: int, window_seconds: float = 4.0):
        self.total_bytes = max(0, int(total_bytes or 0))
        self.window_seconds = max(0.5, float(window_seconds))
        self.started_at = time.monotonic()
        self.processed_bytes = 0
        self.peak_speed_bps = 0.0
        self._samples: deque = deque(maxlen=64)
        self._samples.append((self.started_at, 0))
        self._fw_paused_s = 0.0
        self._fw_start: Optional[float] = None

    def pause_for_floodwait(self):
        if self._fw_start is None:
            self._fw_start = time.monotonic()

    def resume_from_floodwait(self):
        if self._fw_start is not None:
            self._fw_paused_s += max(0.0, time.monotonic() - self._fw_start)
            self._fw_start = None

    def update(self, current_bytes: int) -> Dict[str, float]:
        now = time.monotonic()
        cur = max(0, int(current_bytes or 0))
        self.processed_bytes = cur
        self._samples.append((now, cur))
        while len(self._samples) > 2 and (now - self._samples[0][0]) > self.window_seconds:
            self._samples.popleft()

        live_bps = 0.0
        if len(self._samples) >= 2:
            t0, b0 = self._samples[0]
            dt = now - t0
            if dt > 0.001 and cur >= b0:
                live_bps = (cur - b0) / dt

        fw_total = self._fw_paused_s
        if self._fw_start is not None:
            fw_total += max(0.0, now - self._fw_start)
        active_elapsed = max(0.001, (now - self.started_at) - fw_total)
        avg_bps = cur / active_elapsed if cur > 0 else 0.0

        if live_bps > self.peak_speed_bps:
            self.peak_speed_bps = live_bps
        if avg_bps > self.peak_speed_bps:
            self.peak_speed_bps = avg_bps

        eff_bps = live_bps if live_bps > 0 else avg_bps
        remaining = max(0, self.total_bytes - cur)
        eta_s = (remaining / eff_bps) if (eff_bps > 0 and self.total_bytes > 0) else 0.0
        pct = min(100.0, (cur * 100.0 / self.total_bytes)) if self.total_bytes > 0 else 0.0

        return {
            "processed_bytes": cur,
            "total_bytes": self.total_bytes,
            "percent": pct,
            "live_bps": live_bps,
            "avg_bps": avg_bps,
            "peak_bps": self.peak_speed_bps,
            "eta_s": eta_s,
            "active_elapsed_s": active_elapsed,
            "floodwait_s": fw_total,
        }


# =============================================================================
#  ROUTING HELPERS (STRICT COMPLIANCE WITH SECTION 1)
# =============================================================================
async def is_bot_admin_in_public_channel(bot_client, entity, is_public_source: bool) -> bool:
    """Return True if `is_public_source` is True and `bot_client` is an admin in `entity`.
    Results are cached for 5 minutes to avoid redundant get_permissions RPC calls."""
    if not is_public_source or bot_client is None or entity is None:
        return False

    chat_key = str(getattr(entity, "id", None) or getattr(entity, "username", None) or id(entity))
    cache_key = (id(bot_client), chat_key)
    now = time.monotonic()
    cached = _BOT_ADMIN_CACHE.get(cache_key)
    if cached and (now - cached[1]) < _BOT_ADMIN_CACHE_TTL:
        return cached[0]

    is_adm = False
    try:
        perms = await asyncio.wait_for(bot_client.get_permissions(entity, "me"), timeout=10.0)
        is_adm = bool(getattr(perms, "is_admin", False) or getattr(perms, "is_creator", False))
    except Exception:
        is_adm = False

    _BOT_ADMIN_CACHE[cache_key] = (is_adm, now)
    return is_adm


def clear_bot_admin_cache():
    """Clear the cached bot-admin status (useful in tests or after permission changes)."""
    _BOT_ADMIN_CACHE.clear()


def select_transfer_engine(
    is_public_source: bool,
    bot_is_admin: bool,
    has_user_access: bool,
) -> str:
    """Decide whether a download+upload workflow should use the new fast MTProto engine
    or preserve the existing PRIME SRC download/upload method.

    Routing rules:
    1. Public channel where bot IS admin -> 'existing' (preserve existing download/upload method)
    2. Public channel where bot is NOT admin & user session has access -> 'fast_mtproto'
    3. Private channel accessible through authorized user session -> 'fast_mtproto'
    4. Fallback -> 'existing'
    """
    if is_public_source:
        if bot_is_admin:
            return "existing"
        if has_user_access:
            return "fast_mtproto"
        return "existing"
    if has_user_access:
        return "fast_mtproto"
    return "existing"


# =============================================================================
#  CDN AES-256-CTR DECRYPTION & TELETHON INPUT LOCATION BUILDER
# =============================================================================
def ctr256_decrypt(data: bytes, key: bytes, iv: bytes, offset: int) -> bytes:
    """Decrypt Telegram CDN chunk using AES-256-CTR with offset-adjusted 32-bit BE counter."""
    if not data:
        return b""
    iv_mod = bytes(iv[:-4]) + (offset // 16).to_bytes(4, "big")
    cipher = Cipher(algorithms.AES(key), modes.CTR(iv_mod))
    decryptor = cipher.decryptor()
    return decryptor.update(data) + decryptor.finalize()


def extract_telethon_download_info(message) -> Optional[Dict[str, Any]]:
    """Extract Telethon InputFileLocation, file_size, dc_id, and filename from a Telethon Message."""
    if message is None:
        return None
    media = getattr(message, "media", None)
    if media is None:
        return None

    doc = getattr(media, "document", None)
    if doc is not None and getattr(doc, "id", None) is not None and getattr(doc, "access_hash", None) is not None:
        file_size = int(getattr(doc, "size", 0) or 0)
        dc_id = int(getattr(doc, "dc_id", 0) or 0)
        file_ref = getattr(doc, "file_reference", b"") or b""
        file_name = None
        for attr in (getattr(doc, "attributes", None) or []):
            fn = getattr(attr, "file_name", None)
            if fn:
                file_name = os.path.basename(str(fn))
                break
        if not file_name:
            mime = str(getattr(doc, "mime_type", "") or "")
            ext = ".mp4" if "video" in mime else (".mp3" if "audio" in mime else ".bin")
            file_name = f"doc_{doc.id}{ext}"
        loc = types.InputDocumentFileLocation(
            id=int(doc.id),
            access_hash=int(doc.access_hash),
            file_reference=file_ref,
            thumb_size="",
        )
        return {
            "location": loc,
            "file_size": file_size,
            "dc_id": dc_id,
            "file_name": file_name,
            "kind": "document",
        }

    photo = getattr(media, "photo", None)
    if photo is not None and getattr(photo, "id", None) is not None and getattr(photo, "access_hash", None) is not None:
        sizes = list(getattr(photo, "sizes", None) or [])
        best = None
        best_size = 0
        for sz in sizes:
            if type(sz).__name__ in ("PhotoStrippedSize", "PhotoCachedSize"):
                continue
            s_bytes = int(getattr(sz, "size", 0) or 0)
            if s_bytes == 0 and getattr(sz, "sizes", None):
                s_bytes = int(sz.sizes[-1])
            if s_bytes >= best_size:
                best_size = s_bytes
                best = sz
        if best is not None and best_size > 0:
            thumb_type = str(getattr(best, "type", "") or "")
            loc = types.InputPhotoFileLocation(
                id=int(photo.id),
                access_hash=int(photo.access_hash),
                file_reference=getattr(photo, "file_reference", b"") or b"",
                thumb_size=thumb_type,
            )
            return {
                "location": loc,
                "file_size": best_size,
                "dc_id": int(getattr(photo, "dc_id", 0) or 0),
                "file_name": f"photo_{photo.id}.jpg",
                "kind": "photo",
            }
    return None


# =============================================================================
#  TELETHON MEDIA DC & CDN SESSION POOL
# =============================================================================
class _SenderInvoker:
    """Thin uniform invoker wrapping either a Telethon MTProtoSender or TelegramClient."""

    def __init__(self, target, is_sender: bool = False, owner_client=None, dc_id: int = 0):
        self.target = target
        self.is_sender = is_sender
        self.owner_client = owner_client
        self.dc_id = dc_id
        self.closed = False

    async def invoke(self, request):
        if self.is_sender:
            return await self.target.send(request)
        return await self.target(request)

    async def close(self):
        if self.closed:
            return
        self.closed = True
        try:
            if self.is_sender:
                if self.owner_client is not None and hasattr(self.owner_client, "_return_exported_sender"):
                    await self.owner_client._return_exported_sender(self.target)
                elif hasattr(self.target, "disconnect"):
                    await self.target.disconnect()
            else:
                if self.target is not self.owner_client and hasattr(self.target, "disconnect"):
                    await self.target.disconnect()
        except Exception:
            pass


class TelethonMtprotoPool:
    """Dedicated Telethon Media DC & CDN Session Pool.
    - Uses Telethon's native `_borrow_exported_sender(dc_id)` when cross-DC access is needed
      (avoiding `AuthKeyDuplicatedError` while isolating media DC sockets).
    - Supports dead-socket replacement (`drop_session`) on timeout or broken connection.
    - Supports CDN DC connections (`get_cdn_session`).
    - Works seamlessly with mock/fake clients in unit tests.
    """

    def __init__(
        self,
        clients: Dict[Any, Any],
        api_id: int = 0,
        api_hash: str = "",
    ):
        self._client_map = dict(clients)
        self._api_id = api_id
        self._api_hash = api_hash
        self._sessions: Dict[Tuple[Any, int], _SenderInvoker] = {}
        self._cdn_sessions: Dict[Tuple[Any, int], _SenderInvoker] = {}
        self._locks: Dict[Tuple[Any, int], asyncio.Lock] = {}

    def _get_lock(self, key: Tuple[Any, int]) -> asyncio.Lock:
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock

    async def get_session(self, client_key: Any, dc_id: int) -> _SenderInvoker:
        cache_key = (client_key, int(dc_id or 0))
        existing = self._sessions.get(cache_key)
        if existing is not None and not existing.closed:
            return existing

        async with self._get_lock(cache_key):
            existing = self._sessions.get(cache_key)
            if existing is not None and not existing.closed:
                return existing

            client = self._client_map[client_key]
            home_dc = int(getattr(getattr(client, "session", None), "dc_id", 0) or 0)

            # Same DC or mock client without _borrow_exported_sender: invoke directly on client
            if not dc_id or dc_id == home_dc or not hasattr(client, "_borrow_exported_sender"):
                inv = _SenderInvoker(client, is_sender=False, owner_client=client, dc_id=dc_id or home_dc)
                self._sessions[cache_key] = inv
                return inv

            # Cross-DC: borrow Telethon exported sender (handles auth.ExportAuthorization + ImportAuthorization)
            last_err = None
            for attempt in range(4):
                try:
                    sender = await asyncio.wait_for(client._borrow_exported_sender(int(dc_id)), timeout=20.0)
                    inv = _SenderInvoker(sender, is_sender=True, owner_client=client, dc_id=int(dc_id))
                    self._sessions[cache_key] = inv
                    return inv
                except _AUTH_BYTES_ERR as e:
                    last_err = e
                    await asyncio.sleep(1.0)
                except Exception as e:
                    last_err = e
                    await asyncio.sleep(min(2.0, 0.5 * (attempt + 1)))

            # Fallback to direct client invocation (Telethon may handle migration internally)
            logger.debug("Cross-DC borrow fallback for DC %s: %r", dc_id, last_err)
            inv = _SenderInvoker(client, is_sender=False, owner_client=client, dc_id=int(dc_id))
            self._sessions[cache_key] = inv
            return inv

    async def drop_session(self, client_key: Any, dc_id: int):
        cache_key = (client_key, int(dc_id or 0))
        inv = self._sessions.pop(cache_key, None)
        if inv is not None:
            await inv.close()

    async def get_cdn_session(self, client_key: Any, cdn_dc: int) -> _SenderInvoker:
        cache_key = (client_key, int(cdn_dc))
        existing = self._cdn_sessions.get(cache_key)
        if existing is not None and not existing.closed:
            return existing

        async with self._get_lock(("cdn", cache_key)):
            existing = self._cdn_sessions.get(cache_key)
            if existing is not None and not existing.closed:
                return existing

            client = self._client_map[client_key]
            # Support custom test hook or Telethon's internal CDN sender creator
            if hasattr(client, "get_cdn_sender"):
                sender = await client.get_cdn_sender(int(cdn_dc))
                inv = _SenderInvoker(sender, is_sender=hasattr(sender, "send"), owner_client=client, dc_id=int(cdn_dc))
            elif hasattr(client, "_create_exported_sender"):
                sender = await asyncio.wait_for(client._create_exported_sender(int(cdn_dc)), timeout=20.0)
                inv = _SenderInvoker(sender, is_sender=True, owner_client=client, dc_id=int(cdn_dc))
            elif hasattr(client, "_borrow_exported_sender"):
                sender = await asyncio.wait_for(client._borrow_exported_sender(int(cdn_dc)), timeout=20.0)
                inv = _SenderInvoker(sender, is_sender=True, owner_client=client, dc_id=int(cdn_dc))
            else:
                inv = _SenderInvoker(client, is_sender=False, owner_client=client, dc_id=int(cdn_dc))
            self._cdn_sessions[cache_key] = inv
            return inv

    async def drop_cdn_session(self, client_key: Any, cdn_dc: int):
        cache_key = (client_key, int(cdn_dc))
        inv = self._cdn_sessions.pop(cache_key, None)
        if inv is not None:
            await inv.close()

    async def stop(self):
        for inv in list(self._sessions.values()):
            await inv.close()
        self._sessions.clear()
        for inv in list(self._cdn_sessions.values()):
            await inv.close()
        self._cdn_sessions.clear()
        self._locks.clear()


# =============================================================================
#  LOW-LEVEL STREAMING DISK I/O HELPERS (ZERO FULL-FILE RAM BUFFERING)
# =============================================================================
def _pwrite_all_sync(fd: int, data: bytes, offset: int) -> int:
    view = memoryview(data)
    total = len(view)
    written = 0
    while written < total:
        n = os.pwrite(fd, view[written:], offset + written)
        if n <= 0:
            raise OSError(f"os.pwrite returned {n} at offset {offset + written}")
        written += n
    return written


def _pread_chunk_sync(fd: Optional[int], offset: int, length: int, fh=None, fh_lock=None) -> bytes:
    if fd is not None and hasattr(os, "pread"):
        return os.pread(fd, length, offset)
    if fh is not None:
        if fh_lock is not None:
            with fh_lock:
                fh.seek(offset)
                return fh.read(length)
        fh.seek(offset)
        return fh.read(length)
    raise RuntimeError("No readable file handle available")


async def _interruptible_sleep(
    seconds: float,
    cancel_checker: Optional[Callable[[], bool]] = None,
    cancel_event: Optional[asyncio.Event] = None,
):
    deadline = time.monotonic() + max(0.0, float(seconds or 0.0))
    while True:
        if (cancel_checker and cancel_checker()) or (cancel_event and cancel_event.is_set()):
            raise asyncio.CancelledError("Operation cancelled")
        left = deadline - time.monotonic()
        if left <= 0:
            return
        await asyncio.sleep(min(0.25, left))


# =============================================================================
#  FAST PIPELINED MTProto DOWNLOADER (DIRECT upload.GetFile + CDN + RECOVERY)
# =============================================================================
async def fast_mtproto_download(
    primary_client,
    message,
    dest_dir: str,
    *,
    extra_clients: Optional[Sequence[Any]] = None,
    source_chat: Any = None,
    progress_callback: Optional[Callable] = None,
    state_callback: Optional[Callable] = None,
    cancel_checker: Optional[Callable[[], bool]] = None,
    cancel_event: Optional[asyncio.Event] = None,
    chunk_size: int = DL_CHUNK_SIZE,
    min_window: int = DL_MIN_WINDOW,
    init_window: int = DL_INIT_WINDOW,
    max_window: int = DL_MAX_WINDOW,
    rpc_timeout: float = DL_RPC_TIMEOUT,
    recovery_rounds: int = DL_RECOVERY_ROUNDS,
    fallback_fn: Optional[Callable] = None,
) -> Tuple[str, Dict[str, Any]]:
    """Direct MTProto `upload.GetFileRequest` pipelined downloader for Telethon.

    Returns `(downloaded_file_path, metrics_dict)`.
    Cleans up incomplete temporary files automatically on cancellation or failure.
    """
    def _is_cancelled() -> bool:
        return bool(
            (cancel_checker and cancel_checker())
            or (cancel_event is not None and cancel_event.is_set())
        )

    if _is_cancelled():
        raise asyncio.CancelledError("Download cancelled before start")

    info = extract_telethon_download_info(message)
    if info is None or info["file_size"] <= 0:
        if fallback_fn is not None:
            path = await fallback_fn(primary_client, message, progress_callback=progress_callback)
            sz = os.path.getsize(path) if (path and os.path.isfile(path)) else 0
            return path, {
                "engine": "fallback",
                "bytes": sz,
                "duration_s": 0.001,
                "avg_bps": 0.0,
                "peak_bps": 0.0,
                "recovered_chunks": 0,
                "cdn_chunks": 0,
                "sessions": 1,
            }
        raise ValueError("Message has no valid downloadable MTProto media")

    file_size = info["file_size"]
    file_name = info["file_name"]
    os.makedirs(dest_dir, exist_ok=True)
    workdir = tempfile.mkdtemp(prefix="pgfastdl_", dir=dest_dir)
    target_path = os.path.join(workdir, file_name)

    msg_id = int(getattr(message, "id", 0) or 0)
    chat_ref = source_chat or getattr(message, "chat_id", None) or getattr(message, "peer_id", None)

    # Resolve all distinct sessions that can access this message
    clients_map: Dict[int, Any] = {0: primary_client}
    info_map: Dict[int, Dict[str, Any]] = {0: dict(info)}
    seen_ids = {id(primary_client)}

    if extra_clients and file_size >= DL_MIN_MULTISESSION_PART and chat_ref is not None and msg_id > 0:
        idx_next = 1
        for ec in extra_clients:
            if ec is None or id(ec) in seen_ids:
                continue
            try:
                if hasattr(ec, "is_connected") and not ec.is_connected():
                    continue
                resolved_msg = await asyncio.wait_for(ec.get_messages(chat_ref, ids=msg_id), timeout=12.0)
                r_info = extract_telethon_download_info(resolved_msg)
                if r_info and r_info["file_size"] == file_size:
                    clients_map[idx_next] = ec
                    info_map[idx_next] = r_info
                    seen_ids.add(id(ec))
                    idx_next += 1
            except Exception:
                continue

    pool = TelethonMtprotoPool(clients_map)
    speed_tracker = SpeedMetricsTracker(file_size)
    progress_lock = asyncio.Lock()
    written_bytes = 0
    cdn_chunks = 0
    recovered_chunks = 0
    retry_count = 0
    cdn_info_map: Dict[int, Dict[str, Any]] = {}
    active_tasks: List[asyncio.Task] = []
    local_abort = asyncio.Event()

    async def _emit_state(name: str, detail: Optional[dict] = None):
        if state_callback:
            try:
                r = state_callback(name, detail or {})
                if asyncio.iscoroutine(r):
                    await r
            except Exception:
                pass

    async def _refresh_ref(idx: int) -> Dict[str, Any]:
        c = clients_map[idx]
        if chat_ref is not None and msg_id > 0:
            try:
                fresh = await asyncio.wait_for(c.get_messages(chat_ref, ids=msg_id), timeout=15.0)
                f_info = extract_telethon_download_info(fresh)
                if f_info:
                    info_map[idx] = f_info
                    return f_info
            except Exception as e:
                logger.debug("File ref refresh failed for session #%s: %r", idx, e)
        return info_map[idx]

    async def _cdn_pull(idx: int, c_info: Dict[str, Any], offset: int, limit: int) -> Optional[bytes]:
        nonlocal cdn_chunks
        cdn_dc = int(c_info["cdn_dc"])
        file_token = c_info["file_token"]
        enc_key = c_info["key"]
        enc_iv = c_info["iv"]
        origin_inv = await pool.get_session(idx, info_map[idx]["dc_id"])
        cdn_inv = await pool.get_cdn_session(idx, cdn_dc)

        for attempt in range(3):
            if _is_cancelled() or local_abort.is_set():
                raise asyncio.CancelledError("Download cancelled")
            try:
                res = await asyncio.wait_for(
                    cdn_inv.invoke(
                        functions.upload.GetCdnFileRequest(
                            file_token=file_token,
                            offset=offset,
                            limit=limit,
                        )
                    ),
                    timeout=rpc_timeout,
                )
                if isinstance(res, types.upload.CdnFile):
                    cdn_chunks += 1
                    return ctr256_decrypt(res.bytes, enc_key, enc_iv, offset)
                if isinstance(res, types.upload.CdnFileReuploadNeeded):
                    try:
                        await asyncio.wait_for(
                            origin_inv.invoke(
                                functions.upload.ReuploadCdnFileRequest(
                                    file_token=file_token,
                                    request_token=res.request_token,
                                )
                            ),
                            timeout=20.0,
                        )
                    except Exception:
                        pass
                    await _interruptible_sleep(1.0, cancel_checker, cancel_event)
                    continue
                return None
            except _FLOOD_ERRORS as fw:
                sec = max(1, int(getattr(fw, "seconds", 5) or 5))
                speed_tracker.pause_for_floodwait()
                await _emit_state("floodwait", {"seconds": sec})
                await _interruptible_sleep(sec + 1, cancel_checker, cancel_event)
                speed_tracker.resume_from_floodwait()
            except (asyncio.TimeoutError, TimeoutError, ConnectionError, OSError):
                if attempt < 2:
                    await pool.drop_cdn_session(idx, cdn_dc)
                    cdn_inv = await pool.get_cdn_session(idx, cdn_dc)
                    await _interruptible_sleep(1.0, cancel_checker, cancel_event)
            except Exception as e:
                if "TOKEN" in str(e).upper():
                    cdn_info_map.pop(idx, None)
                    return None
                if attempt >= 2:
                    return None
                await _interruptible_sleep(1.0, cancel_checker, cancel_event)
        return None

    async def _do_getfile(sess: _SenderInvoker, dc_id: int, location, offset: int, limit: int, attempt: int):
        try:
            res = await asyncio.wait_for(
                sess.invoke(
                    functions.upload.GetFileRequest(
                        location=location,
                        offset=offset,
                        limit=limit,
                        precise=True,
                        cdn_supported=True,
                    )
                ),
                timeout=rpc_timeout,
            )
            if isinstance(res, types.upload.File):
                return res.bytes, dc_id
            if isinstance(res, types.upload.FileCdnRedirect):
                return None, {
                    "cdn_dc": int(res.dc_id),
                    "file_token": res.file_token,
                    "key": res.encryption_key,
                    "iv": res.encryption_iv,
                }
            # Allow duck-typed mock responses that have .bytes
            if hasattr(res, "bytes") and isinstance(res.bytes, (bytes, bytearray)):
                return bytes(res.bytes), dc_id
            raise ValueError(f"Unexpected GetFile response type: {type(res).__name__}")
        except _FILE_MIGRATE_ERR as fm:
            new_dc = int(getattr(fm, "new_dc", 0) or getattr(fm, "value", 0) or 0)
            if new_dc > 0 and attempt < 3:
                return None, new_dc
            raise
        except _FILE_REF_ERRORS:
            if attempt < 3:
                return None, -1
            raise
        except (asyncio.TimeoutError, TimeoutError, ConnectionError, OSError):
            if attempt < 3:
                return None, -2
            raise
        except errors.RPCError as rpc_err:
            if "FILE_REFERENCE" in str(rpc_err).upper() and attempt < 3:
                return None, -1
            raise

    async def _pipeline_fetch(idx: int, start: int, end: int, fd: int) -> set:
        nonlocal written_bytes, retry_count
        f_info = info_map[idx]
        dc_id = int(f_info["dc_id"])
        loc = f_info["location"]
        sess = await pool.get_session(idx, dc_id)

        first_off = start - (start % chunk_size)
        first_trim = start - first_off
        last_byte = end - 1

        # Scale initial window sensibly for small ranges
        total_range_chunks = max(1, math.ceil((end - first_off) / chunk_size))
        window = max(1, min(init_window, total_range_chunks))
        eff_min_win = max(1, min(min_window, total_range_chunks))
        eff_max_win = max(eff_min_win, min(max_window, total_range_chunks))

        inflight = set()
        inflight_offsets: Dict[asyncio.Task, int] = {}
        cur = first_off
        ok_count = 0
        flood_count = 0
        pipe_timeouts = 0
        session_down = False
        failed_offsets = set()

        async def _write_chunk(roff: int, chunk: bytes):
            nonlocal written_bytes
            if roff == first_off and roff + chunk_size >= end:
                trimmed = chunk[first_trim : last_byte - roff + 1]
                write_off = start
            elif roff == first_off:
                trimmed = chunk[first_trim:]
                write_off = start
            elif roff + chunk_size > end:
                trimmed = chunk[: end - roff]
                write_off = roff
            else:
                trimmed = chunk
                write_off = roff

            if trimmed:
                await asyncio.to_thread(_pwrite_all_sync, fd, trimmed, write_off)
                async with progress_lock:
                    written_bytes = min(file_size, written_bytes + len(trimmed))
                    cur_b = written_bytes
                speed_tracker.update(cur_b)
                if progress_callback:
                    try:
                        r = progress_callback(cur_b, file_size)
                        if asyncio.iscoroutine(r):
                            await r
                    except Exception:
                        pass

        async def _fetch_one(off: int):
            nonlocal window, ok_count, flood_count, sess, dc_id, loc, pipe_timeouts, session_down, retry_count
            if session_down or _is_cancelled() or local_abort.is_set():
                return off, b""

            for attempt in range(4):
                if _is_cancelled() or local_abort.is_set():
                    raise asyncio.CancelledError("Download cancelled")
                try:
                    c_info = cdn_info_map.get(idx)
                    if c_info is not None:
                        c_data = await _cdn_pull(idx, c_info, off, chunk_size)
                        if c_data is not None:
                            pipe_timeouts = 0
                            return off, c_data

                    data_b, meta = await _do_getfile(sess, dc_id, loc, off, chunk_size, attempt)
                    if data_b is not None:
                        pipe_timeouts = 0
                        return off, data_b

                    if isinstance(meta, dict) and "cdn_dc" in meta:
                        cdn_info_map[idx] = meta
                        c_data = await _cdn_pull(idx, meta, off, chunk_size)
                        if c_data is not None:
                            pipe_timeouts = 0
                            return off, c_data
                        cdn_info_map.pop(idx, None)
                        retry_count += 1
                        await _interruptible_sleep(1.0, cancel_checker, cancel_event)
                        continue

                    if meta == -1:
                        retry_count += 1
                        refreshed = await _refresh_ref(idx)
                        loc = refreshed["location"]
                        await _interruptible_sleep(0.5, cancel_checker, cancel_event)
                        continue

                    if meta == -2:
                        retry_count += 1
                        pipe_timeouts += 1
                        window = max(eff_min_win, window - 1)
                        await pool.drop_session(idx, dc_id)
                        await _interruptible_sleep(min(2.5, 0.5 * (attempt + 1)), cancel_checker, cancel_event)
                        sess = await pool.get_session(idx, dc_id)
                        if pipe_timeouts >= 8:
                            session_down = True
                            return off, b""
                        continue

                    if isinstance(meta, int) and meta > 0:
                        dc_id = meta
                        info_map[idx]["dc_id"] = dc_id
                        sess = await pool.get_session(idx, dc_id)
                        await _interruptible_sleep(0.3, cancel_checker, cancel_event)
                        continue

                except _FLOOD_ERRORS as fw:
                    flood_count += 1
                    retry_count += 1
                    sec = max(1, int(getattr(fw, "seconds", 5) or 5))
                    if sec > 10 or flood_count >= 3:
                        window = max(eff_min_win, window - max(1, window // 4))
                        ok_count = 0
                        flood_count = 0
                    speed_tracker.pause_for_floodwait()
                    await _emit_state("floodwait", {"seconds": sec})
                    await _interruptible_sleep(sec + 1, cancel_checker, cancel_event)
                    speed_tracker.resume_from_floodwait()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    retry_count += 1
                    pipe_timeouts += 1
                    window = max(eff_min_win, window - 1)
                    logger.debug("FastDL chunk error at offset %s (attempt %s/4): %r", off, attempt + 1, exc)
                    try:
                        await pool.drop_session(idx, dc_id)
                        await _interruptible_sleep(min(2.5, 0.5 * (attempt + 1)), cancel_checker, cancel_event)
                        sess = await pool.get_session(idx, dc_id)
                    except Exception:
                        pass
                    if pipe_timeouts >= 8:
                        session_down = True
                        return off, b""

            return off, b""

        try:
            while cur <= last_byte or inflight:
                if _is_cancelled() or local_abort.is_set():
                    raise asyncio.CancelledError("Download cancelled")

                if session_down:
                    while inflight:
                        done_set, inflight = await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)
                        for f in done_set:
                            known_off = inflight_offsets.pop(f, None)
                            try:
                                roff, chunk = f.result()
                                if chunk:
                                    await _write_chunk(roff, chunk)
                                else:
                                    failed_offsets.add(roff)
                            except asyncio.CancelledError:
                                raise
                            except Exception:
                                if known_off is not None:
                                    failed_offsets.add(known_off)
                    c_off = cur
                    while c_off <= last_byte:
                        failed_offsets.add(c_off)
                        c_off += chunk_size
                    break

                while len(inflight) < window and cur <= last_byte:
                    if _is_cancelled() or local_abort.is_set():
                        raise asyncio.CancelledError("Download cancelled")
                    t = asyncio.create_task(_fetch_one(cur))
                    inflight_offsets[t] = cur
                    inflight.add(t)
                    cur += chunk_size

                if not inflight:
                    break

                done_set, inflight = await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)
                for f in done_set:
                    known_off = inflight_offsets.pop(f, None)
                    try:
                        roff, chunk = f.result()
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        if known_off is not None:
                            failed_offsets.add(known_off)
                        continue
                    if not chunk:
                        failed_offsets.add(roff)
                        continue
                    ok_count += 1
                    if ok_count >= window:
                        window = min(window + 2, eff_max_win)
                        ok_count = 0
                    await _write_chunk(roff, chunk)
        finally:
            for f in inflight:
                if not f.done():
                    f.cancel()
            if inflight:
                await asyncio.gather(*inflight, return_exceptions=True)
            inflight.clear()
            inflight_offsets.clear()

        return failed_offsets

    async def _part_worker(idx: int, start: int, end: int) -> set:
        fd = await asyncio.to_thread(os.open, target_path, os.O_WRONLY)
        try:
            return await _pipeline_fetch(idx, start, end, fd)
        finally:
            await asyncio.to_thread(os.close, fd)

    client_keys = list(clients_map.keys())
    n_clients = len(client_keys)
    n_parts = (
        min(n_clients, max(1, file_size // DL_MIN_MULTISESSION_PART))
        if file_size >= DL_MIN_MULTISESSION_PART
        else 1
    )
    part_size = file_size // n_parts
    ranges = [
        (i * part_size, file_size if i == n_parts - 1 else (i + 1) * part_size)
        for i in range(n_parts)
    ]
    assigns = [client_keys[i % n_clients] for i in range(n_parts)]

    succeeded = False
    try:
        # Pre-allocate exact file size on disk (zero RAM spike)
        fd_init = await asyncio.to_thread(os.open, target_path, os.O_WRONLY | os.O_CREAT, 0o644)
        try:
            await asyncio.to_thread(os.ftruncate, fd_init, file_size)
        finally:
            await asyncio.to_thread(os.close, fd_init)

        # Warm up DC sessions concurrently
        await asyncio.gather(
            *[pool.get_session(ci, info_map[ci]["dc_id"]) for ci in set(assigns)],
            return_exceptions=True,
        )

        for i, (s_off, e_off) in enumerate(ranges):
            active_tasks.append(asyncio.create_task(_part_worker(assigns[i], s_off, e_off)))

        results = await asyncio.gather(*active_tasks, return_exceptions=True)
        all_failed_offsets = set()
        bad_clients = set()

        for i, res in enumerate(results):
            if isinstance(res, asyncio.CancelledError):
                raise res
            if isinstance(res, BaseException):
                bad_clients.add(assigns[i])
                s_off, e_off = ranges[i]
                first_aligned = s_off - (s_off % chunk_size)
                all_failed_offsets.update(range(first_aligned, e_off, chunk_size))
            elif isinstance(res, set) and res:
                all_failed_offsets.update(res)
                bad_clients.add(assigns[i])

        # Up to `recovery_rounds` rounds of failed-chunk recovery using healthy sessions
        round_num = 0
        while all_failed_offsets and round_num < recovery_rounds:
            if _is_cancelled():
                raise asyncio.CancelledError("Download cancelled")
            round_num += 1
            recovered_before = len(all_failed_offsets)
            await _emit_state("retrying", {"attempt": round_num, "max_retries": recovery_rounds, "part": f"{recovered_before} chunks"})
            await _interruptible_sleep(min(2.0, 0.5 * round_num), cancel_checker, cancel_event)

            healthy = [k for k in client_keys if k not in bad_clients] or client_keys
            chosen_idx = healthy[(round_num - 1) % len(healthy)]
            await pool.drop_session(chosen_idx, info_map[chosen_idx]["dc_id"])
            await _refresh_ref(chosen_idx)

            sorted_offs = sorted(all_failed_offsets)
            groups = []
            g_start = sorted_offs[0]
            g_prev = sorted_offs[0]
            for off in sorted_offs[1:]:
                if off == g_prev + chunk_size:
                    g_prev = off
                else:
                    groups.append((g_start, min(g_prev + chunk_size, file_size)))
                    g_start = off
                    g_prev = off
            groups.append((g_start, min(g_prev + chunk_size, file_size)))

            still_failed = set()
            for gs, ge in groups:
                rem = await _part_worker(chosen_idx, gs, ge)
                if rem:
                    still_failed.update(rem)
            recovered_chunks += max(0, recovered_before - len(still_failed))
            all_failed_offsets = still_failed

        if all_failed_offsets:
            raise RuntimeError(f"Fast MTProto download: {len(all_failed_offsets)} chunk(s) failed after {recovery_rounds} recovery rounds")

        if _is_cancelled():
            raise asyncio.CancelledError("Download cancelled")

        # Final progress callback at 100%
        snap = speed_tracker.update(file_size)
        if progress_callback:
            try:
                r = progress_callback(file_size, file_size)
                if asyncio.iscoroutine(r):
                    await r
            except Exception:
                pass

        succeeded = True
        return target_path, {
            "engine": "fast_mtproto_getfile",
            "bytes": file_size,
            "duration_s": snap["active_elapsed_s"],
            "avg_bps": snap["avg_bps"],
            "peak_bps": snap["peak_bps"],
            "live_bps": snap["live_bps"],
            "eta_s": 0.0,
            "recovered_chunks": recovered_chunks,
            "cdn_chunks": cdn_chunks,
            "retries": retry_count,
            "sessions": n_parts,
        }
    except asyncio.CancelledError:
        local_abort.set()
        raise
    except Exception as exc:
        local_abort.set()
        if _is_cancelled():
            raise asyncio.CancelledError("Download cancelled")
        if fallback_fn is not None:
            logger.warning("Fast MTProto download fallback (%s): %s", type(exc).__name__, str(exc)[:180])
            # Clean failed partial file before fallback
            try:
                if os.path.exists(target_path):
                    os.remove(target_path)
                os.rmdir(workdir)
            except Exception:
                pass
            path = await fallback_fn(primary_client, message, progress_callback=progress_callback)
            sz = os.path.getsize(path) if (path and os.path.isfile(path)) else 0
            return path, {
                "engine": "fallback",
                "bytes": sz,
                "duration_s": max(0.001, time.monotonic() - speed_tracker.started_at),
                "avg_bps": 0.0,
                "peak_bps": 0.0,
                "recovered_chunks": recovered_chunks,
                "cdn_chunks": cdn_chunks,
                "retries": retry_count,
                "sessions": 1,
                "fallback_reason": f"{type(exc).__name__}: {str(exc)[:140]}",
            }
        raise
    finally:
        local_abort.set()
        for t in active_tasks:
            if not t.done():
                t.cancel()
        if active_tasks:
            await asyncio.gather(*active_tasks, return_exceptions=True)
        await pool.stop()
        if not succeeded:
            try:
                if os.path.exists(target_path):
                    os.remove(target_path)
                if os.path.isdir(workdir):
                    os.rmdir(workdir)
            except Exception:
                pass


# =============================================================================
#  OPTIMIZED MTProto PARALLEL UPLOADER (ADAPTIVE WORKERS + STREAMING PREAD)
# =============================================================================
def select_adaptive_upload_workers(file_size: int, total_parts: int, max_workers: int = UL_MAX_WORKERS) -> int:
    cap = max(1, min(int(max_workers or UL_MAX_WORKERS), 16))
    if file_size <= UL_PART_SIZE:
        chosen = 1
    elif file_size < 2 * 1024 * 1024:
        chosen = min(cap, 2)
    elif file_size < 10 * 1024 * 1024:
        chosen = min(cap, 4)
    elif file_size < 50 * 1024 * 1024:
        chosen = min(cap, 6)
    elif file_size < 250 * 1024 * 1024:
        chosen = min(cap, 8)
    else:
        chosen = cap
    return max(1, min(chosen, max(1, int(total_parts))))


async def fast_mtproto_upload(
    base_client,
    path: str,
    *,
    sessions: Optional[Sequence[Any]] = None,
    progress_callback: Optional[Callable] = None,
    state_callback: Optional[Callable] = None,
    cancel_checker: Optional[Callable[[], bool]] = None,
    cancel_event: Optional[asyncio.Event] = None,
    worker_count: Optional[int] = None,
    part_size: int = UL_PART_SIZE,
    rpc_timeout: float = UL_RPC_TIMEOUT,
    max_retries: int = UL_MAX_RETRIES,
) -> Tuple[Any, Dict[str, Any]]:
    """Optimized Telethon MTProto parallel file uploader:
    - Streams 512 KB chunks via `os.pread` in executor with bounded RAM queue
    - Uses `SaveBigFilePartRequest` (> 10 MB) or `SaveFilePartRequest` + MD5 (<= 10 MB)
    - Hard per-part RPC timeout + exponential backoff retry + FloodWait handling
    - Accurate live speed, average speed (excluding FloodWait), and ETA
    - Instant cancellation without triggering fallback
    """
    def _is_cancelled() -> bool:
        return bool(
            (cancel_checker and cancel_checker())
            or (cancel_event is not None and cancel_event.is_set())
        )

    if _is_cancelled():
        raise asyncio.CancelledError("Upload cancelled before start")

    if not path or not os.path.isfile(path):
        raise FileNotFoundError(f"Upload file not found: {path}")

    file_size = os.path.getsize(path)
    file_name = os.path.basename(path)
    if file_size <= 0:
        raise ValueError("Cannot upload 0-byte file")

    total_parts = math.ceil(file_size / part_size)
    is_big = file_size > 10 * 1024 * 1024
    file_id = tl_helpers.generate_random_long()

    active_sessions = [s for s in (sessions or [base_client]) if s is not None] or [base_client]
    num_workers = select_adaptive_upload_workers(
        file_size, total_parts, max_workers=worker_count or UL_MAX_WORKERS
    )
    queue: asyncio.Queue = asyncio.Queue(maxsize=max(4, num_workers * 2))

    speed_tracker = SpeedMetricsTracker(file_size)
    stats_lock = asyncio.Lock()
    abort_event = asyncio.Event()
    progress_event = asyncio.Event()
    completed_parts = set()
    uploaded_bytes = 0
    retry_count = 0
    floodwait_count = 0
    worker_errors: List[Tuple[int, int, BaseException]] = []
    upload_done = False

    async def _emit_state(name: str, detail: Optional[dict] = None):
        if state_callback:
            try:
                r = state_callback(name, detail or {})
                if asyncio.iscoroutine(r):
                    await r
            except Exception:
                pass

    await _emit_state(
        "uploading",
        {
            "workers": num_workers,
            "sessions": len(active_sessions),
            "file_size": file_size,
            "file_name": file_name,
            "total_parts": total_parts,
        },
    )

    async def _progress_reporter():
        if not progress_callback:
            return
        last_reported = -1
        while not upload_done:
            try:
                await asyncio.wait_for(progress_event.wait(), timeout=0.4)
            except asyncio.TimeoutError:
                pass
            progress_event.clear()
            if upload_done:
                break
            async with stats_lock:
                cur_b = min(uploaded_bytes, file_size)
            if cur_b != last_reported:
                last_reported = cur_b
                speed_tracker.update(cur_b)
                try:
                    r = progress_callback(cur_b, file_size)
                    if asyncio.iscoroutine(r):
                        await r
                except Exception:
                    pass

    async def _worker(idx: int, sess_client):
        nonlocal uploaded_bytes, retry_count, floodwait_count
        while True:
            item = await queue.get()
            if item is None:
                queue.task_done()
                break
            part_idx, chunk = item
            try:
                if abort_event.is_set() or _is_cancelled():
                    abort_event.set()
                    raise asyncio.CancelledError("Upload cancelled")

                attempt = 0
                fw_attempts = 0
                while True:
                    if abort_event.is_set() or _is_cancelled():
                        abort_event.set()
                        raise asyncio.CancelledError("Upload cancelled")
                    try:
                        if is_big:
                            req = functions.upload.SaveBigFilePartRequest(
                                file_id=file_id,
                                file_part=part_idx,
                                file_total_parts=total_parts,
                                bytes=chunk,
                            )
                        else:
                            req = functions.upload.SaveFilePartRequest(
                                file_id=file_id,
                                file_part=part_idx,
                                bytes=chunk,
                            )
                        ok = await asyncio.wait_for(sess_client(req), timeout=rpc_timeout)
                        if ok is False:
                            raise RuntimeError(f"Telegram rejected upload part {part_idx}")
                        break
                    except _FLOOD_ERRORS as fw:
                        sec = max(1, int(getattr(fw, "seconds", 1) or 1))
                        fw_attempts += 1
                        async with stats_lock:
                            floodwait_count += 1
                            retry_count += 1
                        speed_tracker.pause_for_floodwait()
                        await _emit_state("floodwait", {"seconds": sec, "part": part_idx})
                        if fw_attempts > 8:
                            async with stats_lock:
                                worker_errors.append((idx, part_idx, fw))
                            abort_event.set()
                            raise
                        await _interruptible_sleep(sec + 1, cancel_checker, cancel_event)
                        speed_tracker.resume_from_floodwait()
                        await _emit_state("uploading", {"workers": num_workers, "sessions": len(active_sessions)})
                    except asyncio.CancelledError:
                        abort_event.set()
                        raise
                    except Exception as exc:
                        attempt += 1
                        async with stats_lock:
                            retry_count += 1
                        if attempt >= max_retries:
                            async with stats_lock:
                                worker_errors.append((idx, part_idx, exc))
                            abort_event.set()
                            raise
                        await _emit_state(
                            "retrying",
                            {"attempt": attempt, "max_retries": max_retries, "part": part_idx},
                        )
                        backoff = min(6.0, 0.35 * (2 ** (attempt - 1)))
                        await _interruptible_sleep(backoff, cancel_checker, cancel_event)

                async with stats_lock:
                    if part_idx not in completed_parts:
                        completed_parts.add(part_idx)
                        uploaded_bytes += len(chunk)
                progress_event.set()
            except asyncio.CancelledError:
                abort_event.set()
                raise
            except Exception as exc:
                async with stats_lock:
                    if not any(p == part_idx for _, p, _ in worker_errors):
                        worker_errors.append((idx, part_idx, exc))
                abort_event.set()
            finally:
                queue.task_done()

    reporter_task = asyncio.create_task(_progress_reporter())
    worker_tasks = [
        asyncio.create_task(_worker(i, active_sessions[i % len(active_sessions)]))
        for i in range(num_workers)
    ]

    md5_hasher = hashlib.md5() if not is_big else None
    fd = None
    fallback_fh = None
    fh_lock = threading.Lock()

    async def _shutdown(cancel_now: bool = False):
        nonlocal upload_done
        upload_done = True
        progress_event.set()
        if cancel_now:
            abort_event.set()
            for wt in worker_tasks:
                if not wt.done():
                    wt.cancel()
            if not reporter_task.done():
                reporter_task.cancel()
        else:
            for _ in worker_tasks:
                try:
                    await asyncio.wait_for(queue.put(None), timeout=2.0)
                except Exception:
                    break
        await asyncio.gather(*worker_tasks, reporter_task, return_exceptions=True)

    try:
        if hasattr(os, "pread"):
            fd = os.open(path, os.O_RDONLY)
        else:
            fallback_fh = open(path, "rb")

        for part_i in range(total_parts):
            if abort_event.is_set() or worker_errors:
                break
            if _is_cancelled():
                abort_event.set()
                raise asyncio.CancelledError("Upload cancelled")

            off = part_i * part_size
            chunk = await asyncio.to_thread(_pread_chunk_sync, fd, off, part_size, fallback_fh, fh_lock)
            if not chunk:
                break
            if md5_hasher is not None:
                md5_hasher.update(chunk)

            while not abort_event.is_set():
                if _is_cancelled():
                    abort_event.set()
                    raise asyncio.CancelledError("Upload cancelled")
                try:
                    await asyncio.wait_for(queue.put((part_i, chunk)), timeout=0.4)
                    break
                except asyncio.TimeoutError:
                    continue

        if abort_event.is_set():
            await _shutdown(cancel_now=True)
        else:
            await _shutdown(cancel_now=False)

        if _is_cancelled():
            raise asyncio.CancelledError("Upload cancelled")

        if worker_errors:
            idx_f, part_f, exc_f = worker_errors[0]
            if isinstance(exc_f, asyncio.CancelledError):
                raise exc_f
            raise RuntimeError(f"Upload worker #{idx_f} failed at part {part_f}: {type(exc_f).__name__}: {exc_f}")

        if len(completed_parts) != total_parts:
            raise RuntimeError(f"Incomplete MTProto upload: {len(completed_parts)}/{total_parts} parts")

        if is_big:
            input_file = types.InputFileBig(id=file_id, parts=total_parts, name=file_name)
        else:
            input_file = types.InputFile(
                id=file_id,
                parts=total_parts,
                name=file_name,
                md5_checksum=md5_hasher.hexdigest(),
            )

        snap = speed_tracker.update(file_size)
        if progress_callback:
            try:
                r = progress_callback(file_size, file_size)
                if asyncio.iscoroutine(r):
                    await r
            except Exception:
                pass

        return input_file, {
            "engine": "fast_mtproto_upload",
            "bytes": file_size,
            "duration_s": snap["active_elapsed_s"],
            "avg_bps": snap["avg_bps"],
            "peak_bps": snap["peak_bps"],
            "live_bps": snap["live_bps"],
            "eta_s": 0.0,
            "retries": retry_count,
            "floodwaits": floodwait_count,
            "workers": num_workers,
            "sessions": len(active_sessions),
            "total_parts": total_parts,
            "is_big": is_big,
        }
    except asyncio.CancelledError:
        await _shutdown(cancel_now=True)
        await _emit_state("cancelled", {"file_name": file_name})
        raise
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except Exception:
                pass
        if fallback_fh is not None:
            try:
                fallback_fh.close()
            except Exception:
                pass
