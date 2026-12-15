#!/usr/bin/env python3
"""
PRIME SRC v8.1 — Automatic File Splitting (> 1.9 GB)

Rules:
- Files <= 1.9 GB follow the existing upload process completely unchanged.
- Files > 1.9 GB are automatically split into TWO parts (Part 1 & Part 2):
  * Preserves original filename with `[Part 1]` / `[Part 2]` identification
  * Preserves captions (with `Part 1 / 2` and `Part 2 / 2` tags) and thumbnails
  * Uses lossless ffmpeg stream-copy split for videos when possible, with
    guaranteed streaming 4 MB buffered binary 2-way split fallback (zero RAM spike)
  * Uploads both parts independently with safe per-part retry & FloodWait handling
  * Verifies both parts succeeded before deleting temporary files
  * Cleans temporary split files safely on completion, failure, or cancellation
"""

import asyncio
import logging
import os
import shutil
import tempfile
from typing import Any, Callable, Dict, List, Optional, Tuple

from telethon import errors, types

logger = logging.getLogger("prime_file_splitter")

# 1.9 GiB = 2,040,109,465 bytes (overridable via PG_SPLIT_THRESHOLD_BYTES for testing)
DEFAULT_SPLIT_THRESHOLD_BYTES = int(1.9 * 1024 * 1024 * 1024)
STREAM_COPY_CHUNK = 4 * 1024 * 1024  # 4 MB streaming I/O buffer (low RAM)
TELEGRAM_CAPTION_LIMIT = 1024


def get_split_threshold_bytes() -> int:
    raw = os.getenv("PG_SPLIT_THRESHOLD_BYTES", "").strip()
    if raw:
        try:
            val = int(raw)
            if val > 0:
                return val
        except ValueError:
            pass
    return DEFAULT_SPLIT_THRESHOLD_BYTES


def needs_split(file_size: int, threshold: Optional[int] = None) -> bool:
    limit = int(threshold) if (threshold is not None and threshold > 0) else get_split_threshold_bytes()
    return int(file_size or 0) > limit


def build_part_filename(original_name: str, part_num: int, total_parts: int = 2) -> str:
    """Preserve original filename and add clear Part 1 / Part 2 identification."""
    base_name = os.path.basename(original_name or "file.bin")
    stem, ext = os.path.splitext(base_name)
    tag = f" [Part {part_num}]"
    # Keep total UTF-8 filename length <= 240 bytes for filesystem & Telegram safety
    max_stem_bytes = max(16, 240 - len(tag.encode("utf-8")) - len(ext.encode("utf-8")))
    while len(stem.encode("utf-8")) > max_stem_bytes and len(stem) > 1:
        stem = stem[:-1]
    return f"{stem}{tag}{ext}"


def build_part_caption(
    caption: str,
    formatting_entities: Optional[list],
    part_num: int,
    total_parts: int = 2,
) -> Tuple[str, Optional[list]]:
    """Append `Part X / 2` tag to caption while preserving entities and <= 1024 char limit."""
    suffix = f"📦 Part {part_num} / {total_parts}"
    cap = caption or ""
    if not cap.strip():
        return suffix, None

    joiner = "\n\n"
    full_suffix = joiner + suffix
    if len(cap) + len(full_suffix) <= TELEGRAM_CAPTION_LIMIT:
        return cap + full_suffix, formatting_entities

    # Trim caption safely so suffix fits; drop entities if truncation cuts across them
    keep_len = max(0, TELEGRAM_CAPTION_LIMIT - len(full_suffix) - 1)
    trimmed = cap[:keep_len].rstrip() + "…"
    safe_ents = None
    if formatting_entities:
        safe_ents = [
            ent for ent in formatting_entities
            if (getattr(ent, "offset", 0) + getattr(ent, "length", 0)) <= len(trimmed)
        ] or None
    return trimmed + full_suffix, safe_ents


def _binary_split_two_sync(
    src_path: str,
    part1_path: str,
    part2_path: str,
    cancel_checker: Optional[Callable[[], bool]] = None,
) -> Tuple[int, int]:
    """Stream-split `src_path` into 2 files using a fixed 4 MB buffer (constant RAM)."""
    total_size = os.path.getsize(src_path)
    half_size = total_size // 2
    part1_written = 0
    part2_written = 0

    with open(src_path, "rb") as src_f:
        with open(part1_path, "wb") as p1_f:
            remaining = half_size
            while remaining > 0:
                if cancel_checker and cancel_checker():
                    raise asyncio.CancelledError("File split cancelled")
                buf = src_f.read(min(STREAM_COPY_CHUNK, remaining))
                if not buf:
                    break
                p1_f.write(buf)
                part1_written += len(buf)
                remaining -= len(buf)

        with open(part2_path, "wb") as p2_f:
            while True:
                if cancel_checker and cancel_checker():
                    raise asyncio.CancelledError("File split cancelled")
                buf = src_f.read(STREAM_COPY_CHUNK)
                if not buf:
                    break
                p2_f.write(buf)
                part2_written += len(buf)

    return part1_written, part2_written


async def _probe_video_duration(video_path: str) -> float:
    if not shutil.which("ffprobe"):
        return 0.0
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe",
            "-v", "error",
            "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1",
            video_path,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=15.0)
        if proc.returncode == 0 and out:
            return max(0.0, float(out.decode("utf-8", "ignore").strip()))
    except Exception:
        pass
    return 0.0


async def _try_ffmpeg_video_split_two(
    src_path: str,
    part1_path: str,
    part2_path: str,
    max_part_bytes: int,
    cancel_checker: Optional[Callable[[], bool]] = None,
) -> Optional[Tuple[int, int]]:
    """Attempt lossless ffmpeg midpoint split into 2 playable video parts."""
    if not shutil.which("ffmpeg"):
        return None
    duration = await _probe_video_duration(src_path)
    if duration < 4.0:
        return None
    mid = duration / 2.0

    cmds = [
        [
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
            "-i", src_path, "-t", f"{mid:.3f}", "-c", "copy", "-movflags", "+faststart", part1_path,
        ],
        [
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
            "-ss", f"{mid:.3f}", "-i", src_path, "-c", "copy", "-movflags", "+faststart", part2_path,
        ],
    ]
    for cmd in cmds:
        if cancel_checker and cancel_checker():
            raise asyncio.CancelledError("Video split cancelled")
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            while proc.returncode is None:
                if cancel_checker and cancel_checker():
                    proc.kill()
                    await proc.wait()
                    raise asyncio.CancelledError("Video split cancelled")
                try:
                    await asyncio.wait_for(proc.wait(), timeout=0.5)
                except asyncio.TimeoutError:
                    continue
        except BaseException:
            if proc.returncode is None:
                try:
                    proc.kill()
                except Exception:
                    pass
            raise
        if proc.returncode != 0:
            return None

    if not (os.path.isfile(part1_path) and os.path.isfile(part2_path)):
        return None
    s1 = os.path.getsize(part1_path)
    s2 = os.path.getsize(part2_path)
    if s1 <= 0 or s2 <= 0 or s1 > max_part_bytes or s2 > max_part_bytes:
        return None
    return s1, s2


async def split_file_into_two(
    path: str,
    *,
    is_video: bool = False,
    workdir: Optional[str] = None,
    cancel_checker: Optional[Callable[[], bool]] = None,
    prefer_ffmpeg: bool = True,
    max_part_bytes: int = int(1.95 * 1024 * 1024 * 1024),
) -> Tuple[List[Dict[str, Any]], str]:
    """Split `path` into exactly 2 parts inside an isolated temporary directory.

    Returns `(parts_list, split_dir)` where `parts_list` has 2 dicts:
    `{path, file_name, part_num, total_parts, size, split_mode}`.
    """
    if not path or not os.path.isfile(path):
        raise FileNotFoundError(f"File not found for splitting: {path}")

    orig_size = os.path.getsize(path)
    if orig_size < 2:
        raise ValueError(f"File too small to split: {orig_size} bytes")

    parent = workdir or os.path.dirname(os.path.abspath(path))
    split_dir = tempfile.mkdtemp(prefix="pgsplit_", dir=parent)

    orig_name = os.path.basename(path)
    p1_name = build_part_filename(orig_name, 1, 2)
    p2_name = build_part_filename(orig_name, 2, 2)
    p1_path = os.path.join(split_dir, p1_name)
    p2_path = os.path.join(split_dir, p2_name)

    try:
        split_mode = "binary"
        sizes = None
        if is_video and prefer_ffmpeg:
            sizes = await _try_ffmpeg_video_split_two(
                path, p1_path, p2_path, max_part_bytes=max_part_bytes, cancel_checker=cancel_checker
            )
            if sizes is not None:
                split_mode = "ffmpeg"
            else:
                for p in (p1_path, p2_path):
                    if os.path.exists(p):
                        os.remove(p)

        if sizes is None:
            sizes = await asyncio.to_thread(_binary_split_two_sync, path, p1_path, p2_path, cancel_checker)
            split_mode = "binary"

        s1, s2 = sizes
        parts = [
            {
                "path": p1_path,
                "file_name": p1_name,
                "part_num": 1,
                "total_parts": 2,
                "size": s1,
                "split_mode": split_mode,
            },
            {
                "path": p2_path,
                "file_name": p2_name,
                "part_num": 2,
                "total_parts": 2,
                "size": s2,
                "split_mode": split_mode,
            },
        ]
        if not verify_split_parts(parts, orig_size):
            raise RuntimeError("Split part verification failed")
        return parts, split_dir
    except BaseException:
        shutil.rmtree(split_dir, ignore_errors=True)
        raise


def verify_split_parts(parts: List[Dict[str, Any]], original_size: int) -> bool:
    """Verify both split parts exist, are non-empty, and match original size for binary splits."""
    if len(parts) != 2:
        return False
    total = 0
    all_binary = True
    for p in parts:
        fpath = p.get("path")
        if not fpath or not os.path.isfile(fpath):
            return False
        actual = os.path.getsize(fpath)
        if actual <= 0 or actual != int(p.get("size", -1)):
            return False
        total += actual
        if p.get("split_mode") != "binary":
            all_binary = False
    if all_binary and total != int(original_size):
        return False
    return True


def _update_attributes_filename(attributes: Optional[list], new_file_name: str) -> list:
    out = [
        a for a in (attributes or [])
        if not isinstance(a, types.DocumentAttributeFilename)
    ]
    out.append(types.DocumentAttributeFilename(file_name=new_file_name))
    return out


async def upload_with_auto_split(
    *,
    path: str,
    single_upload_fn: Callable,
    caption: str = "",
    formatting_entities: Optional[list] = None,
    attributes: Optional[list] = None,
    thumb: Optional[str] = None,
    is_video: bool = False,
    tracker: Any = None,
    cancel_checker: Optional[Callable[[], bool]] = None,
    metadata_extractor: Optional[Callable] = None,
    threshold_bytes: Optional[int] = None,
    max_part_retries: int = 3,
    prefer_ffmpeg: bool = True,
) -> Tuple[List[Any], Dict[str, Any]]:
    """Upload a file, automatically splitting into 2 parts ONLY if size > 1.9 GB.

    - Files <= threshold: calls `single_upload_fn(path=..., caption=..., formatting_entities=...,
      attributes=..., thumb=..., is_video=..., part_num=None)` directly (existing workflow unchanged).
    - Files > threshold: splits into Part 1 & Part 2, uploads each independently with retries,
      verifies BOTH parts succeeded before deleting temporary split files, and cleans up safely.
    """
    file_size = os.path.getsize(path) if (path and os.path.isfile(path)) else 0
    if not needs_split(file_size, threshold=threshold_bytes):
        sent = await single_upload_fn(
            path=path,
            caption=caption,
            formatting_entities=formatting_entities,
            attributes=attributes,
            thumb=thumb,
            is_video=is_video,
            part_num=None,
            total_parts=1,
        )
        sent_list = sent if isinstance(sent, list) else ([sent] if sent is not None else [])
        return sent_list, {"was_split": False, "parts_uploaded": len(sent_list), "total_bytes": file_size}

    if tracker is not None and hasattr(tracker, "set_phase"):
        try:
            await tracker.set_phase("Splitting (>1.9 GB)", file_size=file_size)
        except Exception:
            pass

    parts, split_dir = await split_file_into_two(
        path,
        is_video=is_video,
        cancel_checker=cancel_checker,
        prefer_ffmpeg=prefer_ffmpeg,
    )
    sent_messages: List[Any] = []
    verified_both = False
    try:
        for part in parts:
            if cancel_checker and cancel_checker():
                raise asyncio.CancelledError("Split upload cancelled")

            p_path = part["path"]
            p_num = part["part_num"]
            p_name = part["file_name"]
            p_size = part["size"]
            p_is_video = bool(is_video and part["split_mode"] == "ffmpeg")

            p_cap, p_ents = build_part_caption(caption, formatting_entities, p_num, 2)
            p_attrs = _update_attributes_filename(attributes, p_name)

            if p_is_video and metadata_extractor is not None:
                try:
                    meta = await metadata_extractor(p_path)
                    if meta:
                        p_attrs = [
                            a for a in p_attrs
                            if not isinstance(a, types.DocumentAttributeVideo)
                        ]
                        p_attrs.insert(
                            0,
                            types.DocumentAttributeVideo(
                                duration=max(1, int(meta.get("duration") or 1)),
                                w=int(meta.get("w") or 1280),
                                h=int(meta.get("h") or 720),
                                supports_streaming=True,
                            ),
                        )
                except Exception:
                    pass

            if tracker is not None:
                tracker.current_file = p_name
                if hasattr(tracker, "set_phase"):
                    try:
                        await tracker.set_phase(f"Uploading Part {p_num}/2", file_size=p_size)
                    except Exception:
                        pass

            part_sent = None
            last_err = None
            for attempt in range(1, max_part_retries + 1):
                if cancel_checker and cancel_checker():
                    raise asyncio.CancelledError("Split upload cancelled")
                try:
                    part_sent = await single_upload_fn(
                        path=p_path,
                        caption=p_cap,
                        formatting_entities=p_ents,
                        attributes=p_attrs,
                        thumb=thumb,
                        is_video=p_is_video,
                        part_num=p_num,
                        total_parts=2,
                    )
                    if isinstance(part_sent, list):
                        part_sent = part_sent[0] if part_sent else None
                    if part_sent is None:
                        raise RuntimeError(f"Part {p_num}/2 upload returned empty message")
                    break
                except asyncio.CancelledError:
                    raise
                except errors.FloodWaitError as fw:
                    sec = max(1, int(getattr(fw, "seconds", 1) or 1))
                    await asyncio.sleep(sec + 1)
                    last_err = fw
                except Exception as exc:
                    last_err = exc
                    if attempt < max_part_retries:
                        await asyncio.sleep(min(4.0, 1.0 * attempt))

            if part_sent is None:
                raise RuntimeError(f"Part {p_num}/2 failed after {max_part_retries} attempts: {last_err}")

            sent_messages.append(part_sent)

        # Verify both parts uploaded successfully before deleting temp files
        verified_both = len(sent_messages) == 2 and all(m is not None for m in sent_messages)
        if not verified_both:
            raise RuntimeError(f"Expected 2 verified uploaded parts, got {len(sent_messages)}")

        return sent_messages, {
            "was_split": True,
            "parts_uploaded": 2,
            "verified": True,
            "split_mode": parts[0]["split_mode"],
            "part_sizes": [p["size"] for p in parts],
            "part_names": [p["file_name"] for p in parts],
            "total_bytes": sum(p["size"] for p in parts),
        }
    finally:
        # Clean temporary split files after verified completion OR on cancel/failure
        shutil.rmtree(split_dir, ignore_errors=True)
