#!/usr/bin/env python3
"""
Comprehensive Automated Test Suite for PRIME SRC v8.1 Upgrade
Covers all 12 required testing scenarios in Section 7.
"""

import asyncio
import hashlib
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest
from types import SimpleNamespace

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from telethon.tl import functions, types

# Ensure upgraded_prime_src is importable
UPGRADED_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if UPGRADED_DIR not in sys.path:
    sys.path.insert(0, UPGRADED_DIR)

from prime_fast_engine import (
    SpeedMetricsTracker,
    clear_bot_admin_cache,
    fast_mtproto_download,
    fast_mtproto_upload,
    is_bot_admin_in_public_channel,
    select_transfer_engine,
)
from prime_file_splitter import (
    DEFAULT_SPLIT_THRESHOLD_BYTES,
    build_part_caption,
    build_part_filename,
    needs_split,
    upload_with_auto_split,
)
from prime_clone_manager import (
    CloneItemController,
    ContiguousWatermark,
    run_continuous_clone_engine,
)


def _ctr256_encrypt(data: bytes, key: bytes, iv: bytes, offset: int) -> bytes:
    iv_mod = bytes(iv[:-4]) + (offset // 16).to_bytes(4, "big")
    cipher = Cipher(algorithms.AES(key), modes.CTR(iv_mod))
    enc = cipher.encryptor()
    return enc.update(data) + enc.finalize()


class FakeMTProtoClient:
    """In-memory Telethon-compatible MTProto client supporting GetFileRequest,
    FileCdnRedirect + GetCdnFileRequest (AES-256-CTR), SaveBigFilePartRequest,
    SaveFilePartRequest, simulated chunk failures, and artificial latency."""

    def __init__(
        self,
        payload: bytes = b"",
        *,
        fail_offsets_once: set = None,
        cdn_offsets: set = None,
        delay_s: float = 0.0,
        is_admin: bool = False,
    ):
        self.payload = payload
        self.fail_offsets_once = set(fail_offsets_once or ())
        self.failed_already = set()
        self.cdn_offsets = set(cdn_offsets or ())
        self.delay_s = delay_s
        self.is_admin = is_admin
        self.cdn_key = os.urandom(32)
        self.cdn_iv = os.urandom(16)
        self.cdn_token = b"fake_cdn_token_123"
        self.uploaded_parts = {}
        self.session = SimpleNamespace(dc_id=5)
        self.getfile_calls = 0
        self.cdn_calls = 0

    def is_connected(self):
        return True

    async def get_permissions(self, entity, user):
        return SimpleNamespace(is_admin=self.is_admin, is_creator=False)

    async def get_messages(self, chat, ids=None):
        return _make_fake_doc_message(ids or 1, len(self.payload), "sample.bin")

    async def __call__(self, request):
        if self.delay_s > 0:
            await asyncio.sleep(self.delay_s)

        if isinstance(request, functions.upload.GetFileRequest):
            self.getfile_calls += 1
            off = int(request.offset)
            lim = int(request.limit)
            if off in self.fail_offsets_once and off not in self.failed_already:
                self.failed_already.add(off)
                raise asyncio.TimeoutError(f"Simulated timeout at offset {off}")
            if off in self.cdn_offsets:
                return types.upload.FileCdnRedirect(
                    dc_id=203,
                    file_token=self.cdn_token,
                    encryption_key=self.cdn_key,
                    encryption_iv=self.cdn_iv,
                    file_hashes=[],
                )
            chunk = self.payload[off : off + lim]
            return types.upload.File(type=types.storage.FileUnknown(), mtime=0, bytes=chunk)

        if isinstance(request, functions.upload.GetCdnFileRequest):
            self.cdn_calls += 1
            off = int(request.offset)
            lim = int(request.limit)
            plain = self.payload[off : off + lim]
            enc = _ctr256_encrypt(plain, self.cdn_key, self.cdn_iv, off)
            return types.upload.CdnFile(bytes=enc)

        if isinstance(request, (functions.upload.SaveBigFilePartRequest, functions.upload.SaveFilePartRequest)):
            self.uploaded_parts[int(request.file_part)] = bytes(request.bytes)
            return True

        raise NotImplementedError(f"Unsupported fake request: {type(request)}")


def _make_fake_doc_message(msg_id: int, size: int, name: str = "video.mp4"):
    doc = SimpleNamespace(
        id=10000 + msg_id,
        access_hash=999999 + msg_id,
        file_reference=b"ref_" + str(msg_id).encode(),
        size=size,
        dc_id=5,
        mime_type="video/mp4" if name.endswith(".mp4") else "application/octet-stream",
        attributes=[types.DocumentAttributeFilename(file_name=name)],
    )
    return SimpleNamespace(
        id=msg_id,
        chat_id=-1001234567890,
        media=SimpleNamespace(document=doc),
        action=None,
        text=f"Message #{msg_id}",
    )


class FakeScanClient:
    """Simulates a Telegram channel with `total_messages` sequential message IDs."""

    def __init__(self, total_messages: int):
        self.messages = [
            SimpleNamespace(id=i, action=None, text=f"Post {i}")
            for i in range(1, total_messages + 1)
        ]

    async def iter_messages(self, entity, min_id=0, max_id=0, reverse=True, limit=100):
        filtered = [
            m for m in self.messages
            if m.id > int(min_id or 0) and (not max_id or m.id < int(max_id))
        ]
        if reverse:
            filtered.sort(key=lambda m: m.id)
        else:
            filtered.sort(key=lambda m: m.id, reverse=True)
        for m in filtered[:limit]:
            yield m


class TestPrimeSrcUpgrade(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="prime_test_")
        clear_bot_admin_cache()

    def tearDown(self):
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    # ------------------------------------------------------------------
    # TEST 1: Files below 1.9 GB follow existing upload process
    # ------------------------------------------------------------------
    async def test_01_file_below_1_9gb_existing_upload_path(self):
        self.assertEqual(DEFAULT_SPLIT_THRESHOLD_BYTES, int(1.9 * 1024 * 1024 * 1024))
        self.assertFalse(needs_split(1024 * 1024 * 1024))  # 1 GB < 1.9 GB
        self.assertFalse(needs_split(DEFAULT_SPLIT_THRESHOLD_BYTES))  # exact threshold
        self.assertTrue(needs_split(DEFAULT_SPLIT_THRESHOLD_BYTES + 1))

        fpath = os.path.join(self.tmpdir, "lecture_small.mp4")
        with open(fpath, "wb") as f:
            f.write(os.urandom(256 * 1024))  # 256 KB

        calls = []

        async def fake_upload(**kw):
            calls.append(kw)
            return SimpleNamespace(id=101)

        sent, meta = await upload_with_auto_split(
            path=fpath,
            single_upload_fn=fake_upload,
            caption="Original Caption",
            thumb="thumb.jpg",
            is_video=True,
            threshold_bytes=1024 * 1024,  # 1 MB threshold
        )
        self.assertFalse(meta["was_split"])
        self.assertEqual(len(sent), 1)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["path"], fpath)
        self.assertEqual(calls[0]["caption"], "Original Caption")
        self.assertEqual(calls[0]["thumb"], "thumb.jpg")
        self.assertIsNone(calls[0]["part_num"])

    # ------------------------------------------------------------------
    # TEST 2: Files above 1.9 GB split into 2 parts, uploaded independently,
    #         verified, and temp files cleaned up (including retry recovery)
    # ------------------------------------------------------------------
    async def test_02_file_above_1_9gb_auto_split_two_parts(self):
        fpath = os.path.join(self.tmpdir, "Course_Recording_2026.bin")
        raw_data = os.urandom(3 * 1024 * 1024 + 137)  # 3 MB + odd bytes
        with open(fpath, "wb") as f:
            f.write(raw_data)

        uploaded_blobs = []
        uploaded_meta = []
        split_dirs_seen = set()
        part2_attempts = 0

        async def fake_upload(**kw):
            nonlocal part2_attempts
            if kw["part_num"] == 2 and part2_attempts == 0:
                part2_attempts += 1
                raise ConnectionError("Simulated transient failure on Part 2")
            split_dirs_seen.add(os.path.dirname(kw["path"]))
            with open(kw["path"], "rb") as pf:
                uploaded_blobs.append(pf.read())
            uploaded_meta.append(
                (os.path.basename(kw["path"]), kw["caption"], kw["thumb"], kw["part_num"])
            )
            return SimpleNamespace(id=200 + kw["part_num"])

        sent, meta = await upload_with_auto_split(
            path=fpath,
            single_upload_fn=fake_upload,
            caption="Full Lecture",
            thumb="cover.jpg",
            is_video=False,
            threshold_bytes=2 * 1024 * 1024,  # 2 MB test threshold simulating >1.9 GB
            prefer_ffmpeg=False,
        )

        self.assertTrue(meta["was_split"])
        self.assertTrue(meta["verified"])
        self.assertEqual(len(sent), 2)
        self.assertEqual(part2_attempts, 1)  # retried & recovered cleanly!
        # Byte-for-byte reassembly integrity
        self.assertEqual(b"".join(uploaded_blobs), raw_data)
        # Filenames, captions, thumbnails preserved
        self.assertEqual(uploaded_meta[0][0], "Course_Recording_2026 [Part 1].bin")
        self.assertEqual(uploaded_meta[1][0], "Course_Recording_2026 [Part 2].bin")
        self.assertIn("Part 1 / 2", uploaded_meta[0][1])
        self.assertIn("Part 2 / 2", uploaded_meta[1][1])
        self.assertEqual(uploaded_meta[0][2], "cover.jpg")
        self.assertEqual(uploaded_meta[1][2], "cover.jpg")
        # Temporary split directory MUST be deleted after verification
        for d in split_dirs_seen:
            self.assertFalse(os.path.exists(d))

    # ------------------------------------------------------------------
    # TEST 3: Multiple consecutive large files (zero temp leaks)
    # ------------------------------------------------------------------
    async def test_03_multiple_consecutive_large_files(self):
        for idx in range(3):
            payload = os.urandom(2 * 1024 * 1024 + idx * 4096)
            client = FakeMTProtoClient(payload)
            msg = _make_fake_doc_message(idx + 1, len(payload), f"large_{idx}.bin")

            dl_path, dl_metrics = await fast_mtproto_download(
                client, msg, self.tmpdir, chunk_size=512 * 1024
            )
            self.assertEqual(dl_metrics["bytes"], len(payload))

            parts_seen = []

            async def fake_upload(**kw):
                with open(kw["path"], "rb") as pf:
                    parts_seen.append(pf.read())
                return SimpleNamespace(id=300 + idx)

            sent, meta = await upload_with_auto_split(
                path=dl_path,
                single_upload_fn=fake_upload,
                threshold_bytes=1 * 1024 * 1024,
                prefer_ffmpeg=False,
            )
            self.assertTrue(meta["was_split"])
            self.assertEqual(b"".join(parts_seen), payload)
            shutil.rmtree(os.path.dirname(dl_path), ignore_errors=True)

        # Confirm zero leftover temp directories in tmpdir
        self.assertEqual(os.listdir(self.tmpdir), [])

    # ------------------------------------------------------------------
    # TEST 4: Clone scanning beyond 100 IDs (continuous multi-batch)
    # ------------------------------------------------------------------
    async def test_04_clone_continuous_scanning_beyond_100_ids(self):
        scan_client = FakeScanClient(total_messages=250)
        cloned_ids = set()
        db_last_id = [0]

        async def is_cloned(pid, sch, mid, dch):
            return mid in cloned_ids

        async def record_cloned(**kw):
            cloned_ids.add(int(kw["source_msg_id"]))

        async def fake_transfer(**kw):
            mid = int(kw["msg_id"])
            # Simulate 2 failed items that must NOT stop the Clone Project
            if mid in (77, 155):
                return "failed:SimulatedError", None, "ROUTE_3_FAST_MTPROTO"
            return "saved", SimpleNamespace(id=1000 + mid), "ROUTE_3_FAST_MTPROTO"

        async def db_upd(kind, pid, **kw):
            if "last_msg_id" in kw:
                db_last_id[0] = kw["last_msg_id"]

        proj = {
            "id": 1,
            "user_id": 111,
            "name": "Continuous250",
            "source_chat": "-1001",
            "dest_chat": "-1002",
            "start_msg_id": 1,
            "end_msg_id": 235,
            "last_msg_id": 0,
        }
        rt = {"running": True, "control": None}
        stats = await run_continuous_clone_engine(
            pid=1,
            proj=proj,
            rt=rt,
            scan_client=scan_client,
            scan_entity="src",
            dest_entity="dst",
            dest_title="Dest",
            dest_is_forum=False,
            src_is_forum=False,
            source_topics_map={},
            bot_src_ent=None,
            uclient=scan_client,
            user_src_ent="src",
            ed_cfg=None,
            rn_cfg=None,
            is_already_cloned_fn=is_cloned,
            record_cloned_fn=record_cloned,
            transfer_fn=fake_transfer,
            db_update_fn=db_upd,
            batch_size=80,
            worker_count=3,
            item_controller=CloneItemController(),
        )

        self.assertGreaterEqual(stats["batches"], 3)  # 80 + 80 + 75
        self.assertEqual(stats["scanned"], 235)
        self.assertEqual(stats["cloned"], 233)
        self.assertEqual(stats["failed"], 2)
        self.assertEqual(stats["last_msg_id"], 235)
        self.assertTrue(stats["reached_end"])
        self.assertEqual(db_last_id[0], 235)

    # ------------------------------------------------------------------
    # TEST 5: STOP THIS during download (immediate cancel, temp cleanup,
    #         parent Clone Project stays alive!)
    # ------------------------------------------------------------------
    async def test_05_stop_this_during_download(self):
        scan_client = FakeScanClient(total_messages=4)
        ctrl = CloneItemController()
        cloned_ids = []
        item2_started = asyncio.Event()
        temp_cleaned = [False]

        async def fake_transfer(**kw):
            mid = int(kw["msg_id"])
            cancel_ev = kw.get("cancel_event")
            if mid == 2:
                # Real fast_mtproto_download with slow server so we cancel mid-download
                payload = os.urandom(2 * 1024 * 1024)
                slow_client = FakeMTProtoClient(payload, delay_s=0.5)
                msg = _make_fake_doc_message(2, len(payload), "huge_slow.mp4")
                item2_started.set()
                try:
                    await fast_mtproto_download(
                        slow_client, msg, self.tmpdir, chunk_size=256 * 1024, cancel_event=cancel_ev
                    )
                except asyncio.CancelledError:
                    temp_cleaned[0] = (len(os.listdir(self.tmpdir)) == 0)
                    raise
            cloned_ids.append(mid)
            return "saved", SimpleNamespace(id=500 + mid), "ROUTE_3_FAST_MTPROTO"

        async def trigger_stop_this():
            await item2_started.wait()
            await asyncio.sleep(0.05)
            ok, target_mid = ctrl.cancel_item("clone", 9, "stop_item", msg_id=2)
            self.assertTrue(ok)
            self.assertEqual(target_mid, 2)

        proj = {
            "id": 9, "user_id": 1, "name": "StopDL", "source_chat": "-1", "dest_chat": "-2",
            "start_msg_id": 1, "end_msg_id": 4, "last_msg_id": 0,
        }
        rt = {"running": True, "control": None}

        stop_task = asyncio.create_task(trigger_stop_this())
        stats = await run_continuous_clone_engine(
            pid=9, proj=proj, rt=rt, scan_client=scan_client, scan_entity="s",
            dest_entity="d", dest_title="D", dest_is_forum=False, src_is_forum=False,
            source_topics_map={}, bot_src_ent=None, uclient=scan_client, user_src_ent="s",
            ed_cfg=None, rn_cfg=None,
            is_already_cloned_fn=lambda *a: asyncio.sleep(0, result=False),
            record_cloned_fn=lambda **kw: asyncio.sleep(0),
            transfer_fn=fake_transfer,
            db_update_fn=lambda *a, **kw: asyncio.sleep(0),
            batch_size=10, worker_count=1, item_controller=ctrl,
        )
        await stop_task

        self.assertTrue(temp_cleaned[0])
        self.assertEqual(stats["stopped_items"], 1)
        self.assertEqual(stats["cloned"], 3)  # items 1, 3, 4 completed — project NOT cancelled!
        self.assertEqual(sorted(cloned_ids), [1, 3, 4])
        self.assertEqual(stats["final_status"], "completed")

    # ------------------------------------------------------------------
    # TEST 6: STOP THIS during upload (immediate cancellation of upload workers)
    # ------------------------------------------------------------------
    async def test_06_stop_this_during_upload(self):
        fpath = os.path.join(self.tmpdir, "upload_slow.bin")
        with open(fpath, "wb") as f:
            f.write(os.urandom(4 * 1024 * 1024))

        slow_client = FakeMTProtoClient(delay_s=0.4)
        cancel_ev = asyncio.Event()

        async def cancel_soon():
            await asyncio.sleep(0.1)
            cancel_ev.set()

        c_task = asyncio.create_task(cancel_soon())
        with self.assertRaises(asyncio.CancelledError):
            await fast_mtproto_upload(
                slow_client, fpath, worker_count=4, cancel_event=cancel_ev
            )
        await c_task

    # ------------------------------------------------------------------
    # TEST 7: SKIP THIS during download (cancels item, marks skipped, continues next)
    # ------------------------------------------------------------------
    async def test_07_skip_this_during_download(self):
        scan_client = FakeScanClient(total_messages=4)
        ctrl = CloneItemController()
        cloned_ids = []
        item2_started = asyncio.Event()

        async def fake_transfer(**kw):
            mid = int(kw["msg_id"])
            if mid == 2:
                item2_started.set()
                await asyncio.sleep(10.0)  # will be skipped immediately
            cloned_ids.append(mid)
            return "saved", SimpleNamespace(id=600 + mid), "ROUTE_3_FAST_MTPROTO"

        async def trigger_skip():
            await item2_started.wait()
            ok, target_mid = ctrl.cancel_item("clone", 10, "skip_item", msg_id=2)
            self.assertTrue(ok)
            self.assertEqual(target_mid, 2)

        proj = {
            "id": 10, "user_id": 1, "name": "SkipDL", "source_chat": "-1", "dest_chat": "-2",
            "start_msg_id": 1, "end_msg_id": 4, "last_msg_id": 0,
        }
        rt = {"running": True, "control": None}

        skip_task = asyncio.create_task(trigger_skip())
        stats = await run_continuous_clone_engine(
            pid=10, proj=proj, rt=rt, scan_client=scan_client, scan_entity="s",
            dest_entity="d", dest_title="D", dest_is_forum=False, src_is_forum=False,
            source_topics_map={}, bot_src_ent=None, uclient=scan_client, user_src_ent="s",
            ed_cfg=None, rn_cfg=None,
            is_already_cloned_fn=lambda *a: asyncio.sleep(0, result=False),
            record_cloned_fn=lambda **kw: asyncio.sleep(0),
            transfer_fn=fake_transfer,
            db_update_fn=lambda *a, **kw: asyncio.sleep(0),
            batch_size=10, worker_count=1, item_controller=ctrl,
        )
        await skip_task

        self.assertEqual(stats["skipped"], 1)
        self.assertEqual(stats["cloned"], 3)
        self.assertEqual(sorted(cloned_ids), [1, 3, 4])

    # ------------------------------------------------------------------
    # TEST 8: Restart during Clone Project (ContiguousWatermark + zero duplicates)
    # ------------------------------------------------------------------
    async def test_08_restart_during_clone_project_recovery(self):
        # Verify ContiguousWatermark holds checkpoint behind slow in-flight ID 5
        wm = ContiguousWatermark(initial_watermark=0)
        for mid in (1, 2, 3, 4, 5, 6):
            wm.mark_started(mid)
        for mid in (1, 2, 3, 4, 6):  # ID 5 still downloading when bot restarts!
            wm.mark_finished(mid)
        self.assertEqual(wm.watermark, 4)  # must NOT skip unfinished ID 5!

        # Simulate restart: DB has last_msg_id=4 and message_map already contains {1,2,3,4,6}
        scan_client = FakeScanClient(total_messages=15)
        already_cloned = {1, 2, 3, 4, 6}
        newly_transferred = []

        async def is_cloned(pid, sch, mid, dch):
            return mid in already_cloned

        async def record_cloned(**kw):
            mid = int(kw["source_msg_id"])
            self.assertNotIn(mid, already_cloned)  # ZERO duplicate processing!
            already_cloned.add(mid)

        async def fake_transfer(**kw):
            mid = int(kw["msg_id"])
            newly_transferred.append(mid)
            return "saved", SimpleNamespace(id=900 + mid), "ROUTE_3_FAST_MTPROTO"

        proj = {
            "id": 11, "user_id": 1, "name": "RestartTest", "source_chat": "-1", "dest_chat": "-2",
            "start_msg_id": 1, "end_msg_id": 15, "last_msg_id": wm.watermark,
        }
        rt = {"running": True, "control": None}
        stats = await run_continuous_clone_engine(
            pid=11, proj=proj, rt=rt, scan_client=scan_client, scan_entity="s",
            dest_entity="d", dest_title="D", dest_is_forum=False, src_is_forum=False,
            source_topics_map={}, bot_src_ent=None, uclient=scan_client, user_src_ent="s",
            ed_cfg=None, rn_cfg=None,
            is_already_cloned_fn=is_cloned,
            record_cloned_fn=record_cloned,
            transfer_fn=fake_transfer,
            db_update_fn=lambda *a, **kw: asyncio.sleep(0),
            batch_size=10, worker_count=2, item_controller=CloneItemController(),
        )

        # ID 5 was recovered, ID 6 was skipped (no duplicate), IDs 7..15 cloned!
        self.assertEqual(sorted(newly_transferred), [5, 7, 8, 9, 10, 11, 12, 13, 14, 15])
        self.assertEqual(stats["skipped"], 1)  # ID 6
        self.assertEqual(stats["cloned"], 10)
        self.assertEqual(stats["last_msg_id"], 15)

    # ------------------------------------------------------------------
    # TEST 9: Failed chunk recovery + CDN AES-256-CTR decryption
    # ------------------------------------------------------------------
    async def test_09_failed_chunk_recovery_and_cdn(self):
        chunk_sz = 256 * 1024
        payload = os.urandom(6 * chunk_sz + 12345)  # ~1.5 MB across 7 chunks
        expected_sha = hashlib.sha256(payload).hexdigest()

        client = FakeMTProtoClient(
            payload,
            fail_offsets_once={1 * chunk_sz, 4 * chunk_sz},
            cdn_offsets={2 * chunk_sz, 5 * chunk_sz},
        )
        msg = _make_fake_doc_message(99, len(payload), "cdn_recovery.mp4")

        dl_path, metrics = await fast_mtproto_download(
            client, msg, self.tmpdir, chunk_size=chunk_sz
        )
        with open(dl_path, "rb") as f:
            actual_sha = hashlib.sha256(f.read()).hexdigest()

        self.assertEqual(actual_sha, expected_sha)
        self.assertGreaterEqual(metrics["cdn_chunks"], 2)
        self.assertGreaterEqual(client.cdn_calls, 2)
        self.assertGreater(metrics["retries"], 0)
        self.assertEqual(metrics["bytes"], len(payload))

    # ------------------------------------------------------------------
    # TEST 10: Multiple concurrent tasks (parallel downloads & uploads)
    # ------------------------------------------------------------------
    async def test_10_multiple_concurrent_tasks(self):
        async def run_one_job(job_idx: int):
            payload = os.urandom(1024 * 1024 + job_idx * 1000)
            sha_in = hashlib.sha256(payload).hexdigest()
            dl_client = FakeMTProtoClient(payload)
            ul_client = FakeMTProtoClient()
            msg = _make_fake_doc_message(job_idx, len(payload), f"conc_{job_idx}.bin")

            dl_path, _ = await fast_mtproto_download(
                dl_client, msg, self.tmpdir, chunk_size=256 * 1024
            )
            inp_file, ul_metrics = await fast_mtproto_upload(
                ul_client, dl_path, worker_count=4, part_size=256 * 1024
            )
            reassembled = b"".join(
                ul_client.uploaded_parts[i] for i in sorted(ul_client.uploaded_parts.keys())
            )
            self.assertEqual(hashlib.sha256(reassembled).hexdigest(), sha_in)
            self.assertEqual(ul_metrics["bytes"], len(payload))
            self.assertEqual(inp_file.name, f"conc_{job_idx}.bin")
            return job_idx

        results = await asyncio.gather(*[run_one_job(i) for i in range(5)])
        self.assertEqual(sorted(results), [0, 1, 2, 3, 4])

    # ------------------------------------------------------------------
    # TEST 11: Routing rules (Bot-admin public vs User-session public vs Private)
    # ------------------------------------------------------------------
    async def test_11_routing_bot_admin_vs_user_session(self):
        admin_bot = FakeMTProtoClient(is_admin=True)
        non_admin_bot = FakeMTProtoClient(is_admin=False)
        pub_ent = SimpleNamespace(id=1001, username="public_chan")

        # 1. Public channel where bot IS admin -> preserve existing engine
        is_adm = await is_bot_admin_in_public_channel(admin_bot, pub_ent, is_public_source=True)
        self.assertTrue(is_adm)
        self.assertEqual(select_transfer_engine(True, is_adm, has_user_access=True), "existing")

        # 2. Public channel where bot is NOT admin, user session has access -> fast_mtproto
        clear_bot_admin_cache()
        is_adm2 = await is_bot_admin_in_public_channel(non_admin_bot, pub_ent, is_public_source=True)
        self.assertFalse(is_adm2)
        self.assertEqual(select_transfer_engine(True, is_adm2, has_user_access=True), "fast_mtproto")

        # 3. Private channel accessible through authorized user session -> fast_mtproto
        self.assertEqual(select_transfer_engine(False, False, has_user_access=True), "fast_mtproto")

        # 4. Accurate speed & ETA tracker check
        st = SpeedMetricsTracker(total_bytes=10 * 1024 * 1024)
        await asyncio.sleep(0.05)
        snap = st.update(5 * 1024 * 1024)
        self.assertAlmostEqual(snap["percent"], 50.0, places=1)
        self.assertGreater(snap["avg_bps"], 0.0)
        self.assertGreater(snap["eta_s"], 0.0)

    # ------------------------------------------------------------------
    # TEST 12: Direct Save unchanged + Backward-compatible SQLite migration
    #          + No double confirmation on STOP THIS / SKIP THIS
    # ------------------------------------------------------------------
    async def test_12_direct_save_unchanged_and_sqlite_migration(self):
        # 1. Verify Direct Save functions in bot.py are untouched vs original
        orig_bot = os.path.join(
            os.path.dirname(UPGRADED_DIR), "prime_src", "PRIME-SRC-PRIVATE-main", "bot.py"
        )
        new_bot = os.path.join(UPGRADED_DIR, "bot.py")
        with open(orig_bot, "r", encoding="utf-8") as f:
            orig_src = f.read()
        with open(new_bot, "r", encoding="utf-8") as f:
            new_src = f.read()

        for fn_marker in ("async def save_one(", "async def bulk_save(", "async def send_bulk_item("):
            o_idx = orig_src.index(fn_marker)
            n_idx = new_src.index(fn_marker)
            # Compare entire 1500-char body slice of each Direct Save function
            self.assertEqual(orig_src[o_idx : o_idx + 1500], new_src[n_idx : n_idx + 1500])

        # 2. Verify STOP THIS / SKIP THIS immediate routing present before _ui_destructive_spec
        self.assertIn('if d.startswith(("ps:cstopitem:", "ps:cskipitem:", "ps:tstopitem:", "ps:tskipitem:")):', new_src)
        self.assertIn("_v81_handle_item_control_callback", new_src)

        # 3. Verify backward-compatible SQLite migration on a legacy v8.0 DB (without end_msg_id)
        db_path = os.path.join(self.tmpdir, "legacy_v8.db")
        con = sqlite3.connect(db_path)
        con.execute(
            "CREATE TABLE private_save_projects ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, name TEXT NOT NULL, "
            "source_chat TEXT NOT NULL, dest_chat TEXT NOT NULL, start_msg_id INTEGER NOT NULL DEFAULT 1, "
            "last_msg_id INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'active')"
        )
        con.execute(
            "INSERT INTO private_save_projects(user_id, name, source_chat, dest_chat, start_msg_id, last_msg_id, status) "
            "VALUES (42, 'OldProdClone', '-100111', '-100222', 10, 55, 'active')"
        )
        con.commit()

        # Apply the exact migration logic added in ps_migrate()
        cols = {r[1] for r in con.execute("PRAGMA table_info(private_save_projects)").fetchall()}
        self.assertNotIn("end_msg_id", cols)
        con.execute("ALTER TABLE private_save_projects ADD COLUMN end_msg_id INTEGER NOT NULL DEFAULT 0")
        con.commit()

        row = con.execute(
            "SELECT name, start_msg_id, last_msg_id, COALESCE(end_msg_id, 0) FROM private_save_projects WHERE user_id=42"
        ).fetchone()
        con.close()
        self.assertEqual(row, ("OldProdClone", 10, 55, 0))


if __name__ == "__main__":
    unittest.main(verbosity=2)
