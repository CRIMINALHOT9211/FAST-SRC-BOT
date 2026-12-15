# PRIME SRC (INFINITY SRC v8.0 → v8.1) — Change Report

## Overview
Upgraded the existing PRIME SRC (INFINITY SRC v8.0) Telethon codebase in place without rebuilding, preserving all existing features, configurations, user sessions, Direct Save workflows, and SQLite databases.

## Modified & Added Files

| File | Status | Summary of Changes |
| :--- | :--- | :--- |
| `prime_fast_engine.py` | **Added** | Pure-Telethon Fast MTProto Download & Upload Engine adapted from SaveRestrict's `downloader.py` / `uploader.py` (`upload.GetFileRequest` 1 MB pipelining, adaptive window 4–16, `FileCdnRedirect` + `GetCdnFileRequest` + AES-256-CTR decryption via `cryptography`, `ReuploadCdnFileRequest`, cross-DC sender pool, 4-round failed-chunk recovery, `FileReferenceExpired` refresh, `os.pwrite`/`os.pread` streaming I/O, `SpeedMetricsTracker`, and strict routing helpers). |
| `prime_file_splitter.py` | **Added** | Automatic `> 1.9 GB` (`2,040,109,465` bytes) 2-part file splitter (`[Part 1]` / `[Part 2]` filename preservation, caption + formatting entity preservation with `📦 Part 1 / 2` and `📦 Part 2 / 2`, thumbnail preservation, lossless `ffmpeg -c copy` video split with guaranteed 4 MB streaming binary split fallback, independent part uploads with retries, verification before temp cleanup). |
| `prime_clone_manager.py` | **Added** | Continuous multi-batch Clone Project scanner (`run_continuous_clone_engine`), bounded producer-consumer `asyncio.Queue` with concurrent workers, `ContiguousWatermark` checkpoint tracker for safe crash/restart recovery without duplicates, and `CloneItemController` for immediate per-item `STOP THIS` / `SKIP THIS` cancellation. |
| `bot.py` | **Modified** | Surgical backward-compatible integration: (1) additive `end_msg_id` column migration in `ps_migrate()` + `ps_get_project` / `ps_list_projects`; (2) fixed `ps_scheduler_loop` stall (`PS_ACTIVE_CLONES` running check); (3) immediate single-tap `ps:cstopitem:` / `ps:cskipitem:` routing in `ui_pre_route` bypassing `_ui_destructive_spec`; (4) added `⏹ Stop This` + `⏭ Skip This` buttons and accurate `Downloaded:` / `Uploaded:` labels to `_UpgradedPsLiveStatusTracker`; (5) wired v8.1 `_v81_ps_smart_transfer_message` and `_v81_ps_run_clone_project`. |
| `tests/test_prime_upgrade.py` | **Added** | Automated 12-scenario `unittest` verification suite covering every testing requirement. |
| `requirements.txt` | **Unchanged** | Zero new dependencies required (`telethon>=1.36.0`, `cryptography>=42.0.5`, `cryptg>=0.4.0`, `aiosqlite>=0.20.0`, `aiohttp>=3.9.5`, `Pillow>=10.3.0` already cover all MTProto, AES-CTR CDN decryption, and async I/O features). |

## Upgrade Details by Requirement

### 1. Fast Download & Upload Engine
- **Pure Telethon Adapter**: Built natively on `telethon.tl.functions.upload` (`GetFileRequest`, `GetCdnFileRequest`, `ReuploadCdnFileRequest`, `SaveBigFilePartRequest`, `SaveFilePartRequest`) without mixing Pyrogram code.
- **Strict Routing Compliance**:
  - **Direct Save / Reference Save** (`save_one`, `bulk_save`, `send_bulk_item`, `ed_send_item`): 100% untouched.
  - **Direct Forwarding without downloading** (Route 1 & Route 2 tagless copy): 100% untouched.
  - **Public channel + Bot is Admin**: `is_bot_admin_in_public_channel()` + `select_transfer_engine()` returns `"existing"`, preserving `ps_download_retry` and existing upload flow.
  - **Public channel + Bot NOT Admin + User session access**: routes to `fast_mtproto_download` + optimized upload.
  - **Private channel + Authorized user session**: routes to `fast_mtproto_download` + optimized upload.

### 2. Automatic File Splitting (> 1.9 GB)
- Files `<= 1.9 GB` bypass splitting completely and follow the existing upload process.
- Files `> 1.9 GB` split into 2 parts using constant-RAM 4 MB streaming I/O (or lossless `ffmpeg -c copy` midpoint split for videos with automatic binary fallback).
- Both parts upload independently with retry + FloodWait handling, and temporary split files are verified and cleaned up in `finally:`.

### 3. Clone Project Continuous Scanning
- Fixed the root cause of batch stalling after 80/100 IDs: `ps_run_clone_project` now loops continuously across batches until `end_msg_id` (if configured `> 0`) or the end of the source channel, and `PS_ACTIVE_CLONES` is properly cleaned up on exit.
- Decoupled scanning and transferring via a bounded `asyncio.Queue` with concurrent workers (`PG_CLONE_WORKERS=2` default), preventing one large file or failed ID from blocking the project.
- `ContiguousWatermark` ensures `last_msg_id` never skips an in-flight item before restart, while `ps_is_already_cloned` prevents duplicate processing on resume.

### 4. STOP THIS / SKIP THIS Bug Fix
- Replaced single `⛔ Stop` on live Clone Project progress cards with `[⏹ Stop This, ⏭ Skip This]` (`ps:cstopitem:{pid}`, `ps:cskipitem:{pid}`).
- Handled directly at the top of `ui_pre_route` before `_ui_destructive_spec`, immediately calling `event.answer(...)` with zero confirmation dialog and zero message-edit race condition.
- `STOP THIS` immediately cancels the running item's `asyncio.Task`, cleans temporary files, and keeps the parent Clone Project alive.
- `SKIP THIS` immediately cancels the running item's `asyncio.Task`, marks it skipped, and automatically continues with the next item.

### 5. Database Compatibility
- Only one additive, backward-compatible column (`end_msg_id INTEGER NOT NULL DEFAULT 0`) is added to `private_save_projects` via `PRAGMA table_info` + `ALTER TABLE` if missing. All existing SQLite tables, sessions, checkpoints, and production records remain 100% intact.
