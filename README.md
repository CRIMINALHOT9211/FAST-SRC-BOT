# Infinity SRC Bot (Upgraded Fast Parallel Upload Edition)

Telethon-based Telegram Content Saver Bot featuring:
- **Parallel Multi-Session MTProto Upload Engine** (512 KB chunks, dynamic worker scaling, non-blocking reads, retries, FloodWait handling, cancellation, and safe fallback).
- **Advanced 11-Metric Live Upload Status** (real-time & average speed from actual uploaded bytes, ETA, progress bar, file counters, state updates).
- **Protected Status-Below-Media Positioning** (uploaded media posts are never edited, deleted, or overwritten; a separate status message stays below the latest post).
- **Full Existing SRC Features** (INFINITY EDIT, Private Save, Bulk Save, Auto-Forward, Clone Projects, Account Manager, SQLite persistence).

## Quick Setup (VPS / Local)
```bash
git clone <your-repo-url>
cd <repo-folder>
cp .env.example .env
# Edit .env and fill in API_ID, API_HASH, BOT_TOKEN, OWNER_ID, etc.
pip install -r requirements.txt
python3 bot.py
```

## Docker Deploy
```bash
docker build -t infinity-src-bot .
docker run -d --name infinity-src-bot --restart unless-stopped --env-file .env infinity-src-bot
```

## Render / Railway / Heroku
1. Push this repository to GitHub (`.gitignore` protects `.env`, `*.session`, and `*.db`).
2. Connect the repo to Render (uses `render.yaml` / `Dockerfile`) or Railway/Heroku (uses `Procfile` / `Dockerfile`).
3. Set `API_ID`, `API_HASH`, `BOT_TOKEN`, `OWNER_ID`, `LOG_CHANNEL_ID`, and `DUMP_GROUP_ID` in your hosting platform's Environment Variables panel.
