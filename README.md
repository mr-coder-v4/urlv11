# Telegram Video Download & Upload Bot

Small Telethon-based bot that downloads videos via `yt-dlp` (with `aria2c` as an optional external downloader) and uploads them back to Telegram. This repository contains:

- `bot.py` — main bot script (the final script I provided)
- `requirements.txt` — Python dependencies
- `.env` — environment variables (API credentials)

## Prerequisites

1. Python 3.9+ (3.11 recommended)
2. System packages: `ffmpeg`, `aria2c`, and `yt-dlp` installed and on `PATH`.
   - On Debian/Ubuntu: `sudo apt install ffmpeg aria2` and install `yt-dlp` via `pip` or their recommended installer.
3. Set up a virtual environment (optional but recommended):
   ```bash
   python -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
