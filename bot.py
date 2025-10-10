#!/usr/bin/env python3
"""
Telegram video-download-and-upload bot (Telethon)

Features:
- Uses yt-dlp + aria2c for downloads (safer, runs as list -> no shell=True)
- Runs blocking tasks (yt-dlp, moviepy) in threads via asyncio.to_thread
- Unique filenames per request to avoid collisions
- Progress updates for upload (edits a status message)
- 2 GB file size check (adjust MAX_BYTES if needed)
- Concurrency guard using asyncio.Semaphore
- Basic retry logic for downloads
"""

import asyncio
import os
import uuid
import shlex
import logging
import subprocess
from pathlib import Path
from dotenv import load_dotenv
from telethon import TelegramClient, events
from moviepy.editor import VideoFileClip

# Optional: use uvloop on supported platforms for performance
try:
    import uvloop
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
except Exception:
    pass

# Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("tg-video-bot")

# Load env
load_dotenv()
API_ID = os.getenv("API_ID")
API_HASH = os.getenv("API_HASH")
BOT_TOKEN = os.getenv("BOT_TOKEN")

if not (API_ID and API_HASH and BOT_TOKEN):
    raise SystemExit("Please set API_ID, API_HASH, BOT_TOKEN in .env")

try:
    API_ID = int(API_ID)
except ValueError:
    raise SystemExit("API_ID must be an integer")

# Telethon client
client = TelegramClient("bot", API_ID, API_HASH).start(bot_token=BOT_TOKEN)

# Paths & limits
DOWNLOADS = Path("downloads")
DOWNLOADS.mkdir(exist_ok=True)
MAX_BYTES = 2 * 1024 * 1024 * 1024  # 2 GB limit (adjust if you have different limit)
THUMB_TIME_FRACTION = 0.1  # when taking thumbnail, fraction of duration (or fallback)
CONCURRENT_WORKERS = 2  # max concurrent download+upload jobs

# Concurrency guard
sema = asyncio.Semaphore(CONCURRENT_WORKERS)

# Helper: build yt-dlp command (list form => no shell injection)
def build_yt_dlp_command(url: str, out_path: str):
    return [
        "yt-dlp",
        "-f",
        "bestvideo[ext=mp4]+bestaudio[ext=m4a]/best",
        "--no-check-certificate",
        "-o",
        out_path,
        "-N",
        "10",
        "--external-downloader",
        "aria2c",
        "--external-downloader-args",
        "aria2c:-x16 -s16 -j16 -k1M",
        url,
    ]

# Blocking download function (runs synchronously; call from a thread)
def download_with_ytdlp_sync(url: str, out_path: str, timeout: int = 60 * 60 * 2):
    """Run yt-dlp blocking. Raises CalledProcessError on failure."""
    cmd = build_yt_dlp_command(url, out_path)
    logger.info("Starting download: %s", " ".join(shlex.quote(x) for x in cmd))
    subprocess.run(cmd, check=True, timeout=timeout)
    logger.info("Download finished: %s", out_path)
    return out_path

# Blocking metadata extraction & thumbnail generation
def get_video_metadata_sync(video_path: str, thumbnail_path: str):
    logger.info("Extracting metadata for: %s", video_path)
    clip = VideoFileClip(video_path)
    # Choose thumbnail time robustly
    if clip.duration <= 0.5:
        t = 0
    else:
        t = min(max(0.1, clip.duration * THUMB_TIME_FRACTION), clip.duration / 2)
    clip.save_frame(thumbnail_path, t=t)
    width, height = clip.size
    duration = int(clip.duration)
    clip.close()
    logger.info("Metadata: %dx%d, %ds, thumb=%s", width, height, duration, thumbnail_path)
    return thumbnail_path, width, height, duration

# Async-safe progress updater for Telethon upload
def make_progress_callback(message_obj, loop, min_update_fraction=0.02):
    """Returns a callback function (uploaded, total) -> None.
       The callback schedules message edits on the event loop.
    """
    state = {"last_fraction": 0.0}

    def _cb(uploaded: int, total: int):
        if total == 0:
            return
        frac = uploaded / total
        # update only when progressed enough or finished
        if frac - state["last_fraction"] < min_update_fraction and frac < 0.999:
            return
        state["last_fraction"] = frac
        pct = frac * 100.0
        # schedule coroutine to edit the message
        async def _edit():
            try:
                await message_obj.edit(
                    f"Uploading: {pct:.1f}% ({uploaded//1024//1024} MB / {total//1024//1024} MB)"
                )
            except Exception:
                # ignore edit failures (rate limits)
                pass
        asyncio.run_coroutine_threadsafe(_edit(), loop)

    return _cb

# /start handler
@client.on(events.NewMessage(pattern=r"^/start"))
async def start(event):
    await event.respond(
        "Hello! Send a direct download link (http/https). I will download and upload the video back. "
        "Large files up to ~2 GB are supported (subject to host/network)."
    )

# Main message handler
@client.on(events.NewMessage)
async def handle_message(event):
    text = event.raw_text or ""
    if not text.lower().startswith(("http://", "https://")):
        return  # ignore non-url messages

    url = text.strip()
    # Acquire concurrency slot
    if not sema.locked():
        await event.reply("Queued your request. Waiting for a worker slot...")
    await sema.acquire()
    try:
        await process_download_upload(event, url)
    finally:
        sema.release()

async def process_download_upload(event, url: str):
    loop = asyncio.get_event_loop()
    uid = uuid.uuid4().hex
    out_mp4 = str(DOWNLOADS / f"video_{uid}.mp4")
    thumb_path = str(DOWNLOADS / f"thumb_{uid}.png")
    status_msg = await event.reply("Starting download...")

    # Download with retries
    max_retries = 2
    for attempt in range(1, max_retries + 1):
        try:
            await asyncio.to_thread(download_with_ytdlp_sync, url, out_mp4)
            break
        except subprocess.CalledProcessError as e:
            logger.exception("yt-dlp failed (attempt %s): %s", attempt, e)
            if attempt < max_retries:
                await status_msg.edit(f"Download failed, retrying (attempt {attempt+1})...")
                continue
            else:
                await status_msg.edit(f"Download failed after {attempt} attempts: {e}")
                # cleanup partial file
                try:
                    if os.path.exists(out_mp4):
                        os.remove(out_mp4)
                except Exception:
                    pass
                return
        except Exception as e:
            logger.exception("Unexpected download error")
            await status_msg.edit(f"Download failed: {e}")
            try:
                if os.path.exists(out_mp4):
                    os.remove(out_mp4)
            except Exception:
                pass
            return

    # Check file size
    try:
        file_size = os.path.getsize(out_mp4)
    except Exception as e:
        logger.exception("Failed to stat downloaded file")
        await status_msg.edit(f"Download completed but file not found: {e}")
        return

    MB = file_size / (1024 ** 2)
    logger.info("Downloaded size: %.2f MB", MB)
    if file_size > MAX_BYTES:
        await status_msg.edit(f"File is {file_size/(1024**3):.2f} GB — exceeds {MAX_BYTES/(1024**3):.2f} GB limit. Aborting.")
        try:
            os.remove(out_mp4)
        except Exception:
            pass
        return

    # Extract metadata and thumbnail (in thread)
    try:
        thumb, width, height, duration = await asyncio.to_thread(get_video_metadata_sync, out_mp4, thumb_path)
    except Exception as e:
        logger.exception("Failed to extract metadata/thumbnail: %s", e)
        # proceed without thumb/metadata
        thumb = None
        width = None
        height = None
        duration = None

    # Prepare progress callback
    progress_cb = make_progress_callback(status_msg, loop, min_update_fraction=0.02)

    # Attempt upload
    try:
        await status_msg.edit(f"Uploading: 0% ({int(MB)} MB)")
        await client.send_file(
            event.chat_id,
            out_mp4,
            thumb=thumb,
            supports_streaming=True,
            width=width,
            height=height,
            duration=duration,
            caption=os.path.basename(out_mp4),
            progress_callback=progress_cb,
        )
        await status_msg.edit("Uploaded successfully.")
    except Exception as e:
        logger.exception("Upload failed: %s", e)
        await status_msg.edit(f"Upload failed: {e}")
    finally:
        # Ensure cleanup
        for f in (out_mp4, thumb_path):
            try:
                if f and os.path.exists(f):
                    os.remove(f)
            except Exception:
                pass

if __name__ == "__main__":
    print("Bot starting... (press Ctrl+C to stop)")
    client.run_until_disconnected()
