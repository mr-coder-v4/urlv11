#!/usr/bin/env python3
import asyncio
import os
import uuid
import shlex
import logging
import subprocess
import json
import time
import math
from pathlib import Path
from collections import defaultdict
from typing import Optional, Tuple, Union, BinaryIO
from dotenv import load_dotenv

from telethon import TelegramClient, events, helpers, utils
from telethon.network import MTProtoSender
from telethon.tl.alltlobjects import LAYER
from telethon.tl.functions import InvokeWithLayerRequest
from telethon.tl.functions.auth import ExportAuthorizationRequest, ImportAuthorizationRequest
from telethon.tl.functions.upload import SaveBigFilePartRequest, SaveFilePartRequest
from telethon.tl.types import InputFile, InputFileBig, TypeInputFile

# --- CONFIGURATION ---
load_dotenv()
API_ID = int(os.getenv("API_ID"))
API_HASH = os.getenv("API_HASH")
BOT_TOKEN = os.getenv("BOT_TOKEN")

DOWNLOADS = Path("downloads")
DOWNLOADS.mkdir(exist_ok=True)
CONCURRENT_WORKERS = 2
sema = asyncio.Semaphore(CONCURRENT_WORKERS)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("tg-fast-bot")

client = TelegramClient("bot", API_ID, API_HASH).start(bot_token=BOT_TOKEN)

# ---------------- PARALLEL UPLOAD CORE ----------------

class UploadSender:
    def __init__(self, client, sender, file_id, part_count, big, index, stride, loop):
        self.client, self.sender, self.loop = client, sender, loop
        self.stride, self.previous = stride, None
        if big:
            self.request = SaveBigFilePartRequest(file_id, index, part_count, b"")
        else:
            self.request = SaveFilePartRequest(file_id, index, b"")

    async def next(self, data: bytes):
        if self.previous: await self.previous
        self.previous = self.loop.create_task(self._next(data))

    async def _next(self, data: bytes):
        self.request.bytes = data
        await self.client._call(self.sender, self.request)
        self.request.file_part += self.stride

    async def disconnect(self):
        if self.previous: await self.previous
        return await self.sender.disconnect()

class ParallelTransferrer:
    def __init__(self, client):
        self.client, self.loop = client, client.loop
        self.dc_id = client.session.dc_id
        self.auth_key = client.session.auth_key
        self.senders, self.upload_ticker = [], 0

    async def _create_sender(self):
        dc = await self.client._get_dc(self.dc_id)
        sender = MTProtoSender(self.auth_key, loggers=self.client._log)
        await sender.connect(self.client._connection(dc.ip_address, dc.port, dc.id, loggers=self.client._log))
        if not self.auth_key:
            auth = await self.client(ExportAuthorizationRequest(self.dc_id))
            self.client._init_request.query = ImportAuthorizationRequest(id=auth.id, bytes=auth.bytes)
            await sender.send(InvokeWithLayerRequest(LAYER, self.client._init_request))
            self.auth_key = sender.auth_key
        return sender

    async def init_upload(self, file_id, file_size):
        conns = 20 if file_size > 100*1024*1024 else 10
        part_size = utils.get_appropriated_part_size(file_size) * 1024
        part_count = (file_size + part_size - 1) // part_size
        big = file_size > 10 * 1024 * 1024
        self.senders = await asyncio.gather(*[
            self._create_upload_sender(file_id, part_count, big, i, conns) for i in range(conns)
        ])
        return part_size, part_count, big

    async def _create_upload_sender(self, f_id, p_count, big, idx, stride):
        return UploadSender(self.client, await self._create_sender(), f_id, p_count, big, idx, stride, self.loop)

    async def upload(self, part):
        await self.senders[self.upload_ticker].next(part)
        self.upload_ticker = (self.upload_ticker + 1) % len(self.senders)

    async def finish(self):
        await asyncio.gather(*[s.disconnect() for s in self.senders])

async def fast_upload(file_path, name, bot, event, start_time, msg_prefix):
    file_id = helpers.generate_random_long()
    file_size = os.path.getsize(file_path)
    uploader = ParallelTransferrer(bot)
    part_size, part_count, is_large = await uploader.init_upload(file_id, file_size)
    
    with open(file_path, "rb") as f:
        part_idx = 0
        while True:
            chunk = f.read(part_size)
            if not chunk: break
            await uploader.upload(chunk)
            part_idx += 1
            if part_idx % 5 == 0 or part_idx == part_count:
                await update_progress(part_idx * part_size, file_size, event, start_time, msg_prefix)
    
    await uploader.finish()
    return InputFileBig(file_id, part_count, name) if is_large else InputFile(file_id, part_count, name, b"")

async def update_progress(current, total, event, start, msg_prefix):
    if total == 0: return
    now = time.time()
    if (now - start) < 3 and current < total: return # Throttle edits
    pct = min(current * 100 / total, 100.0)
    filled = math.floor(pct / 10)
    bar = "▰" * filled + "▱" * (10 - filled)
    try:
        await event.edit(f"{msg_prefix}\n**[{bar}]** `{pct:.2f}%`")
    except: pass

# ---------------- VIDEO UTILS ----------------

def get_video_metadata_sync(video_path, thumb_path):
    cmd = ["ffprobe", "-v", "quiet", "-print_format", "json", "-show_format", "-show_streams", video_path]
    res = json.loads(subprocess.run(cmd, capture_output=True, text=True).stdout)
    dur = float(res.get("format", {}).get("duration", 0))
    v = next((s for s in res.get("streams", []) if s.get("codec_type") == "video"), {})
    w, h = int(v.get("width", 0)), int(v.get("height", 0))
    ss = min(2, dur / 2)
    subprocess.run(["ffmpeg", "-y", "-ss", str(ss), "-i", video_path, "-frames:v", "1", thumb_path], capture_output=True)
    return thumb_path, w, h, int(dur)

def download_sync(url, out):
    cmd = ["yt-dlp", "-f", "mp4", "-o", out, "--external-downloader", "aria2c", url]
    subprocess.run(cmd, check=True)

# ---------------- BOT HANDLERS ----------------

@client.on(events.NewMessage(pattern="/start"))
async def start(e):
    await e.respond("Send a link to download and upload via Parallel MTProto! 🚀")

@client.on(events.NewMessage)
async def handle(e):
    url = e.raw_text.strip()
    if not url.startswith("http"): return
    
    async with sema:
        status = await e.reply("📥 Downloading...")
        uid = uuid.uuid4().hex
        v_path, t_path = str(DOWNLOADS/f"{uid}.mp4"), str(DOWNLOADS/f"{uid}.jpg")
        
        try:
            await asyncio.to_thread(download_sync, url, v_path)
            thumb, w, h, dur = await asyncio.to_thread(get_video_metadata_sync, v_path, t_path)
            
            input_file = await fast_upload(v_path, f"{uid}.mp4", client, status, time.time(), "📤 Uploading")
            
            await client.send_file(
                e.chat_id, file=input_file, thumb=thumb, width=w, height=h, 
                duration=dur, supports_streaming=True, caption=f"Done in parallel! ✅"
            )
            await status.delete()
        except Exception as err:
            logger.error(err)
            await e.respond(f"❌ Error: {err}")
        finally:
            for f in (v_path, t_path):
                if os.path.exists(f): os.remove(f)

if __name__ == "__main__":
    print("Bot is running...")
    client.run_until_disconnected()
