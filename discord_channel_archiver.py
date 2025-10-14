"""
Discord Channel Archiver Bot — SQLite + (optional) OneLake Parquet

Features
--------
- Archives messages, edits, deletions into a local SQLite DB (archive.db).
- Optional: batches messages/attachments/embeds into Parquet and uploads to Microsoft Fabric (OneLake).
- Slash commands:
  /backfill [limit]   - Pull historical messages for the current channel (default 1000)
  /export             - Export the current channel's archived messages to CSV
  /stats              - Show message count and first/last timestamps for current channel

Env Vars (see your .env)
------------------------
DISCORD_TOKEN=...
WATCH_CHANNEL_IDS=123,456            # optional

# OneLake / Fabric (optional for Parquet uploads)
AZURE_TENANT_ID=...
AZURE_CLIENT_ID=...
AZURE_CLIENT_SECRET=...
ONELAKE_ACCOUNT_URL=https://onelake.dfs.fabric.microsoft.com
FABRIC_WORKSPACE_FS=<workspace-name-or-guid>
FABRIC_LAKEHOUSE_NAME=lh_discord
FABRIC_BASE_DIR=discord/raw
FLUSH_INTERVAL_SEC=20
BATCH_MAX_RECORDS=2000
PARQUET_COMPRESSION=snappy
TARGET_MAX_FILE_MB=128
PARTITION_BY_DATE_HOUR=true
"""

from __future__ import annotations

import asyncio
import csv
import io
import os
import signal
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

import aiosqlite
import discord
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from discord import app_commands
from discord.ext import commands
from dotenv import load_dotenv

# Only import Azure libs if we intend to use OneLake; handled lazily
AZURE_AVAILABLE = True
try:
    from azure.identity import ClientSecretCredential
    from azure.storage.filedatalake import DataLakeServiceClient
except Exception:  # pragma: no cover
    AZURE_AVAILABLE = False


# ──────────────────────────── ENV & CONFIG ────────────────────────────

load_dotenv()

TOKEN = os.getenv("DISCORD_TOKEN")
if not TOKEN:
    raise SystemExit("Missing DISCORD_TOKEN environment variable. Put it in your .env.")

WATCH_CHANNEL_IDS = {
    int(cid.strip())
    for cid in os.getenv("WATCH_CHANNEL_IDS", "").split(",")
    if cid.strip().isdigit()
}

# OneLake / Fabric configuration (optional)
ONELAKE_ACCOUNT_URL = os.getenv("ONELAKE_ACCOUNT_URL", "https://onelake.dfs.fabric.microsoft.com")
FABRIC_WORKSPACE_FS = os.getenv("FABRIC_WORKSPACE_FS")  # workspace name or GUID
FABRIC_LAKEHOUSE_NAME = os.getenv("FABRIC_LAKEHOUSE_NAME")  # e.g., lh_discord
FABRIC_BASE_DIR = os.getenv("FABRIC_BASE_DIR", "discord/raw")

AZURE_TENANT_ID = os.getenv("AZURE_TENANT_ID")
AZURE_CLIENT_ID = os.getenv("AZURE_CLIENT_ID")
AZURE_CLIENT_SECRET = os.getenv("AZURE_CLIENT_SECRET")

# batching knobs
FLUSH_INTERVAL_SEC = int(os.getenv("FLUSH_INTERVAL_SEC", "20"))
BATCH_MAX_RECORDS = int(os.getenv("BATCH_MAX_RECORDS", "2000"))
PARQUET_COMPRESSION = os.getenv("PARQUET_COMPRESSION", "snappy")
TARGET_MAX_FILE_MB = int(os.getenv("TARGET_MAX_FILE_MB", "128"))
PARTITION_BY_DATE_HOUR = os.getenv("PARTITION_BY_DATE_HOUR", "true").lower() == "true"

ENABLE_ONELAKE = all(
    [
        FABRIC_WORKSPACE_FS,
        FABRIC_LAKEHOUSE_NAME,
        AZURE_TENANT_ID,
        AZURE_CLIENT_ID,
        AZURE_CLIENT_SECRET,
        AZURE_AVAILABLE,
    ]
)

DB_PATH = "archive.db"


# ───────────────────────────── UTILITIES ─────────────────────────────

def utc_iso(dt: Optional[datetime]) -> Optional[str]:
    if not dt:
        return None
    return dt.astimezone(timezone.utc).isoformat()


def now_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def safe_author_name(member: discord.abc.User) -> str:
    # discriminator is deprecated; handle gracefully
    disc = getattr(member, "discriminator", None)
    if disc and disc != "0":
        return f"{member.name}#{disc}"
    return member.name


# ───────────────────────────── DATABASE ──────────────────────────────

class ArchiveDB:
    def __init__(self, path: str):
        self.path = path
        self._conn: Optional[aiosqlite.Connection] = None

    @property
    def conn(self) -> aiosqlite.Connection:
        """Non-optional connection accessor for type-checkers.
        Raises if connect() wasn't called yet.
        """
        if self._conn is None:
            raise RuntimeError("Database connection not initialized. Call connect() first.")
        return self._conn

    async def connect(self) -> None:
        """Open the SQLite connection (once) and ensure schema exists."""
        if self._conn is None:
            self._conn = await aiosqlite.connect(self.path)
            await self._conn.execute("PRAGMA journal_mode=WAL;")
            await self._conn.execute("PRAGMA foreign_keys=ON;")
            await self.create_schema()

    async def close(self):
        if self._conn:
            await self._conn.close()
            self._conn = None

    async def create_schema(self):
        await self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS messages (
                id            INTEGER PRIMARY KEY,
                channel_id    INTEGER NOT NULL,
                guild_id      INTEGER,
                author_id     INTEGER NOT NULL,
                author_name   TEXT,
                content       TEXT,
                created_at    TEXT NOT NULL,
                edited_at     TEXT,
                deleted       INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_messages_channel_created
              ON messages(channel_id, created_at);
            CREATE INDEX IF NOT EXISTS idx_messages_author
              ON messages(author_id);

            CREATE TABLE IF NOT EXISTS attachments (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id   INTEGER NOT NULL,
                url          TEXT NOT NULL,
                filename     TEXT,
                size         INTEGER,
                content_type TEXT,
                FOREIGN KEY(message_id) REFERENCES messages(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS embeds (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id   INTEGER NOT NULL,
                type         TEXT,
                title        TEXT,
                description  TEXT,
                url          TEXT,
                FOREIGN KEY(message_id) REFERENCES messages(id) ON DELETE CASCADE
            );
            """
        )
        await self.conn.commit()

    async def upsert_message(self, m: discord.Message, deleted: int = 0):
        created_iso = utc_iso(m.created_at)
        edited_iso = utc_iso(m.edited_at)
        author_name = safe_author_name(m.author)

        await self.conn.execute(
            """
            INSERT INTO messages (id, channel_id, guild_id, author_id, author_name, content, created_at, edited_at, deleted)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
              channel_id=excluded.channel_id,
              guild_id=excluded.guild_id,
              author_id=excluded.author_id,
              author_name=excluded.author_name,
              content=excluded.content,
              created_at=excluded.created_at,
              edited_at=excluded.edited_at,
              deleted=excluded.deleted
            """,
            (
                m.id,
                m.channel.id,
                getattr(m.guild, "id", None),
                m.author.id,
                author_name,
                m.content,
                created_iso,
                edited_iso,
                deleted,
            ),
        )

        # Clear old attachments/embeds (if re-upserting)
        await self.conn.execute("DELETE FROM attachments WHERE message_id = ?", (m.id,))
        await self.conn.execute("DELETE FROM embeds WHERE message_id = ?", (m.id,))

        for a in m.attachments:
            await self.conn.execute(
                """
                INSERT INTO attachments (message_id, url, filename, size, content_type)
                VALUES (?, ?, ?, ?, ?)
                """,
                (m.id, a.url, a.filename, a.size, a.content_type),
            )

        for e in m.embeds:
            await self.conn.execute(
                """
                INSERT INTO embeds (message_id, type, title, description, url)
                VALUES (?, ?, ?, ?, ?)
                """,
                (m.id, e.type, e.title, e.description, e.url),
            )

        await self.conn.commit()

    async def mark_deleted(self, message_id: int):
        await self.conn.execute("UPDATE messages SET deleted = 1 WHERE id = ?", (message_id,))
        await self.conn.commit()

    async def export_channel_to_csv(self, channel_id: int, path: str) -> int:
        async with self.conn.execute(
            """
            SELECT id, author_name, author_id, content, created_at, edited_at, deleted
            FROM messages
            WHERE channel_id = ?
            ORDER BY datetime(created_at) ASC
            """,
            (channel_id,),
        ) as cursor:
            rows = await cursor.fetchall()

        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["message_id", "author", "author_id", "content", "created_at", "edited_at", "deleted"])
            for r in rows:
                writer.writerow(r)
        return len(rows)

    async def channel_stats(self, channel_id: int) -> Tuple[int, Optional[str], Optional[str]]:
        async with self.conn.execute(
            """
            SELECT COUNT(*), MIN(created_at), MAX(created_at)
            FROM messages WHERE channel_id = ?
            """,
            (channel_id,),
        ) as cursor:
            count, first_ts, last_ts = await cursor.fetchone()
        return count, first_ts, last_ts


# ─────────────────────────── ONE LAKE UPLOADER ───────────────────────────

@dataclass
class BatchBuffer:
    kind: str  # "messages" | "attachments" | "embeds"
    rows: List[dict] = field(default_factory=list)


class OneLakeUploader:
    """
    Batches rows and writes Parquet to OneLake using ADLS Gen2-compatible APIs.
    Partition layout (default):
      <Lakehouse>/Files/<FABRIC_BASE_DIR>/<kind>/dt=YYYY-MM-DD/hour=HH/channel_id=<id>/part-*.parquet
    """

    def __init__(self):
        self.enabled = ENABLE_ONELAKE
        self.flush_interval = FLUSH_INTERVAL_SEC
        self.batch_max_records = BATCH_MAX_RECORDS
        self.parquet_compression = PARQUET_COMPRESSION
        self.partition_by_date_hour = PARTITION_BY_DATE_HOUR

        self._buffers: Dict[str, BatchBuffer] = {
            "messages": BatchBuffer(kind="messages"),
            "attachments": BatchBuffer(kind="attachments"),
            "embeds": BatchBuffer(kind="embeds"),
        }
        self._last_flush_ts = time.time()
        self._task: Optional[asyncio.Task] = None

        if self.enabled:
            cred = ClientSecretCredential(
                tenant_id=AZURE_TENANT_ID,
                client_id=AZURE_CLIENT_ID,
                client_secret=AZURE_CLIENT_SECRET,
            )
            self._svc = DataLakeServiceClient(ONELAKE_ACCOUNT_URL, credential=cred)
            self._fs_client = self._svc.get_file_system_client(FABRIC_WORKSPACE_FS)

    def start(self):
        if self.enabled and not self._task:
            self._task = asyncio.create_task(self._flusher_loop())

    async def stop(self):
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        # final flush
        if self.enabled:
            await self.flush_all()

    def put(self, kind: str, row: dict):
        if not self.enabled:
            return
        buf = self._buffers[kind]
        buf.rows.append(row)

    async def _flusher_loop(self):
        while True:
            await asyncio.sleep(1)
            if not self.enabled:
                continue
            now = time.time()
            big_enough = any(len(b.rows) >= self.batch_max_records for b in self._buffers.values())
            timed_out = (now - self._last_flush_ts) >= self.flush_interval
            if big_enough or timed_out:
                await self.flush_all()
                self._last_flush_ts = now

    async def flush_all(self):
        for kind, buf in self._buffers.items():
            if not buf.rows:
                continue
            await self._flush_one(kind, buf.rows)
            buf.rows.clear()

    async def _flush_one(self, kind: str, rows: List[dict]):
        # convert to DF and split by partitions to build manageable Parquet files
        df = pd.DataFrame(rows)
        if df.empty:
            return

        # Assign dt/hour partitions from created_at if present
        if self.partition_by_date_hour and "created_at" in df.columns:
            ts = pd.to_datetime(df["created_at"], utc=True, errors="coerce")
            df["dt"] = ts.dt.strftime("%Y-%m-%d")
            df["hour"] = ts.dt.strftime("%H")
        else:
            df["dt"] = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            df["hour"] = datetime.now(timezone.utc).strftime("%H")

        # channel partition if available
        if "channel_id" not in df.columns:
            df["channel_id"] = 0

        # group & upload
        for (dt, hour, channel_id), part in df.groupby(["dt", "hour", "channel_id"]):
            subdir = f"{FABRIC_LAKEHOUSE_NAME}/Files/{FABRIC_BASE_DIR}/{kind}/dt={dt}/hour={hour}/channel_id={channel_id}"
            await self._upload_parquet(part, subdir)

    async def _upload_parquet(self, df: pd.DataFrame, subdir: str):
        # Write parquet to memory buffer to avoid disk IO
        table = pa.Table.from_pandas(df, preserve_index=False)
        buf = io.BytesIO()
        pq.write_table(table, buf, compression=self.parquet_compression)
        data = buf.getvalue()

        # chunk if file is too large (rare with these sizes)
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        name = f"part-{ts}-{int(time.time()*1000)}.parquet"
        dir_client = self._fs_client.get_directory_client(subdir)
        file_client = dir_client.get_file_client(name)
        file_client.upload_data(data, overwrite=True)


# ───────────────────────────── BOT SETUP ─────────────────────────────

db = ArchiveDB(DB_PATH)
uploader = OneLakeUploader()

class Archiver(commands.Bot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True
        intents.guilds = True
        intents.messages = True

        super().__init__(command_prefix=commands.when_mentioned_or("!"), intents=intents)
        # Use the built-in self.tree provided by commands.Bot

    async def setup_hook(self):
        await db.connect()
        uploader.start()
        await self.tree.sync()

bot = Archiver()


async def store_everything(message: discord.Message):
    """Store into SQLite and queue for OneLake Parquet."""
    await db.upsert_message(message)

    # Queue for OneLake
    if ENABLE_ONELAKE:
        base = {
            "message_id": int(message.id),
            "channel_id": int(message.channel.id),
            "guild_id": int(getattr(message.guild, "id", 0)) if message.guild else 0,
            "author_id": int(message.author.id),
            "author_name": safe_author_name(message.author),
            "content": message.content,
            "created_at": utc_iso(message.created_at),
            "edited_at": utc_iso(message.edited_at),
            "deleted": 0,
        }
        uploader.put("messages", base)

        # attachments
        for a in message.attachments:
            uploader.put(
                "attachments",
                {
                    "message_id": int(message.id),
                    "channel_id": int(message.channel.id),
                    "url": a.url,
                    "filename": a.filename,
                    "size": int(a.size) if a.size is not None else None,
                    "content_type": a.content_type,
                    "created_at": utc_iso(message.created_at),
                },
            )

        # embeds (basic fields)
        for e in message.embeds:
            uploader.put(
                "embeds",
                {
                    "message_id": int(message.id),
                    "channel_id": int(message.channel.id),
                    "type": e.type,
                    "title": e.title,
                    "description": e.description,
                    "url": e.url,
                    "created_at": utc_iso(message.created_at),
                },
            )


def channel_is_watched(channel_id: int) -> bool:
    return (not WATCH_CHANNEL_IDS) or (channel_id in WATCH_CHANNEL_IDS)


@bot.event
async def on_ready():
    print(f"Logged in as {bot.user} (id={bot.user.id})")
    if WATCH_CHANNEL_IDS:
        print(f"Watching channels: {', '.join(str(c) for c in WATCH_CHANNEL_IDS)}")
    if ENABLE_ONELAKE:
        print("OneLake uploader: ENABLED")
    else:
        print("OneLake uploader: DISABLED (set Fabric env vars to enable)")


@bot.event
async def on_message(message: discord.Message):
    if message.author.id == bot.user.id:
        return
    if channel_is_watched(message.channel.id):
        await store_everything(message)
    await bot.process_commands(message)


@bot.event
async def on_message_edit(before: discord.Message, after: discord.Message):
    if channel_is_watched(after.channel.id):
        await store_everything(after)


@bot.event
async def on_message_delete(message: discord.Message):
    if channel_is_watched(message.channel.id):
        await db.mark_deleted(message.id)
        if ENABLE_ONELAKE:
            uploader.put(
                "messages",
                {
                    "message_id": int(message.id),
                    "channel_id": int(message.channel.id),
                    "guild_id": int(getattr(message.guild, "id", 0)) if message.guild else 0,
                    "author_id": int(getattr(message.author, "id", 0)) if message.author else 0,
                    "author_name": safe_author_name(message.author) if message.author else None,
                    "content": None,
                    "created_at": utc_iso(message.created_at) if hasattr(message, "created_at") else now_utc_iso(),
                    "edited_at": None,
                    "deleted": 1,
                },
            )


# ──────────────────────────── SLASH COMMANDS ────────────────────────────

@bot.tree.command(name="backfill", description="Backfill historical messages for this channel")
@app_commands.describe(limit="How many recent messages to fetch (default 1000)")
async def backfill(interaction: discord.Interaction, limit: Optional[int] = 1000):
    await interaction.response.defer(thinking=True, ephemeral=True)
    channel = interaction.channel
    if not isinstance(channel, (discord.TextChannel, discord.Thread)):
        return await interaction.followup.send("Run this in a text channel or thread.", ephemeral=True)

    fetched = 0
    try:
        async for msg in channel.history(limit=limit, oldest_first=True):
            await db.upsert_message(msg)
            # also push to OneLake batches
            if ENABLE_ONELAKE and channel_is_watched(channel.id):
                await store_everything(msg)
            fetched += 1
    except discord.Forbidden:
        return await interaction.followup.send("I need 'Read Message History' permission here.", ephemeral=True)

    await interaction.followup.send(f"Backfilled {fetched} messages in #{channel.name}.", ephemeral=True)


@bot.tree.command(name="export", description="Export this channel's archived messages to CSV")
async def export(interaction: discord.Interaction):
    await interaction.response.defer(thinking=True, ephemeral=True)
    channel = interaction.channel
    if not isinstance(channel, (discord.TextChannel, discord.Thread)):
        return await interaction.followup.send("Run this in a text channel or thread.", ephemeral=True)

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    filename = f"export_{channel.id}_{timestamp}.csv"
    count = await db.export_channel_to_csv(channel.id, filename)

    if count == 0:
        return await interaction.followup.send("No archived messages for this channel yet.", ephemeral=True)

    await interaction.followup.send(content=f"Exported {count} messages.", file=discord.File(filename), ephemeral=True)


@bot.tree.command(name="stats", description="Show archive stats for this channel")
async def stats(interaction: discord.Interaction):
    channel = interaction.channel
    if not isinstance(channel, (discord.TextChannel, discord.Thread)):
        return await interaction.response.send_message("Run this in a text channel or thread.", ephemeral=True)

    count, first_ts, last_ts = await db.channel_stats(channel.id)
    if count == 0:
        await interaction.response.send_message("No archived messages yet.", ephemeral=True)
    else:
        await interaction.response.send_message(
            f"Messages: **{count}**\nFirst: {first_ts}\nLatest: {last_ts}",
            ephemeral=True,
        )


# ───────────────────────────── RUN / SHUTDOWN ─────────────────────────────

async def _graceful_shutdown():
    # Flush any pending OneLake batches and close DB
    try:
        if ENABLE_ONELAKE:
            await uploader.flush_all()
    except Exception as e:  # pragma: no cover
        print(f"[shutdown] uploader flush error: {e}", file=sys.stderr)
    try:
        await db.close()
    except Exception as e:  # pragma: no cover
        print(f"[shutdown] db close error: {e}", file=sys.stderr)


if __name__ == "__main__":
    try:
        bot.run(TOKEN)
    finally:
        try:
            asyncio.run(_graceful_shutdown())
        except Exception:
            pass