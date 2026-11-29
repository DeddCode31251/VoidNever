"""
VoidNever is a discord bot designed for moderation reasons.
Made by deadcode

https://github.com/DeddCode31251/VoidNever
"""

"""
Features
* Live leaderboard (top 50) in a channel named "ranking", edited in place every 10 minutes
* 10 cyber-security levels / titles (+ optional auto Discord roles for each title)
* Owner-only point management (add / remove / set / reset)
* Task system: create a task, award its points to whoever solves it
  (manually by you, or automatically when someone submits the correct flag)
* Everything is stored in SQLite (cyberrank.db) and works per-server
"""

import asyncio
import hashlib
import hmac
import logging
import os
import time
from dataclasses import dataclass
from typing import Optional

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands, tasks
from dotenv import load_dotenv

load_dotenv()


#  CONFIG  (edit freely)

TOKEN = os.getenv("DISCORD_TOKEN")
GUILD_ID = int(os.getenv("GUILD_ID") or 0) or None          # optional: instant slash-command sync
EXTRA_OWNER_IDS = {                                          # optional: extra user IDs allowed to run owner commands
    int(x) for x in os.getenv("OWNER_IDS", "").replace(" ", "").split(",") if x
}
DB_PATH = os.getenv("DB_PATH", "cyberrank.db")

RANKING_CHANNEL_NAME = "ranking"     # channel that shows the leaderboard
LEADERBOARD_SIZE = 50                # how many users to show
REFRESH_MINUTES = 10                 # auto-refresh interval
AUTO_CREATE_CHANNEL = True           # create #ranking if it does not exist
AUTO_ROLES = True                    # give members a Discord role matching their current title
LEVELUP_CHANNEL_NAME = "level-ups"   # level-up announcements go here if the channel exists (None = disabled)

log = logging.getLogger("cyberrank")



#  LEVELS & TITLES

@dataclass(frozen=True)
class Level:
    number: int
    title: str
    emoji: str
    min_points: int
    color: int


LEVELS = [
    Level(1, "Script Kiddie", "🐣", 0, 0x95A5A6),
    Level(2, "Packet Sniffer", "📡", 100, 0x3498DB),
    Level(3, "Bug Hunter", "🐛", 250, 0x1ABC9C),
    Level(4, "Security Analyst", "🔍", 500, 0x2ECC71),
    Level(5, "Pentester", "🗡️", 900, 0xF1C40F),
    Level(6, "Red Teamer", "🔴", 1400, 0xE67E22),
    Level(7, "Exploit Developer", "💣", 2100, 0xE74C3C),
    Level(8, "Threat Hunter", "🦅", 3000, 0x9B59B6),
    Level(9, "Security Architect", "🏛️", 4200, 0x8E44AD),
    Level(10, "Zero-Day Legend", "👑", 6000, 0xFFD700),
]


def get_level(points: int) -> Level:
    for lvl in reversed(LEVELS):
        if points >= lvl.min_points:
            return lvl
    return LEVELS[0]


def next_level(lvl: Level) -> Optional[Level]:
    return LEVELS[lvl.number] if lvl.number < len(LEVELS) else None


def progress_bar(points: int, size: int = 12) -> str:
    lvl = get_level(points)
    nxt = next_level(lvl)
    if nxt is None:
        return "█" * size + "  MAX LEVEL"
    ratio = (points - lvl.min_points) / (nxt.min_points - lvl.min_points)
    filled = int(ratio * size)
    return "█" * filled + "░" * (size - filled) + f"  {points:,}/{nxt.min_points:,}"


def role_name(lvl: Level) -> str:
    return f"{lvl.emoji} {lvl.title}"


TITLE_ROLE_NAMES = {role_name(l) for l in LEVELS}


def hash_flag(flag: str) -> str:
    return hashlib.sha256(flag.strip().encode("utf-8")).hexdigest()



#  DATABASE

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    guild_id   INTEGER NOT NULL,
    user_id    INTEGER NOT NULL,
    points     INTEGER NOT NULL DEFAULT 0,
    updated_at REAL    NOT NULL DEFAULT 0,
    PRIMARY KEY (guild_id, user_id)
);
CREATE TABLE IF NOT EXISTS tasks (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    guild_id    INTEGER NOT NULL,
    title       TEXT    NOT NULL,
    description TEXT    NOT NULL DEFAULT '',
    points      INTEGER NOT NULL,
    flag_hash   TEXT,
    status      TEXT    NOT NULL DEFAULT 'open',
    created_by  INTEGER NOT NULL,
    created_at  REAL    NOT NULL
);
CREATE TABLE IF NOT EXISTS solves (
    task_id   INTEGER NOT NULL,
    user_id   INTEGER NOT NULL,
    solved_at REAL    NOT NULL,
    PRIMARY KEY (task_id, user_id)
);
CREATE TABLE IF NOT EXISTS leaderboard (
    guild_id   INTEGER PRIMARY KEY,
    channel_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL
);
"""


class Database:
    def __init__(self, path: str):
        self.path = path
        self.conn: Optional[aiosqlite.Connection] = None
        self.lock = asyncio.Lock()

    async def connect(self):
        self.conn = await aiosqlite.connect(self.path)
        self.conn.row_factory = aiosqlite.Row
        await self.conn.executescript(SCHEMA)
        await self.conn.commit()

    async def close(self):
        if self.conn:
            await self.conn.close()

    # ── points ────────────────────────────────────────────────────────────────
    async def get_points(self, guild_id: int, user_id: int) -> int:
        async with self.conn.execute(
            "SELECT points FROM users WHERE guild_id=? AND user_id=?", (guild_id, user_id)
        ) as cur:
            row = await cur.fetchone()
        return row["points"] if row else 0

    async def _write_points(self, guild_id: int, user_id: int, points: int):
        await self.conn.execute(
            "INSERT INTO users (guild_id, user_id, points, updated_at) VALUES (?,?,?,?) "
            "ON CONFLICT(guild_id, user_id) DO UPDATE SET "
            "points=excluded.points, updated_at=excluded.updated_at",
            (guild_id, user_id, points, time.time()),
        )
        await self.conn.commit()

    async def change_points(self, guild_id: int, user_id: int, delta: int) -> tuple[int, int]:
        async with self.lock:
            old = await self.get_points(guild_id, user_id)
            new = max(0, old + delta)
            await self._write_points(guild_id, user_id, new)
            return old, new

    async def set_points(self, guild_id: int, user_id: int, value: int) -> tuple[int, int]:
        async with self.lock:
            old = await self.get_points(guild_id, user_id)
            new = max(0, value)
            await self._write_points(guild_id, user_id, new)
            return old, new

    async def top(self, guild_id: int, limit: int) -> list[tuple[int, int]]:
        async with self.conn.execute(
            "SELECT user_id, points FROM users WHERE guild_id=? AND points>0 "
            "ORDER BY points DESC, updated_at ASC LIMIT ?",
            (guild_id, limit),
        ) as cur:
            rows = await cur.fetchall()
        return [(r["user_id"], r["points"]) for r in rows]

    async def get_rank(self, guild_id: int, user_id: int) -> tuple[Optional[int], int]:
        async with self.conn.execute(
            "SELECT points, updated_at FROM users WHERE guild_id=? AND user_id=?", (guild_id, user_id)
        ) as cur:
            me = await cur.fetchone()
        async with self.conn.execute(
            "SELECT COUNT(*) AS n FROM users WHERE guild_id=? AND points>0", (guild_id,)
        ) as cur:
            total = (await cur.fetchone())["n"]
        if not me or me["points"] <= 0:
            return None, total
        async with self.conn.execute(
            "SELECT COUNT(*) AS n FROM users WHERE guild_id=? AND points>0 AND "
            "(points>? OR (points=? AND updated_at<?))",
            (guild_id, me["points"], me["points"], me["updated_at"]),
        ) as cur:
            ahead = (await cur.fetchone())["n"]
        return ahead + 1, total

    async def all_user_ids(self, guild_id: int) -> list[int]:
        async with self.conn.execute("SELECT user_id FROM users WHERE guild_id=?", (guild_id,)) as cur:
            return [r["user_id"] for r in await cur.fetchall()]

    async def reset_guild(self, guild_id: int):
        async with self.lock:
            await self.conn.execute("DELETE FROM users WHERE guild_id=?", (guild_id,))
            await self.conn.execute(
                "DELETE FROM solves WHERE task_id IN (SELECT id FROM tasks WHERE guild_id=?)", (guild_id,)
            )
            await self.conn.commit()

    # ── tasks ─────────────────────────────────────────────────────────────────
    async def create_task(self, guild_id, title, description, points, flag_hash, created_by) -> int:
        cur = await self.conn.execute(
            "INSERT INTO tasks (guild_id, title, description, points, flag_hash, created_by, created_at) "
            "VALUES (?,?,?,?,?,?,?)",
            (guild_id, title, description, points, flag_hash, created_by, time.time()),
        )
        await self.conn.commit()
        return cur.lastrowid

    async def get_task(self, guild_id: int, task_id: int):
        async with self.conn.execute(
            "SELECT * FROM tasks WHERE id=? AND guild_id=?", (task_id, guild_id)
        ) as cur:
            return await cur.fetchone()

    async def open_tasks(self, guild_id: int):
        async with self.conn.execute(
            "SELECT t.*, (SELECT COUNT(*) FROM solves s WHERE s.task_id=t.id) AS solves "
            "FROM tasks t WHERE t.guild_id=? AND t.status='open' ORDER BY t.id",
            (guild_id,),
        ) as cur:
            return await cur.fetchall()

    async def close_task(self, guild_id: int, task_id: int) -> bool:
        cur = await self.conn.execute(
            "UPDATE tasks SET status='closed' WHERE id=? AND guild_id=? AND status='open'",
            (task_id, guild_id),
        )
        await self.conn.commit()
        return cur.rowcount > 0

    async def has_solved(self, task_id: int, user_id: int) -> bool:
        async with self.conn.execute(
            "SELECT 1 FROM solves WHERE task_id=? AND user_id=?", (task_id, user_id)
        ) as cur:
            return await cur.fetchone() is not None

    async def record_solve(self, task_id: int, user_id: int) -> bool:
        """True if this is a NEW solve, False if the user already solved the task."""
        cur = await self.conn.execute(
            "INSERT OR IGNORE INTO solves (task_id, user_id, solved_at) VALUES (?,?,?)",
            (task_id, user_id, time.time()),
        )
        await self.conn.commit()
        return cur.rowcount == 1

    # ── leaderboard message ───────────────────────────────────────────────────
    async def get_leaderboard(self, guild_id: int):
        async with self.conn.execute("SELECT * FROM leaderboard WHERE guild_id=?", (guild_id,)) as cur:
            return await cur.fetchone()

    async def save_leaderboard(self, guild_id: int, channel_id: int, message_id: int):
        await self.conn.execute(
            "INSERT INTO leaderboard (guild_id, channel_id, message_id) VALUES (?,?,?) "
            "ON CONFLICT(guild_id) DO UPDATE SET channel_id=excluded.channel_id, message_id=excluded.message_id",
            (guild_id, channel_id, message_id),
        )
        await self.conn.commit()



#  BOT

MEDALS = {1: "🥇", 2: "🥈", 3: "🥉"}


class CyberRankBot(commands.Bot):
    def __init__(self):
        super().__init__(command_prefix=commands.when_mentioned, intents=discord.Intents.default())
        self.db = Database(DB_PATH)

    async def setup_hook(self):
        await self.db.connect()
        self.tree.add_command(points_group)
        self.tree.add_command(task_group)
        if GUILD_ID:  # instant sync for your server
            guild_obj = discord.Object(id=GUILD_ID)
            self.tree.copy_global_to(guild=guild_obj)
            await self.tree.sync(guild=guild_obj)
        else:         # global sync (can take a while to appear the first time)
            await self.tree.sync()
        refresh_loop.start()

    async def close(self):
        await self.db.close()
        await super().close()

    # ── ranking channel + leaderboard ─────────────────────────────────────────
    async def get_ranking_channel(self, guild: discord.Guild) -> Optional[discord.TextChannel]:
        channel = discord.utils.get(guild.text_channels, name=RANKING_CHANNEL_NAME)
        if channel or not AUTO_CREATE_CHANNEL:
            return channel
        overwrites = {
            guild.default_role: discord.PermissionOverwrite(
                view_channel=True, send_messages=False, add_reactions=False
            ),
            guild.me: discord.PermissionOverwrite(
                view_channel=True, send_messages=True, embed_links=True, read_message_history=True
            ),
        }
        try:
            return await guild.create_text_channel(
                RANKING_CHANNEL_NAME,
                overwrites=overwrites,
                topic="🏆 Live cyber-security leaderboard - updated automatically.",
                reason="CyberRank leaderboard channel",
            )
        except discord.HTTPException as e:
            log.warning("Could not create #%s in %s: %s", RANKING_CHANNEL_NAME, guild.name, e)
            return None

    def build_embeds(self, rows: list[tuple[int, int]]) -> list[discord.Embed]:
        now = discord.utils.utcnow()
        footer = f"🔄 Auto-refreshes every {REFRESH_MINUTES} minutes • Top {LEADERBOARD_SIZE}"
        title = f"🏆 CYBER SECURITY HALL OF FAME — TOP {LEADERBOARD_SIZE}"

        if not rows:
            e = discord.Embed(
                title=title,
                description="No one has points yet.\nSolve tasks and climb the ranks! 💻",
                color=0x00FF9C,
                timestamp=now,
            )
            e.set_footer(text=footer)
            return [e]

        lines = []
        for i, (uid, pts) in enumerate(rows, 1):
            lvl = get_level(pts)
            prefix = MEDALS.get(i, f"`{i:>2}.`")
            lines.append(f"{prefix} <@{uid}> — **{pts:,}** pts • {lvl.emoji} L{lvl.number} *{lvl.title}*")

        embeds = []
        for idx, start in enumerate(range(0, len(lines), 25)):
            e = discord.Embed(description="\n".join(lines[start:start + 25]), color=0x00FF9C)
            if idx == 0:
                e.title = title
            embeds.append(e)
        embeds[-1].timestamp = now
        embeds[-1].set_footer(text=footer)
        return embeds

    async def update_leaderboard(self, guild: discord.Guild):
        channel = await self.get_ranking_channel(guild)
        if channel is None:
            return
        rows = await self.db.top(guild.id, LEADERBOARD_SIZE)
        embeds = self.build_embeds(rows)

        saved = await self.db.get_leaderboard(guild.id)
        if saved and saved["channel_id"] == channel.id:
            try:
                msg = await channel.fetch_message(saved["message_id"])
                await msg.edit(content=None, embeds=embeds)
                return
            except discord.NotFound:
                pass  # message was deleted -> post a fresh one

        msg = await channel.send(embeds=embeds)
        await self.db.save_leaderboard(guild.id, channel.id, msg.id)

    # ── titles as Discord roles ───────────────────────────────────────────────
    async def sync_title_role(self, guild: discord.Guild, user_id: int, points: int):
        if not AUTO_ROLES:
            return
        member = guild.get_member(user_id)
        if member is None:
            try:
                member = await guild.fetch_member(user_id)
            except discord.HTTPException:
                return
        try:
            target = None
            if points > 0:
                lvl = get_level(points)
                target = discord.utils.get(guild.roles, name=role_name(lvl))
                if target is None:
                    target = await guild.create_role(
                        name=role_name(lvl), colour=discord.Colour(lvl.color), reason="CyberRank title role"
                    )
            to_remove = [r for r in member.roles if r.name in TITLE_ROLE_NAMES and r != target]
            if to_remove:
                await member.remove_roles(*to_remove, reason="CyberRank title update")
            if target and target not in member.roles:
                await member.add_roles(target, reason="CyberRank title update")
        except discord.HTTPException as e:
            log.warning("Role sync failed for %s: %s", user_id, e)

    # ── point operations ──────────────────────────────────────────────────────
    async def after_points_change(self, guild: discord.Guild, user_id: int, old: int, new: int):
        await self.sync_title_role(guild, user_id, new)
        old_lvl, new_lvl = get_level(old), get_level(new)
        if LEVELUP_CHANNEL_NAME and new_lvl.number > old_lvl.number:
            channel = discord.utils.get(guild.text_channels, name=LEVELUP_CHANNEL_NAME)
            if channel:
                embed = discord.Embed(
                    title="⬆️ LEVEL UP!",
                    description=f"<@{user_id}> is now {new_lvl.emoji} **{new_lvl.title}** (Level {new_lvl.number})",
                    color=new_lvl.color,
                )
                try:
                    await channel.send(
                        embed=embed, allowed_mentions=discord.AllowedMentions.none()
                    )
                except discord.HTTPException:
                    pass

    async def add_points(self, guild: discord.Guild, user_id: int, delta: int) -> tuple[int, int]:
        old, new = await self.db.change_points(guild.id, user_id, delta)
        await self.after_points_change(guild, user_id, old, new)
        return old, new

    async def set_points(self, guild: discord.Guild, user_id: int, value: int) -> tuple[int, int]:
        old, new = await self.db.set_points(guild.id, user_id, value)
        await self.after_points_change(guild, user_id, old, new)
        return old, new


bot = CyberRankBot()



#  EVENTS / LOOPS

@tasks.loop(minutes=REFRESH_MINUTES)
async def refresh_loop():
    for guild in bot.guilds:
        try:
            await bot.update_leaderboard(guild)
        except Exception:
            log.exception("Leaderboard refresh failed for guild %s", guild.id)


@refresh_loop.before_loop
async def _before_refresh():
    await bot.wait_until_ready()


@bot.event
async def on_ready():
    log.info("Logged in as %s (%s) - %d server(s)", bot.user, bot.user.id, len(bot.guilds))


@bot.event
async def on_guild_join(guild: discord.Guild):
    try:
        await bot.update_leaderboard(guild)
    except Exception:
        log.exception("Initial leaderboard failed for guild %s", guild.id)


@bot.tree.error
async def on_app_command_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
    if isinstance(error, app_commands.CheckFailure):
        msg = str(error) or "⛔ You can't use this command."
    elif isinstance(error, app_commands.CommandOnCooldown):
        msg = f"⏳ Slow down! Try again in {error.retry_after:.0f}s."
    else:
        log.error("Command error", exc_info=error)
        msg = "⚠️ Something went wrong. Please try again."
    try:
        if interaction.response.is_done():
            await interaction.followup.send(msg, ephemeral=True)
        else:
            await interaction.response.send_message(msg, ephemeral=True)
    except discord.HTTPException:
        pass



#  HELPERS

def is_bot_owner(interaction: discord.Interaction) -> bool:
    g = interaction.guild
    return interaction.user.id in EXTRA_OWNER_IDS or (g is not None and interaction.user.id == g.owner_id)


def owner_only():
    async def predicate(interaction: discord.Interaction) -> bool:
        if is_bot_owner(interaction):
            return True
        raise app_commands.CheckFailure("⛔ Only the server owner can use this command.")

    return app_commands.check(predicate)


def change_embed(title: str, user: discord.abc.User, old: int, new: int,
                 color: int, reason: Optional[str] = None) -> discord.Embed:
    lo, ln = get_level(old), get_level(new)
    e = discord.Embed(title=title, color=color)
    e.description = f"{user.mention}\n**{old:,} → {new:,}** pts (`{new - old:+,}`)"
    if ln.number > lo.number:
        e.add_field(name="⬆️ Level up!", value=f"{ln.emoji} **{ln.title}** (Level {ln.number})", inline=False)
    elif ln.number < lo.number:
        e.add_field(name="⬇️ Level down", value=f"{ln.emoji} **{ln.title}** (Level {ln.number})", inline=False)
    else:
        e.add_field(name="Title", value=f"{ln.emoji} {ln.title} (Level {ln.number})", inline=False)
    if reason:
        e.add_field(name="Reason", value=reason[:1000], inline=False)
    return e


async def task_autocomplete(interaction: discord.Interaction, current: str) -> list[app_commands.Choice[int]]:
    rows = await bot.db.open_tasks(interaction.guild_id)
    cur = current.lower().lstrip("#")
    out = []
    for r in rows:
        if cur in r["title"].lower() or cur in str(r["id"]):
            out.append(app_commands.Choice(name=f"#{r['id']} · {r['title']} ({r['points']} pts)"[:100], value=r["id"]))
    return out[:25]



#  /points  (owner only)

points_group = app_commands.Group(name="points", description="Manage user points (owner only)", guild_only=True)


async def _reject_bot(interaction: discord.Interaction, user: discord.Member) -> bool:
    if user.bot:
        await interaction.response.send_message("🤖 Bots can't earn points.", ephemeral=True)
        return True
    return False


@points_group.command(name="add", description="Add points to a user")
@app_commands.describe(user="Who gets the points", amount="How many points", reason="Optional reason")
@owner_only()
async def points_add(interaction: discord.Interaction, user: discord.Member,
                     amount: app_commands.Range[int, 1, 1_000_000], reason: Optional[str] = None):
    if await _reject_bot(interaction, user):
        return
    await interaction.response.defer()
    old, new = await bot.add_points(interaction.guild, user.id, amount)
    await interaction.followup.send(embed=change_embed("➕ Points added", user, old, new, 0x2ECC71, reason))


@points_group.command(name="remove", description="Remove points from a user")
@app_commands.describe(user="Who loses the points", amount="How many points", reason="Optional reason")
@owner_only()
async def points_remove(interaction: discord.Interaction, user: discord.Member,
                        amount: app_commands.Range[int, 1, 1_000_000], reason: Optional[str] = None):
    if await _reject_bot(interaction, user):
        return
    await interaction.response.defer()
    old, new = await bot.add_points(interaction.guild, user.id, -amount)
    await interaction.followup.send(embed=change_embed("➖ Points removed", user, old, new, 0xE74C3C, reason))


@points_group.command(name="set", description="Set a user's points to an exact value")
@app_commands.describe(user="The user", amount="New total points")
@owner_only()
async def points_set(interaction: discord.Interaction, user: discord.Member,
                     amount: app_commands.Range[int, 0, 10_000_000]):
    if await _reject_bot(interaction, user):
        return
    await interaction.response.defer()
    old, new = await bot.set_points(interaction.guild, user.id, amount)
    await interaction.followup.send(embed=change_embed("✏️ Points set", user, old, new, 0x3498DB))


@points_group.command(name="reset", description="Reset one user's points to 0")
@app_commands.describe(user="The user to reset")
@owner_only()
async def points_reset(interaction: discord.Interaction, user: discord.Member):
    if await _reject_bot(interaction, user):
        return
    await interaction.response.defer()
    old, new = await bot.set_points(interaction.guild, user.id, 0)
    await interaction.followup.send(embed=change_embed("🧹 Points reset", user, old, new, 0x95A5A6))


class ConfirmView(discord.ui.View):
    def __init__(self, owner_id: int):
        super().__init__(timeout=30)
        self.owner_id = owner_id
        self.confirmed = False

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.owner_id:
            await interaction.response.send_message("This isn't for you.", ephemeral=True)
            return False
        return True

    @discord.ui.button(label="Yes, wipe everything", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.confirmed = True
        await interaction.response.defer()
        self.stop()

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()
        self.stop()


@points_group.command(name="resetall", description="⚠️ Wipe ALL points and solve history in this server")
@owner_only()
async def points_resetall(interaction: discord.Interaction):
    guild = interaction.guild
    view = ConfirmView(interaction.user.id)
    await interaction.response.send_message(
        "⚠️ This will wipe **everyone's** points and solve history. Are you sure?", view=view, ephemeral=True
    )
    await view.wait()
    if not view.confirmed:
        await interaction.edit_original_response(content="Cancelled.", view=None)
        return

    await interaction.edit_original_response(content="🧹 Wiping data…", view=None)
    user_ids = await bot.db.all_user_ids(guild.id)
    await bot.db.reset_guild(guild.id)
    for uid in user_ids:
        await bot.sync_title_role(guild, uid, 0)
    await bot.update_leaderboard(guild)
    await interaction.edit_original_response(content="✅ All points have been reset.")



#  /task

task_group = app_commands.Group(name="task", description="Tasks & challenges", guild_only=True)


def task_embed(task_id: int, title: str, desc: str, points: int, has_flag: bool) -> discord.Embed:
    e = discord.Embed(title=f"🎯 Task #{task_id}: {title}", description=desc or "No description.", color=0x00D4FF)
    e.add_field(name="Reward", value=f"**{points:,}** pts", inline=True)
    if has_flag:
        e.add_field(name="How to solve", value=f"Submit the flag with `/task submit task_id:{task_id} flag:...`", inline=False)
    else:
        e.add_field(name="How to solve", value="Solve it and show the owner — points are awarded manually.", inline=False)
    return e


@task_group.command(name="create", description="Create a new task (owner only)")
@app_commands.describe(
    title="Task title",
    points="Points awarded to each solver",
    description="What needs to be done",
    flag="Optional secret flag — lets users auto-solve with /task submit",
)
@owner_only()
async def task_create(interaction: discord.Interaction, title: str,
                      points: app_commands.Range[int, 1, 100_000],
                      description: Optional[str] = None, flag: Optional[str] = None):
    title = title.strip()[:100]
    desc = (description or "").strip()[:1500]
    flag_hash = hash_flag(flag) if flag and flag.strip() else None

    task_id = await bot.db.create_task(interaction.guild_id, title, desc, points, flag_hash, interaction.user.id)
    await interaction.response.send_message(
        f"✅ Task **#{task_id}** created" + (" with a hidden flag 🚩" if flag_hash else "") + ".", ephemeral=True
    )
    try:
        await interaction.channel.send(embed=task_embed(task_id, title, desc, points, bool(flag_hash)))
    except (discord.HTTPException, AttributeError):
        await interaction.followup.send("⚠️ I couldn't post the announcement in this channel.", ephemeral=True)


@task_group.command(name="award", description="Give a user the points of a task they solved (owner only)")
@app_commands.describe(task_id="The task", user="Who solved it")
@app_commands.autocomplete(task_id=task_autocomplete)
@owner_only()
async def task_award(interaction: discord.Interaction, task_id: int, user: discord.Member):
    task = await bot.db.get_task(interaction.guild_id, task_id)
    if not task:
        await interaction.response.send_message("❌ Task not found.", ephemeral=True)
        return
    if await _reject_bot(interaction, user):
        return
    if not await bot.db.record_solve(task_id, user.id):
        await interaction.response.send_message(f"⚠️ {user.mention} already received points for this task.", ephemeral=True)
        return

    await interaction.response.defer()
    old, new = await bot.add_points(interaction.guild, user.id, task["points"])
    embed = change_embed(f"🏁 Task #{task_id} solved — {task['title']}", user, old, new, 0x00D4FF)
    await interaction.followup.send(embed=embed)


@task_group.command(name="close", description="Close a task so nobody else can solve it (owner only)")
@app_commands.describe(task_id="The task to close")
@app_commands.autocomplete(task_id=task_autocomplete)
@owner_only()
async def task_close(interaction: discord.Interaction, task_id: int):
    if await bot.db.close_task(interaction.guild_id, task_id):
        await interaction.response.send_message(f"🔒 Task **#{task_id}** is now closed.")
    else:
        await interaction.response.send_message("❌ Task not found or already closed.", ephemeral=True)


@task_group.command(name="list", description="Show all open tasks")
async def task_list(interaction: discord.Interaction):
    rows = await bot.db.open_tasks(interaction.guild_id)
    if not rows:
        await interaction.response.send_message("📭 No open tasks right now.", ephemeral=True)
        return
    e = discord.Embed(title="🎯 Open Tasks", color=0x00D4FF)
    for r in rows[:25]:
        how = "🚩 `/task submit`" if r["flag_hash"] else "👤 owner-verified"
        desc = (r["description"] or "No description.")[:200]
        e.add_field(
            name=f"#{r['id']} · {r['title']} — {r['points']:,} pts"[:256],
            value=f"{desc}\n👥 {r['solves']} solved • {how}",
            inline=False,
        )
    await interaction.response.send_message(embed=e)


@task_group.command(name="submit", description="Submit a flag to solve a task")
@app_commands.describe(task_id="The task", flag="Your flag")
@app_commands.autocomplete(task_id=task_autocomplete)
@app_commands.checks.cooldown(1, 5.0, key=lambda i: (i.guild_id, i.user.id))
async def task_submit(interaction: discord.Interaction, task_id: int, flag: str):
    task = await bot.db.get_task(interaction.guild_id, task_id)
    if not task or task["status"] != "open":
        await interaction.response.send_message("❌ That task doesn't exist or is closed.", ephemeral=True)
        return
    if not task["flag_hash"]:
        await interaction.response.send_message("ℹ️ This task has no flag — the owner awards points manually.", ephemeral=True)
        return
    if await bot.db.has_solved(task_id, interaction.user.id):
        await interaction.response.send_message("✅ You already solved this task.", ephemeral=True)
        return
    if not hmac.compare_digest(hash_flag(flag), task["flag_hash"]):
        await interaction.response.send_message("❌ Wrong flag. Keep hacking!", ephemeral=True)
        return
    if not await bot.db.record_solve(task_id, interaction.user.id):
        await interaction.response.send_message("✅ You already solved this task.", ephemeral=True)
        return

    await interaction.response.defer(ephemeral=True)
    old, new = await bot.add_points(interaction.guild, interaction.user.id, task["points"])
    lvl = get_level(new)
    await interaction.followup.send(
        f"🎉 Correct! **+{task['points']:,}** pts — you now have **{new:,}** pts ({lvl.emoji} {lvl.title}).",
        ephemeral=True,
    )
    try:
        await interaction.channel.send(
            f"🚩 {interaction.user.mention} solved **{task['title']}** (+{task['points']:,} pts)!",
            allowed_mentions=discord.AllowedMentions.none(),
        )
    except (discord.HTTPException, AttributeError):
        pass



#  General commands

@bot.tree.command(name="rank", description="Show your (or someone's) rank, level and title")
@app_commands.describe(user="Leave empty to see your own")
@app_commands.guild_only()
async def rank_cmd(interaction: discord.Interaction, user: Optional[discord.Member] = None):
    user = user or interaction.user
    pts = await bot.db.get_points(interaction.guild_id, user.id)
    rank, total = await bot.db.get_rank(interaction.guild_id, user.id)
    lvl = get_level(pts)
    nxt = next_level(lvl)

    e = discord.Embed(title=f"{lvl.emoji} {user.display_name}", color=lvl.color)
    e.set_thumbnail(url=user.display_avatar.url)
    e.add_field(name="Title", value=f"**{lvl.title}** (Level {lvl.number})", inline=True)
    e.add_field(name="Points", value=f"**{pts:,}**", inline=True)
    e.add_field(name="Rank", value=f"#{rank} of {total}" if rank else "Unranked", inline=True)
    e.add_field(name="Progress", value=f"`{progress_bar(pts)}`", inline=False)
    if nxt:
        e.set_footer(text=f"{nxt.min_points - pts:,} pts to {nxt.emoji} {nxt.title}")
    await interaction.response.send_message(embed=e)


@bot.tree.command(name="levels", description="Show all levels and titles")
@app_commands.guild_only()
async def levels_cmd(interaction: discord.Interaction):
    lines = [f"{l.emoji} **L{l.number} — {l.title}** · from `{l.min_points:,}` pts" for l in LEVELS]
    e = discord.Embed(title="🛡️ Cyber Security Levels", description="\n".join(lines), color=0x00FF9C)
    await interaction.response.send_message(embed=e)


@bot.tree.command(name="refresh_ranking", description="Force-refresh the leaderboard now (owner only)")
@app_commands.guild_only()
@owner_only()
async def refresh_ranking(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    await bot.update_leaderboard(interaction.guild)
    ch = discord.utils.get(interaction.guild.text_channels, name=RANKING_CHANNEL_NAME)
    await interaction.followup.send(f"🔄 Leaderboard refreshed in {ch.mention if ch else '#' + RANKING_CHANNEL_NAME}.", ephemeral=True)


if __name__ == "__main__":
    if not TOKEN:
        raise SystemExit("❌ DISCORD_TOKEN is missing. Put it in a .env file (see .env.example).")
    bot.run(TOKEN)
