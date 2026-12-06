import asyncio
import datetime
import io
import math
import os
import random
import re
from collections import deque
from decimal import Decimal, InvalidOperation
from typing import Literal, Optional

import aiohttp
import asyncpg
import discord
from aiohttp import web
from discord import app_commands
from discord.ext import commands, tasks
from dotenv import load_dotenv

load_dotenv()


def env_int(name: str) -> int:
    return int(os.getenv(name, "0") or 0)


TOKEN = os.getenv("DISCORD_TOKEN")
DATABASE_URL = (os.getenv("DATABASE_URL") or "").strip()
GUILD_ID = env_int("GUILD_ID")
STAFF_ROLE_ID = env_int("STAFF_ROLE_ID")
CATEGORY_ID = env_int("TICKET_CATEGORY_ID")
SLOT_CATEGORY_ID = env_int("SLOT_CATEGORY_ID")
SLOT_TICKET_CATEGORY_ID = env_int("SLOT_TICKET_CATEGORY_ID")
LOG_CHANNEL_ID = env_int("LOG_CHANNEL_ID")
VOUCH_CHANNEL_ID = env_int("VOUCH_CHANNEL_ID")
INVITE_LOG_CHANNEL_ID = env_int("INVITE_LOG_CHANNEL_ID")
SELLER_ROLE_ID = env_int("SELLER_ROLE_ID")
TRUSTED_SELLER_ROLE_ID = env_int("TRUSTED_SELLER_ROLE_ID")
SLOT_ROLE_ID = env_int("SLOT_ROLE_ID")
CUSTOMER_ROLE_ID = env_int("CUSTOMER_ROLE_ID")
CLIENT_ROLE_ID = env_int("CLIENT_ROLE_ID")
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()}
COMMAND_CHANNEL_ID = env_int("COMMAND_CHANNEL_ID") or 1576210940138103005
EXCHANGE_CATEGORY_ID = env_int("EXCHANGE_CATEGORY_ID")
CURRENCY = os.getenv("CURRENCY", "USD")
PORT = int(os.getenv("PORT", "10000"))
BRAND_NAME = os.getenv("BRAND_NAME", "Unpaid Cart")

# Midnight plum palette used consistently across panels and ticket embeds.
COLOR = int(os.getenv("EMBED_COLOR", "0x8B5CF6"), 0)
GREEN = 0x34D399
RED = 0xFB7185
GREY = 0x514B5E
GIVEAWAY_EMOJI = "<a:Giveaway:1576219710859776131>"
TX_LOADING_EMOJI = "<a:loading:1577369833547505846>"
MAX_TICKETS = 3
LOW_STOCK = 2
FAKE_DAYS = 90  # 3 months
UNITS = {"w": 604800, "d": 86400, "h": 3600, "m": 60, "s": 1}
SHORT = discord.TextStyle.short
LONG = discord.TextStyle.paragraph

pool: asyncpg.Pool = None  # created in setup_hook
pending_msg_relays: set[tuple[int, int]] = set()  # (channel_id, user_id)

SCHEMA = """
CREATE TABLE IF NOT EXISTS sellers(
    user_id BIGINT PRIMARY KEY, payment TEXT);
CREATE TABLE IF NOT EXISTS products(
    id SERIAL PRIMARY KEY, seller_id BIGINT NOT NULL, name TEXT NOT NULL,
    price DOUBLE PRECISION NOT NULL, stock INTEGER NOT NULL, description TEXT DEFAULT '',
    UNIQUE(seller_id, name));
CREATE TABLE IF NOT EXISTS orders(
    id SERIAL PRIMARY KEY, channel_id BIGINT, user_id BIGINT, seller_id BIGINT,
    product_id INTEGER, product_name TEXT, qty INTEGER, total DOUBLE PRECISION,
    coupon TEXT, status TEXT, proof TEXT, vouched BOOLEAN DEFAULT FALSE,
    created TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS coupons(
    code TEXT PRIMARY KEY, percent INTEGER, uses_left INTEGER);
CREATE TABLE IF NOT EXISTS invite_joins(
    member_id BIGINT PRIMARY KEY, inviter_id BIGINT, code TEXT,
    joined_at TIMESTAMPTZ DEFAULT now(), left_server BOOLEAN DEFAULT FALSE,
    fake BOOLEAN DEFAULT FALSE, rejoined BOOLEAN NOT NULL DEFAULT FALSE);
ALTER TABLE invite_joins ADD COLUMN IF NOT EXISTS rejoined BOOLEAN NOT NULL DEFAULT FALSE;
CREATE INDEX IF NOT EXISTS invite_joins_inviter ON invite_joins(inviter_id);
CREATE TABLE IF NOT EXISTS invite_bonus(
    user_id BIGINT PRIMARY KEY, amount INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS giveaways(
    id SERIAL PRIMARY KEY, channel_id BIGINT, message_id BIGINT DEFAULT 0, host_id BIGINT,
    prize TEXT, winners INTEGER, ends_at TIMESTAMPTZ, required_role_id BIGINT,
    min_invites INTEGER DEFAULT 0, status TEXT DEFAULT 'active',
    winner_ids BIGINT[] DEFAULT '{}');
CREATE TABLE IF NOT EXISTS giveaway_entries(
    giveaway_id INTEGER NOT NULL, user_id BIGINT NOT NULL,
    PRIMARY KEY(giveaway_id, user_id));
CREATE TABLE IF NOT EXISTS auto_replies(
    id SERIAL PRIMARY KEY,
    keywords TEXT[] NOT NULL,
    response TEXT NOT NULL,
    created_by BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS vouches(
    id SERIAL PRIMARY KEY,
    voucher_id BIGINT NOT NULL,
    target_id BIGINT NOT NULL,
    reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(voucher_id, target_id));
CREATE TABLE IF NOT EXISTS handled_message_actions(
    message_id BIGINT NOT NULL,
    action TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY(message_id, action));
CREATE TABLE IF NOT EXISTS slots(
    id SERIAL PRIMARY KEY,
    owner_id BIGINT NOT NULL,
    channel_id BIGINT UNIQUE NOT NULL,
    name TEXT NOT NULL,
    service TEXT DEFAULT '',
    expires_at TIMESTAMPTZ,
    last_ping_at TIMESTAMPTZ,
    ping_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'active',
    panel_message_id BIGINT DEFAULT 0,
    created_at TIMESTAMPTZ DEFAULT now());
CREATE INDEX IF NOT EXISTS slots_owner ON slots(owner_id);
CREATE INDEX IF NOT EXISTS slots_status ON slots(status);
ALTER TABLE sellers ENABLE ROW LEVEL SECURITY;
ALTER TABLE products ENABLE ROW LEVEL SECURITY;
ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
ALTER TABLE coupons ENABLE ROW LEVEL SECURITY;
ALTER TABLE invite_joins ENABLE ROW LEVEL SECURITY;
ALTER TABLE invite_bonus ENABLE ROW LEVEL SECURITY;
ALTER TABLE giveaways ENABLE ROW LEVEL SECURITY;
ALTER TABLE giveaway_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE vouches ENABLE ROW LEVEL SECURITY;
ALTER TABLE slots ENABLE ROW LEVEL SECURITY;
"""

TOTALS_SQL = """
WITH totals AS (
    SELECT u.id AS uid, COALESCE(r.real_count, 0) + COALESCE(b.amount, 0) AS total
    FROM (SELECT inviter_id AS id FROM invite_joins WHERE inviter_id IS NOT NULL
          UNION SELECT user_id FROM invite_bonus) u
    LEFT JOIN (SELECT inviter_id, COUNT(*) AS real_count FROM invite_joins
               WHERE NOT left_server AND NOT fake AND NOT rejoined AND inviter_id IS NOT NULL
               GROUP BY inviter_id) r ON r.inviter_id = u.id
    LEFT JOIN invite_bonus b ON b.user_id = u.id
)
"""


# ------------------------------------------------------------------ helpers
def db():
    return pool


async def claim_message_action(message_id: int, action: str) -> bool:
    claimed = await db().fetchval(
        "INSERT INTO handled_message_actions(message_id,action) VALUES($1,$2) "
        "ON CONFLICT DO NOTHING RETURNING message_id",
        message_id,
        action,
    )
    if claimed and message_id % 128 == 0:
        await db().execute(
            "DELETE FROM handled_message_actions WHERE created_at < now() - interval '7 days'"
        )
    return claimed is not None


def utcnow():
    return datetime.datetime.now(datetime.timezone.utc)


def money(v: float) -> str:
    s = f"{v:,.0f}" if float(v).is_integer() else f"{v:,.2f}"
    return f"{s} {CURRENCY}"


def has_role(member, role_id: int) -> bool:
    return any(r.id == role_id for r in getattr(member, "roles", []))


def is_admin(user) -> bool:
    return user.id in ADMIN_IDS


def is_staff(member) -> bool:
    return member.id in ADMIN_IDS or has_role(member, STAFF_ROLE_ID)


def can_sell(member) -> bool:
    return is_admin(member) or has_role(member, SELLER_ROLE_ID)


def can_manage(member, order) -> bool:
    return is_staff(member) or member.id == order["seller_id"]


async def admin_gate(interaction: discord.Interaction) -> bool:
    if not is_admin(interaction.user):
        await interaction.response.send_message("This one is for admins only.", ephemeral=True)
        return False
    return True


async def staff_gate(interaction: discord.Interaction) -> bool:
    if not is_staff(interaction.user):
        await interaction.response.send_message("This one is for our team only.", ephemeral=True)
        return False
    return True


async def seller_gate(interaction: discord.Interaction) -> bool:
    if not can_sell(interaction.user):
        await interaction.response.send_message("This one is for sellers only.", ephemeral=True)
        return False
    return True


def seller_info(guild: discord.Guild, seller_id: int):
    m = guild.get_member(seller_id)
    name = m.display_name if m else "Seller"
    trusted = bool(m and has_role(m, TRUSTED_SELLER_ROLE_ID))
    return name, trusted


def parse_ticket_topic(channel):
    topic = getattr(channel, "topic", None) or ""
    if topic.startswith("ticket-owner:"):
        try:
            return "main", int(topic.split(":")[1]), None
        except (ValueError, IndexError):
            return None, None, None
    if topic.startswith("slot-ticket:"):
        parts = topic.split(":")
        try:
            return "slot", int(parts[2]), int(parts[1])
        except (ValueError, IndexError):
            return None, None, None
    if topic.startswith("exchange-owner:"):
        try:
            return "exchange", int(topic.split(":", 1)[1]), None
        except (ValueError, IndexError):
            return None, None, None
    return None, None, None


def count_user_open_tickets(guild: discord.Guild, user_id: int) -> int:
    total = 0
    for ch in guild.text_channels:
        kind, opener_id, _ = parse_ticket_topic(ch)
        if kind and opener_id == user_id:
            total += 1
    return total


def slugify(text: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")
    return s[:40] or "slot"


def quote(text: str) -> str:
    text = (text or "").strip() or "Not provided"
    return "> " + text.replace("\n", "\n> ")


def split_message(text: str, limit: int = 2000) -> list[str]:
    if len(text) <= limit:
        return [text]
    chunks = []
    remaining = text
    while len(remaining) > limit:
        cut = remaining.rfind("\n", 0, limit)
        if cut <= 0:
            cut = remaining.rfind(" ", 0, limit)
        if cut <= 0:
            cut = limit
        chunks.append(remaining[:cut])
        remaining = remaining[cut:].lstrip("\n")
    if remaining:
        chunks.append(remaining)
    return chunks


async def send_log(guild, **kwargs):
    ch = guild.get_channel(LOG_CHANNEL_ID)
    if ch:
        try:
            await ch.send(**kwargs)
        except discord.HTTPException:
            pass


async def active_order(channel_id: int, statuses):
    return await pool.fetchrow(
        "SELECT * FROM orders WHERE channel_id=$1 AND status = ANY($2::text[]) ORDER BY id DESC LIMIT 1",
        channel_id,
        list(statuses),
    )


def order_embed(guild, o, title, desc, color=COLOR):
    e = discord.Embed(title=title, description=desc, color=color, timestamp=discord.utils.utcnow())
    _, trusted = seller_info(guild, o["seller_id"])
    e.add_field(name="Order", value=f"#{o['id']}", inline=True)
    e.add_field(name="Product", value=o["product_name"], inline=True)
    e.add_field(name="Quantity", value=str(o["qty"]), inline=True)
    e.add_field(
        name="Seller",
        value=f"<@{o['seller_id']}>" + ("  |  Trusted Seller" if trusted else ""),
        inline=True,
    )
    total = money(o["total"])
    if o["coupon"]:
        total += f"  (coupon {o['coupon']})"
    e.add_field(name="Total", value=total, inline=True)
    return e


def parse_duration(text: str, min_secs: int = 10, max_secs: int = 90 * 86400):
    t = text.lower().replace(" ", "")
    parts = re.findall(r"(\d+)([wdhms])", t)
    if not parts or "".join(f"{n}{u}" for n, u in parts) != t:
        return None
    total = sum(int(n) * UNITS[u] for n, u in parts)
    return total if min_secs <= total <= max_secs else None


# ---------------------------------------------------------- ticket creation
TICKET_TYPES = {
    "buy": {
        "label": "Place an Order",
        "desc": "Buy products or services from our store",
        "title": "Place an Order",
        "heading": "Order Request",
        "fields": [
            {"label": "What would you like to buy?", "placeholder": "Item or service name", "style": SHORT, "required": True, "max": 100},
            {"label": "Quantity", "placeholder": "e.g. 1", "style": SHORT, "required": True, "max": 30},
            {"label": "Your budget", "placeholder": "e.g. 500 INR", "style": SHORT, "required": True, "max": 50},
            {"label": "Preferred cryptocurrency and network", "placeholder": "e.g. USDC on Polygon, BTC, ETH", "style": SHORT, "required": True, "max": 50},
            {"label": "Anything else we should know?", "placeholder": "Optional details, deadlines, preferences", "style": LONG, "required": False, "max": 500},
        ],
    },
    "support": {
        "label": "Get Support",
        "desc": "Questions, help, or general issues",
        "title": "Support Request",
        "heading": "Support Request",
        "fields": [
            {"label": "What is this about?", "placeholder": "A short summary", "style": SHORT, "required": True, "max": 100},
            {"label": "Tell us what happened", "placeholder": "Give us as much detail as you can", "style": LONG, "required": True, "max": 700},
        ],
    },
    "replacement": {
        "label": "Replacement & Warranty",
        "desc": "Issue with a previous order",
        "title": "Replacement Request",
        "heading": "Replacement Request",
        "fields": [
            {"label": "Order or product name", "placeholder": "What did you buy?", "style": SHORT, "required": True, "max": 100},
            {"label": "When did you buy it?", "placeholder": "e.g. 2 days ago, or a date", "style": SHORT, "required": True, "max": 50},
            {"label": "What went wrong?", "placeholder": "Describe the issue clearly", "style": LONG, "required": True, "max": 700},
        ],
    },
    "middleman": {
        "label": "Request a Middleman",
        "desc": "Arrange a trade with a neutral team member",
        "title": "Middleman Request",
        "heading": "Middleman Request",
        "fields": [
            {"label": "Your trade partner", "placeholder": "Discord username or mention", "style": SHORT, "required": True, "max": 100},
            {"label": "What is being traded?", "placeholder": "Item, account, service, or other", "style": SHORT, "required": True, "max": 150},
            {"label": "Agreed price / terms", "placeholder": "Include currency and both sides of the deal", "style": SHORT, "required": True, "max": 150},
            {"label": "Trade details", "placeholder": "Share links, timing, and anything the team should know", "style": LONG, "required": True, "max": 500},
        ],
    },
    "reward": {
        "label": "Event & Giveaway Rewards",
        "desc": "Claim invite event or giveaway prizes",
        "title": "Reward Claim",
        "heading": "Event & Giveaway Reward Claim",
        "fields": [
            {"label": "Reward category", "placeholder": "e.g. Invite Event or Giveaway", "style": SHORT, "required": True, "max": 100},
            {"label": "What reward are you claiming?", "placeholder": "Prize name or tier", "style": SHORT, "required": True, "max": 150},
            {"label": "Giveaway ID or Invites count", "placeholder": "e.g. Giveaway #3 or 10 active invites", "style": SHORT, "required": True, "max": 100},
            {"label": "Delivery details / notes (optional)", "placeholder": "Crypto wallet/network details or other notes", "style": LONG, "required": False, "max": 500},
        ],
    },
}


async def build_transcript(channel) -> str:
    lines = []
    async for m in channel.history(limit=None, oldest_first=True):
        text = m.content or ""
        for a in m.attachments:
            text += f" [file: {a.url}]"
        for e in m.embeds:
            if e.title:
                text += f" [embed: {e.title}]"
            if e.description:
                text += f" {e.description}"
            for f in e.fields:
                text += f"\n    {f.name}: {f.value}"
        lines.append(f"[{m.created_at:%Y-%m-%d %H:%M}] {m.author}: {text}")
    return "\n".join(lines)


class TicketControls(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Claim", style=discord.ButtonStyle.secondary, custom_id="store:claim")
    async def claim(self, interaction: discord.Interaction, button: discord.ui.Button):
        _, _, seller_id = parse_ticket_topic(interaction.channel)
        if not (is_staff(interaction.user) or (seller_id and interaction.user.id == seller_id)):
            return await interaction.response.send_message("Only the slot owner or our team can claim tickets.", ephemeral=True)
        fresh = TicketControls()
        fresh.claim.disabled = True
        fresh.claim.label = f"Claimed by {interaction.user.display_name}"[:80]
        await interaction.message.edit(view=fresh)
        await interaction.response.send_message(
            f"{interaction.user.mention} is now handling this ticket."
        )

    @discord.ui.button(label="Close Ticket", style=discord.ButtonStyle.danger, custom_id="store:close")
    async def close(self, interaction: discord.Interaction, button: discord.ui.Button):
        channel = interaction.channel
        kind, owner_id, seller_id = parse_ticket_topic(channel)
        allowed = (
            is_staff(interaction.user)
            or (owner_id and interaction.user.id == owner_id)
            or (seller_id and interaction.user.id == seller_id)
        )
        if not allowed:
            return await interaction.response.send_message(
                "Only the ticket opener, slot owner, or our team can close this.", ephemeral=True
            )
        await interaction.response.send_message(
            "Wrapping this ticket up. The channel will close in a few seconds."
        )

        transcript = await build_transcript(channel)
        filename = f"{channel.name}.txt"
        guild = interaction.guild

        target = guild.get_member(owner_id) if owner_id else None
        if target is None and owner_id:
            try:
                target = await interaction.client.fetch_user(owner_id)
            except discord.HTTPException:
                target = None
        dm_sent = False
        if target:
            try:
                dm = discord.Embed(
                    title=f"{BRAND_NAME}  •  Ticket Transcript",
                    description=f"Here is a copy of your conversation from **{channel.name}** for your records.",
                    color=COLOR,
                )
                await target.send(
                    embed=dm,
                    file=discord.File(io.BytesIO(transcript.encode("utf-8")), filename=filename),
                )
                dm_sent = True
            except (discord.Forbidden, discord.HTTPException):
                dm_sent = False
        if not dm_sent:
            try:
                await channel.send(
                    "Couldn't DM the transcript because direct messages are closed. Our team keeps a copy if you ever need it."
                )
            except discord.HTTPException:
                pass

        log = guild.get_channel(LOG_CHANNEL_ID)
        if log:
            e = discord.Embed(
                title="Slot Ticket Closed" if kind == "slot" else "Ticket Closed",
                color=COLOR,
                timestamp=discord.utils.utcnow(),
            )
            e.add_field(name="Ticket", value=channel.name, inline=True)
            e.add_field(name="Opened by", value=f"<@{owner_id}>" if owner_id else "Unknown", inline=True)
            if seller_id:
                e.add_field(name="Slot Owner", value=f"<@{seller_id}>", inline=True)
            e.add_field(name="Closed by", value=interaction.user.mention, inline=True)
            e.add_field(name="Transcript DM", value="Delivered" if dm_sent else "Not delivered", inline=True)
            try:
                await log.send(
                    embed=e,
                    file=discord.File(io.BytesIO(transcript.encode("utf-8")), filename=filename),
                )
            except discord.HTTPException:
                pass

        await asyncio.sleep(5)
        try:
            await channel.delete(reason=f"Closed by {interaction.user}")
        except discord.HTTPException:
            pass


class TicketModal(discord.ui.Modal):
    def __init__(self, key: str):
        cfg = TICKET_TYPES[key]
        super().__init__(title=cfg["title"])
        self.key = key
        self.inputs = []
        for f in cfg["fields"]:
            ti = discord.ui.TextInput(
                label=f["label"], placeholder=f["placeholder"], style=f["style"],
                required=f["required"], max_length=f["max"],
            )
            self.add_item(ti)
            self.inputs.append(ti)

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        guild = interaction.guild
        user = interaction.user
        cfg = TICKET_TYPES[self.key]

        if count_user_open_tickets(guild, user.id) >= MAX_TICKETS:
            return await interaction.followup.send(
                f"You already have {MAX_TICKETS} tickets open, which is the limit. "
                "Close one before opening another.",
                ephemeral=True,
            )

        category = guild.get_channel(CATEGORY_ID)
        staff_role = guild.get_role(STAFF_ROLE_ID)
        perms = dict(view_channel=True, send_messages=True, attach_files=True, read_message_history=True)
        overwrites = {
            guild.default_role: discord.PermissionOverwrite(view_channel=False),
            user: discord.PermissionOverwrite(**perms),
            guild.me: discord.PermissionOverwrite(manage_channels=True, manage_permissions=True, **perms),
        }
        if staff_role:
            overwrites[staff_role] = discord.PermissionOverwrite(**perms)

        channel = await guild.create_text_channel(
            name=f"{self.key}-{slugify(user.name)}-{random.randint(100, 999)}"[:90],
            category=category if isinstance(category, discord.CategoryChannel) else None,
            topic=f"ticket-owner:{user.id}",
            overwrites=overwrites,
        )

        embed = discord.Embed(
            title=cfg["heading"],
            description=(
                f"Hello {user.mention}, your ticket is open.\n"
                f"{BRAND_NAME} team has received your details and will reply shortly. "
                "Feel free to share screenshots or extra info below."
            ),
            color=COLOR,
            timestamp=discord.utils.utcnow(),
        )
        embed.set_author(name=user.display_name, icon_url=user.display_avatar.url)
        embed.set_thumbnail(url=user.display_avatar.url)
        for ti in self.inputs:
            embed.add_field(name=ti.label, value=quote(ti.value), inline=False)

        if self.key == "reward":
            s = await invite_stats(user.id)
            stats_line = (
                f"**Active:** {s['real']}  •  **Joined:** {s['total']}  •  **Left:** {s['left']}  •  "
                f"**Rejoined:** {s['rejoined']}  •  **Fake:** {s['fake']}"
            )
            if s["bonus"]:
                stats_line += f"  •  **Bonus:** {s['bonus']:+d}"
            embed.add_field(name="Live Invite Stats", value=stats_line, inline=False)

        embed.set_footer(text=f"Opened by {user.display_name}  •  Share details here; keep payment and login details private")

        ping = staff_role.mention if staff_role else ""
        await channel.send(content=f"{user.mention} {ping}".strip(), embed=embed, view=TicketControls())
        await interaction.followup.send(
            f"Your ticket is ready: {channel.mention}.",
            ephemeral=True,
        )


class TicketSelect(discord.ui.Select):
    def __init__(self):
        options = [
            discord.SelectOption(label=c["label"], value=k, description=c["desc"])
            for k, c in TICKET_TYPES.items()
        ]
        super().__init__(placeholder="Select a category to open a ticket...", options=options, custom_id="store:ticket_select")

    async def callback(self, interaction: discord.Interaction):
        await interaction.response.send_modal(TicketModal(self.values[0]))


class TicketPanel(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)
        self.add_item(TicketSelect())


async def ltc_usd_spot() -> Decimal:
    timeout = aiohttp.ClientTimeout(total=8)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get("https://api.coinbase.com/v2/prices/LTC-USD/spot") as response:
            if response.status != 200:
                raise RuntimeError("LTC spot quote is temporarily unavailable.")
            payload = await response.json()
    price = Decimal(str(payload["data"]["amount"]))
    if not price.is_finite() or price <= 0:
        raise RuntimeError("LTC spot quote was invalid.")
    return price


def display_decimal(value: Decimal, places: int = 8) -> str:
    formatted = f"{value:,.{places}f}".rstrip("0").rstrip(".")
    return formatted or "0"


class ExchangePanelView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Crypto → INR  ·  C2I", style=discord.ButtonStyle.primary, custom_id="exchange:c2i")
    async def c2i(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.send_modal(ExchangeRequestModal("c2i"))

    @discord.ui.button(label="INR → Crypto  ·  I2C", style=discord.ButtonStyle.success, custom_id="exchange:i2c")
    async def i2c(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.send_modal(ExchangeRequestModal("i2c"))


class ExchangeRequestModal(discord.ui.Modal):
    def __init__(self, direction: str):
        self.direction = direction
        title = "Crypto to INR · C2I" if direction == "c2i" else "INR to Crypto · I2C"
        super().__init__(title=title)
        self.coin = discord.ui.TextInput(
            label="Coin / token" if direction == "c2i" else "Coin (USDT or LTC)",
            placeholder="Token symbol (example: BTC)" if direction == "c2i" else "USDT or LTC",
            max_length=16,
        )
        self.amount = discord.ui.TextInput(
            label="USD value to exchange" if direction == "c2i" else "INR amount",
            placeholder="Example: 25",
            max_length=24,
        )
        self.add_item(self.coin)
        self.add_item(self.amount)

    async def on_submit(self, interaction: discord.Interaction):
        coin = self.coin.value.strip().upper()
        if not re.fullmatch(r"[A-Z0-9]{2,16}", coin):
            return await interaction.response.send_message("Enter a valid coin/token symbol.", ephemeral=True)
        if self.direction == "i2c" and coin not in {"USDT", "LTC"}:
            return await interaction.response.send_message("Choose USDT or LTC.", ephemeral=True)
        try:
            amount = Decimal(self.amount.value.strip().replace(",", ""))
        except InvalidOperation:
            return await interaction.response.send_message("Enter a valid number.", ephemeral=True)
        if not amount.is_finite() or amount <= 0 or amount > Decimal("100000000"):
            return await interaction.response.send_message("Amount must be above 0 and no more than 100,000,000.", ephemeral=True)

        await interaction.response.defer(ephemeral=True)
        spot = None
        try:
            if coin == "LTC":
                spot = await ltc_usd_spot()
        except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError, KeyError, InvalidOperation):
            return await interaction.followup.send(
                "I couldn't get the live LTC/USD quote right now. Please try again in a moment.", ephemeral=True
            )

        if self.direction == "c2i":
            usd_value = amount
            crypto_units = usd_value / spot if coin == "LTC" and spot else (usd_value if coin == "USDT" else None)
            output_inr = usd_value * Decimal("100")
        else:
            output_inr = amount
            usd_value = output_inr / Decimal("100")
            crypto_units = usd_value / spot if coin == "LTC" else usd_value

        embed = discord.Embed(
            title="Exchange Quote · Review",
            description="Check the details, then confirm to open a private staff ticket. This is an estimate; no funds are moved automatically.",
            color=COLOR,
            timestamp=discord.utils.utcnow(),
        )
        embed.add_field(name="Direction", value="Crypto → INR (C2I)" if self.direction == "c2i" else "INR → Crypto (I2C)", inline=True)
        embed.add_field(name="Coin", value=coin, inline=True)
        if self.direction == "c2i":
            embed.add_field(name="Entered value", value=f"${display_decimal(usd_value, 2)} USD", inline=True)
            estimate = f"~{display_decimal(crypto_units)} {coin}" if crypto_units is not None else f"USD value of your {coin}"
            embed.add_field(name="Crypto estimate", value=estimate, inline=True)
            embed.add_field(name="Estimated INR", value=f"~₹{display_decimal(output_inr, 2)}", inline=True)
        else:
            embed.add_field(name="Entered amount", value=f"₹{display_decimal(output_inr, 2)} INR", inline=True)
            embed.add_field(name="Estimated crypto", value=f"~{display_decimal(crypto_units)} {coin}", inline=True)
            embed.add_field(name="USD equivalent", value=f"~${display_decimal(usd_value, 2)}", inline=True)
        rate_note = f"  ·  LTC ≈ ${display_decimal(spot, 2)} USD" if spot else ("  ·  USDT ≈ $1 USD" if coin == "USDT" else f"  ·  {coin} USD value supplied by requester")
        embed.add_field(name="Rate used", value="1 USD = ₹100" + rate_note, inline=False)
        embed.set_footer(text="Final amount and network are confirmed by staff in your private ticket.")
        await interaction.followup.send(
            embed=embed,
            view=ExchangeQuoteView(interaction.user.id, self.direction, coin, amount, crypto_units, output_inr, spot),
            ephemeral=True,
        )


class ExchangeQuoteView(discord.ui.View):
    def __init__(self, user_id: int, direction: str, coin: str, amount: Decimal, crypto_units: Optional[Decimal], inr: Decimal, spot: Optional[Decimal]):
        super().__init__(timeout=300)
        self.user_id = user_id
        self.direction = direction
        self.coin = coin
        self.amount = amount
        self.crypto_units = crypto_units
        self.inr = inr
        self.spot = spot

    @discord.ui.button(label="Confirm & Open Ticket", style=discord.ButtonStyle.success)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        if interaction.user.id != self.user_id:
            return await interaction.response.send_message("This quote belongs to another member.", ephemeral=True)
        guild = interaction.guild
        if not guild:
            return await interaction.response.send_message("Open this exchange flow in the server.", ephemeral=True)
        if count_user_open_tickets(guild, self.user_id) >= MAX_TICKETS:
            return await interaction.response.send_message(
                f"You already have {MAX_TICKETS} open tickets. Close one before opening an exchange request.", ephemeral=True
            )
        await interaction.response.defer(ephemeral=True)
        category_id = EXCHANGE_CATEGORY_ID or CATEGORY_ID
        category = guild.get_channel(category_id) if category_id else None
        staff_role = guild.get_role(STAFF_ROLE_ID) if STAFF_ROLE_ID else None
        perms = dict(view_channel=True, send_messages=True, attach_files=True, read_message_history=True)
        overwrites = {
            guild.default_role: discord.PermissionOverwrite(view_channel=False),
            interaction.user: discord.PermissionOverwrite(**perms),
            guild.me: discord.PermissionOverwrite(manage_channels=True, manage_permissions=True, **perms),
        }
        if staff_role:
            overwrites[staff_role] = discord.PermissionOverwrite(**perms)
        direction_label = "c2i" if self.direction == "c2i" else "i2c"
        try:
            channel = await guild.create_text_channel(
                name=f"exchange-{direction_label}-{slugify(interaction.user.name)}-{random.randint(100, 999)}"[:90],
                category=category if isinstance(category, discord.CategoryChannel) else None,
                topic=f"exchange-owner:{self.user_id}",
                overwrites=overwrites,
                reason="Member confirmed an exchange estimate",
            )
        except discord.Forbidden:
            return await interaction.edit_original_response(content="I couldn't create the ticket. Staff need to check my Manage Channels permission.", embed=None, view=None)
        except discord.HTTPException:
            return await interaction.edit_original_response(content="Discord couldn't create the ticket just now. Please try again.", embed=None, view=None)

        embed = discord.Embed(
            title="Exchange Request · Staff Review",
            description=f"{interaction.user.mention} confirmed this estimate. Staff will review the details and agree the final amount and network here. **No transfer is automated.**",
            color=COLOR,
            timestamp=discord.utils.utcnow(),
        )
        embed.add_field(name="Direction", value="Crypto → INR (C2I)" if self.direction == "c2i" else "INR → Crypto (I2C)", inline=True)
        embed.add_field(name="Coin", value=self.coin, inline=True)
        if self.direction == "c2i":
            embed.add_field(name="Entered USD value", value=f"${display_decimal(self.amount, 2)}", inline=True)
            estimate = f"~{display_decimal(self.crypto_units)} {self.coin}" if self.crypto_units is not None else f"USD value of {self.coin}, as entered"
            embed.add_field(name="Crypto estimate", value=estimate, inline=True)
            embed.add_field(name="Estimated INR", value=f"~₹{display_decimal(self.inr, 2)}", inline=True)
        else:
            embed.add_field(name="Entered INR", value=f"₹{display_decimal(self.amount, 2)}", inline=True)
            embed.add_field(name="Estimated crypto", value=f"~{display_decimal(self.crypto_units)} {self.coin}", inline=True)
            embed.add_field(name="USD equivalent", value=f"~${display_decimal(self.inr / Decimal('100'), 2)}", inline=True)
        rate_note = f"  ·  LTC ≈ ${display_decimal(self.spot, 2)} USD" if self.spot else ("  ·  USDT ≈ $1 USD" if self.coin == "USDT" else f"  ·  {self.coin} USD value supplied by requester")
        embed.add_field(name="Rate", value="1 USD = ₹100" + rate_note, inline=False)
        ping = f"{interaction.user.mention} {staff_role.mention if staff_role else ''}".strip()
        await channel.send(content=ping, embed=embed, view=TicketControls())
        await interaction.edit_original_response(content=f"Exchange ticket opened: {channel.mention}", embed=None, view=None)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        if interaction.user.id != self.user_id:
            return await interaction.response.send_message("This quote belongs to another member.", ephemeral=True)
        await interaction.response.edit_message(content="Quote cancelled. No ticket was opened.", embed=None, view=None)


# -------------------------------------------------------------------- slots
def slot_panel_embed(guild: discord.Guild, slot) -> discord.Embed:
    owner = guild.get_member(slot["owner_id"])
    owner_text = owner.mention if owner else f"<@{slot['owner_id']}>"
    expires_text = (
        f"{discord.utils.format_dt(slot['expires_at'], 'd')} ({discord.utils.format_dt(slot['expires_at'], 'R')})"
        if slot["expires_at"]
        else "Lifetime"
    )
    service_text = (slot["service"] or "").strip() or (
        "No description added yet. Click Open Ticket below to ask the seller about available items and pricing."
    )

    status_map = {
        "active": ("Active", COLOR),
        "locked": ("Locked", GREY),
        "expired": ("Expired", RED),
        "revoked": ("Revoked", RED),
    }
    status_label, embed_color = status_map.get(slot["status"], (slot["status"].capitalize(), COLOR))

    e = discord.Embed(
        title=slot["name"],
        description=(
            "**About This Slot**\n"
            f"{quote(service_text)}\n\n"
            "**How to Buy**\n"
            "Click **Open Ticket** below to start a private chat with the seller.\n"
            "Click **Slot Info** to view ownership and validity details."
        ),
        color=embed_color,
        timestamp=utcnow(),
    )
    if owner:
        e.set_author(name=f"Seller: {owner.display_name}", icon_url=owner.display_avatar.url)
        e.set_thumbnail(url=owner.display_avatar.url)
    e.add_field(name="Owner", value=owner_text, inline=True)
    e.add_field(name="Status", value=status_label, inline=True)
    e.add_field(name="Valid Until", value=expires_text, inline=True)
    e.set_footer(text=f"Slot #{slot['id']}  •  Private tickets open directly with the seller")
    return e


def build_slot_overwrites(guild: discord.Guild, owner: Optional[discord.Member], locked: bool = False):
    staff_role = guild.get_role(STAFF_ROLE_ID)
    member_role = guild.get_role(CLIENT_ROLE_ID)
    slot_role = guild.get_role(SLOT_ROLE_ID)
    seller_role = guild.get_role(SELLER_ROLE_ID)

    overwrites = {}

    if member_role:
        overwrites[guild.default_role] = discord.PermissionOverwrite(
            view_channel=False,
            send_messages=False,
            mention_everyone=False,
        )
        overwrites[member_role] = discord.PermissionOverwrite(
            view_channel=True,
            send_messages=False,
            add_reactions=True,
            read_message_history=True,
            mention_everyone=False,
        )
    else:
        overwrites[guild.default_role] = discord.PermissionOverwrite(
            view_channel=True,
            send_messages=False,
            add_reactions=True,
            read_message_history=True,
            mention_everyone=False,
        )

    for r in (slot_role, seller_role):
        if r and r not in overwrites:
            overwrites[r] = discord.PermissionOverwrite(mention_everyone=False)

    if owner:
        overwrites[owner] = discord.PermissionOverwrite(
            view_channel=True,
            send_messages=not locked,
            embed_links=not locked,
            attach_files=not locked,
            read_message_history=True,
            manage_messages=not locked,
            mention_everyone=False,
        )

    overwrites[guild.me] = discord.PermissionOverwrite(
        view_channel=True,
        send_messages=True,
        embed_links=True,
        attach_files=True,
        read_message_history=True,
        manage_messages=True,
        manage_channels=True,
        manage_permissions=True,
    )

    if staff_role:
        overwrites[staff_role] = discord.PermissionOverwrite(
            view_channel=True,
            send_messages=True,
            embed_links=True,
            attach_files=True,
            read_message_history=True,
            manage_messages=True,
        )
    return overwrites


class SlotTicketModal(discord.ui.Modal, title="Open Slot Ticket"):
    item = discord.ui.TextInput(label="What do you want to buy?", placeholder="Item or service from this slot", max_length=120)
    qty = discord.ui.TextInput(label="Quantity", default="1", max_length=30)
    budget = discord.ui.TextInput(label="Your budget", placeholder="e.g. 500 INR", max_length=50)
    payment = discord.ui.TextInput(label="Crypto payment", placeholder="Coin/token and network (e.g. USDC on Polygon)", max_length=50)
    notes = discord.ui.TextInput(label="Extra details (optional)", style=LONG, required=False, max_length=500)

    def __init__(self, slot):
        super().__init__()
        self.slot = slot

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        guild = interaction.guild
        user = interaction.user
        slot = await db().fetchrow("SELECT * FROM slots WHERE id=$1", self.slot["id"])
        if not slot or slot["status"] != "active":
            return await interaction.followup.send("This slot is currently closed or expired.", ephemeral=True)

        if count_user_open_tickets(guild, user.id) >= MAX_TICKETS:
            return await interaction.followup.send(
                f"You already have {MAX_TICKETS} tickets open. Close one before opening another.",
                ephemeral=True,
            )

        category = guild.get_channel(SLOT_TICKET_CATEGORY_ID)
        if not isinstance(category, discord.CategoryChannel):
            category = guild.get_channel(CATEGORY_ID)
        staff_role = guild.get_role(STAFF_ROLE_ID)
        owner = guild.get_member(slot["owner_id"])

        perms = dict(view_channel=True, send_messages=True, attach_files=True, read_message_history=True)
        overwrites = {
            guild.default_role: discord.PermissionOverwrite(view_channel=False),
            user: discord.PermissionOverwrite(**perms),
            guild.me: discord.PermissionOverwrite(manage_channels=True, manage_permissions=True, **perms),
        }
        if owner:
            overwrites[owner] = discord.PermissionOverwrite(**perms)
        if staff_role:
            overwrites[staff_role] = discord.PermissionOverwrite(**perms)

        ch_name = f"slot-{slugify(slot['name'])}-{slugify(user.name)}-{random.randint(100, 999)}"[:90]
        channel = await guild.create_text_channel(
            name=ch_name,
            category=category if isinstance(category, discord.CategoryChannel) else None,
            topic=f"slot-ticket:{slot['owner_id']}:{user.id}:{slot['channel_id']}",
            overwrites=overwrites,
        )

        is_owner_opening = user.id == slot["owner_id"]
        desc = (
            f"Private ticket for **{slot['name']}** (<#{slot['channel_id']}>).\n"
            + (
                "Opened by the slot owner. Use `/ticket_add` to add your buyer."
                if is_owner_opening
                else f"Hello {user.mention}, <@{slot['owner_id']}> will reply shortly. Open the **Request a Middleman** ticket category if you need trade coordination."
            )
        )
        embed = discord.Embed(
            title=f"{slot['name']}  •  Ticket",
            description=desc,
            color=COLOR,
            timestamp=utcnow(),
        )
        embed.set_author(name=user.display_name, icon_url=user.display_avatar.url)
        embed.set_thumbnail(url=user.display_avatar.url)
        embed.add_field(name="Seller", value=f"<@{slot['owner_id']}>", inline=True)
        embed.add_field(name="Opened By", value=user.mention, inline=True)
        embed.add_field(name="Item / Service", value=quote(self.item.value), inline=False)
        embed.add_field(name="Quantity", value=quote(self.qty.value), inline=True)
        embed.add_field(name="Budget", value=quote(self.budget.value), inline=True)
        embed.add_field(name="Crypto Payment", value=quote(self.payment.value), inline=True)
        if self.notes.value:
            embed.add_field(name="Extra Details", value=quote(self.notes.value), inline=False)
        embed.set_footer(text=f"Slot #{slot['id']}  •  Keep DMs open for ticket transcript")

        mentions = [user.mention]
        if not is_owner_opening:
            mentions.append(f"<@{slot['owner_id']}>")
        if staff_role:
            mentions.append(staff_role.mention)

        await channel.send(content=" ".join(mentions), embed=embed, view=TicketControls())
        await interaction.followup.send(
            f"Slot ticket created: {channel.mention}", ephemeral=True
        )


class SlotPanelView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Open Ticket", style=discord.ButtonStyle.primary, custom_id="store:slot_ticket")
    async def open_ticket(self, interaction: discord.Interaction, button: discord.ui.Button):
        slot = await db().fetchrow("SELECT * FROM slots WHERE channel_id=$1", interaction.channel.id)
        if not slot or slot["status"] != "active":
            return await interaction.response.send_message(
                "This slot is currently locked or expired, so new tickets cannot be opened.", ephemeral=True
            )
        await interaction.response.send_modal(SlotTicketModal(slot))

    @discord.ui.button(label="Slot Info", style=discord.ButtonStyle.secondary, custom_id="store:slot_info")
    async def slot_info_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        slot = await db().fetchrow("SELECT * FROM slots WHERE channel_id=$1", interaction.channel.id)
        if not slot:
            return await interaction.response.send_message("No slot record found for this channel.", ephemeral=True)
        exp = discord.utils.format_dt(slot["expires_at"], "f") if slot["expires_at"] else "Lifetime"

        e = discord.Embed(title=f"Slot Info  •  {slot['name']}", color=COLOR, timestamp=utcnow())
        e.add_field(name="Slot ID", value=f"#{slot['id']}", inline=True)
        e.add_field(name="Owner", value=f"<@{slot['owner_id']}>", inline=True)
        e.add_field(name="Status", value=slot["status"].capitalize(), inline=True)
        e.add_field(name="Valid Until", value=exp, inline=True)
        e.add_field(name="Created", value=discord.utils.format_dt(slot["created_at"], "d"), inline=True)
        await interaction.response.send_message(embed=e, ephemeral=True)


class Slots(commands.Cog):
    def __init__(self, bot):
        self.bot = bot

    async def cog_load(self):
        self.bot.add_view(SlotPanelView())
        self.slot_loop.start()

    async def cog_unload(self):
        self.slot_loop.cancel()

    slot = app_commands.Group(name="slot", description="Manage seller slots")

    async def _maybe_remove_slot_role(self, guild: discord.Guild, owner_id: int):
        if not SLOT_ROLE_ID:
            return
        remaining = await db().fetchval(
            "SELECT COUNT(*) FROM slots WHERE owner_id=$1 AND status='active'", owner_id
        )
        if remaining == 0:
            member = guild.get_member(owner_id)
            role = guild.get_role(SLOT_ROLE_ID)
            if member and role and role in member.roles:
                try:
                    await member.remove_roles(role, reason="No active slots left")
                except discord.HTTPException:
                    pass

    async def _refresh_panel_message(self, guild: discord.Guild, channel: discord.TextChannel, slot):
        embed = slot_panel_embed(guild, slot)
        if slot["panel_message_id"]:
            try:
                msg = await channel.fetch_message(slot["panel_message_id"])
                await msg.edit(embed=embed, view=SlotPanelView())
                return
            except discord.HTTPException:
                pass
        msg = await channel.send(embed=embed, view=SlotPanelView())
        await db().execute("UPDATE slots SET panel_message_id=$1 WHERE id=$2", msg.id, slot["id"])

    async def _enforce_slot_ping_rules(self, message: discord.Message):
        if message.author.bot or not message.guild or message.guild.id != GUILD_ID:
            return
        if (message.channel.id, message.author.id) in pending_msg_relays:
            return
        low = message.content.lower()
        has_mass_ping = (
            "@everyone" in low
            or "@here" in low
            or message.mention_everyone
            or bool(message.role_mentions)
            or bool(re.search(r"<@&\d+>", message.content))
        )
        if not has_mass_ping:
            return

        slot = await db().fetchrow("SELECT id, owner_id FROM slots WHERE channel_id=$1", message.channel.id)
        if not slot:
            return

        if is_admin(message.author) and message.author.id != slot["owner_id"]:
            return
        if not await claim_message_action(message.id, "slot_ping"):
            return

        try:
            await message.delete()
        except discord.HTTPException:
            pass

        try:
            m = await message.channel.send(
                f"{message.author.mention}, pings (`@everyone`, `@here`, and role pings) are disabled in slot channels."
            )
            await asyncio.sleep(5)
            await m.delete()
        except discord.HTTPException:
            pass

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message):
        await self._enforce_slot_ping_rules(message)

    @commands.Cog.listener()
    async def on_message_edit(self, _before: discord.Message, after: discord.Message):
        await self._enforce_slot_ping_rules(after)

    @tasks.loop(seconds=60)
    async def slot_loop(self):
        try:
            rows = await db().fetch(
                "SELECT * FROM slots WHERE status='active' AND expires_at IS NOT NULL AND expires_at <= now()"
            )
            guild = self.bot.get_guild(GUILD_ID)
            if not guild:
                return
            for s in rows:
                updated = await db().fetchrow("UPDATE slots SET status='expired' WHERE id=$1 RETURNING *", s["id"])
                ch = guild.get_channel(s["channel_id"])
                owner = guild.get_member(s["owner_id"])
                if ch:
                    try:
                        await ch.edit(overwrites=build_slot_overwrites(guild, owner, locked=True))
                        await self._refresh_panel_message(guild, ch, updated)
                        await ch.send(
                            embed=discord.Embed(
                                title="Slot Expired",
                                description=f"<@{s['owner_id']}>, this slot has expired and is now locked. Contact an admin to renew.",
                                color=RED,
                                timestamp=utcnow(),
                            )
                        )
                    except discord.HTTPException:
                        pass
                await self._maybe_remove_slot_role(guild, s["owner_id"])
                await send_log(
                    guild,
                    content=f"Slot **{s['name']}** (<#{s['channel_id']}>) owned by <@{s['owner_id']}> has expired.",
                )
        except Exception as exc:
            print(f"Slot loop error: {exc!r}", flush=True)

    @slot_loop.before_loop
    async def before_slot_loop(self):
        await self.bot.wait_until_ready()

    @slot.command(name="create", description="Create a dedicated slot channel for a user (admin only)")
    @app_commands.describe(
        member="User who owns this slot",
        name="Slot / shop name",
        duration="Duration like 7d, 30d, 90d, or lifetime",
        service="Short description of what they sell",
        category="Override category (defaults to SLOT_CATEGORY_ID from .env)",
    )
    async def slot_create(
        self,
        interaction: discord.Interaction,
        member: discord.Member,
        name: str,
        duration: str = "30d",
        service: str = "",
        category: Optional[discord.CategoryChannel] = None,
    ):
        if not await admin_gate(interaction):
            return
        dur_low = duration.strip().lower()
        if dur_low in {"lifetime", "perm", "permanent", "never"}:
            expires_at = None
        else:
            secs = parse_duration(duration, min_secs=3600, max_secs=365 * 86400)
            if secs is None:
                return await interaction.response.send_message(
                    "Invalid duration. Use something like `7d`, `30d`, `90d`, or `lifetime`.", ephemeral=True
                )
            expires_at = utcnow() + datetime.timedelta(seconds=secs)

        await interaction.response.defer(ephemeral=True)
        guild = interaction.guild
        target_cat = category
        if target_cat is None:
            c = guild.get_channel(SLOT_CATEGORY_ID)
            if isinstance(c, discord.CategoryChannel):
                target_cat = c
        if target_cat is None and isinstance(interaction.channel, discord.TextChannel):
            target_cat = interaction.channel.category

        overwrites = build_slot_overwrites(guild, member, locked=False)
        ch = await guild.create_text_channel(
            name=f"slot-{slugify(name)}"[:90],
            category=target_cat,
            topic=f"slot-owner:{member.id}",
            overwrites=overwrites,
        )

        slot_row = await db().fetchrow(
            """INSERT INTO slots(owner_id, channel_id, name, service, expires_at, status)
               VALUES($1,$2,$3,$4,$5,'active') RETURNING *""",
            member.id, ch.id, name[:100], service[:1000], expires_at,
        )

        panel_msg = await ch.send(
            content=f"Welcome {member.mention}, your slot is ready.",
            embed=slot_panel_embed(guild, slot_row),
            view=SlotPanelView(),
        )
        try:
            await panel_msg.pin()
        except discord.HTTPException:
            pass
        await db().execute("UPDATE slots SET panel_message_id=$1 WHERE id=$2", panel_msg.id, slot_row["id"])

        role = guild.get_role(SLOT_ROLE_ID)
        if role and role not in member.roles:
            try:
                await member.add_roles(role, reason=f"Slot created by {interaction.user}")
            except discord.HTTPException:
                pass

        await send_log(
            guild,
            content=f"Slot **{name}** ({ch.mention}) created for {member.mention} by {interaction.user.mention} (Duration: {duration}).",
        )
        await interaction.followup.send(f"Slot created: {ch.mention} for {member.mention}.", ephemeral=True)

    @slot.command(name="sync_perms", description="Sync anti-ping perms & refresh panel design on all slots (admin only)")
    async def slot_sync_perms(self, interaction: discord.Interaction):
        if not await admin_gate(interaction):
            return
        await interaction.response.defer(ephemeral=True)
        rows = await db().fetch("SELECT * FROM slots WHERE status IN ('active', 'locked', 'expired')")
        guild = interaction.guild
        cat = guild.get_channel(SLOT_CATEGORY_ID)
        fixed = 0
        for s in rows:
            ch = guild.get_channel(s["channel_id"])
            if not isinstance(ch, discord.TextChannel):
                continue
            owner = guild.get_member(s["owner_id"])
            locked = s["status"] != "active"
            try:
                kwargs = {"overwrites": build_slot_overwrites(guild, owner, locked=locked)}
                if isinstance(cat, discord.CategoryChannel) and ch.category_id != cat.id:
                    kwargs["category"] = cat
                await ch.edit(**kwargs)
                await self._refresh_panel_message(guild, ch, s)
                fixed += 1
            except discord.HTTPException:
                pass
        await interaction.followup.send(f"Synced permissions and updated panels on {fixed} slot channel(s).", ephemeral=True)

    @slot.command(name="edit", description="Edit your slot's service description (owner or admin)")
    @app_commands.describe(service="Updated service description, prices, or terms")
    async def slot_edit(self, interaction: discord.Interaction, service: str):
        slot = await db().fetchrow("SELECT * FROM slots WHERE channel_id=$1", interaction.channel.id)
        if not slot:
            return await interaction.response.send_message("Run this inside a slot channel.", ephemeral=True)
        if interaction.user.id != slot["owner_id"] and not is_admin(interaction.user):
            return await interaction.response.send_message("Only the slot owner or an admin can edit this slot.", ephemeral=True)
        await interaction.response.defer(ephemeral=True)
        updated = await db().fetchrow(
            "UPDATE slots SET service=$1 WHERE id=$2 RETURNING *", service[:1000], slot["id"]
        )
        await self._refresh_panel_message(interaction.guild, interaction.channel, updated)
        await interaction.followup.send("Slot description updated.", ephemeral=True)

    @slot.command(name="rename", description="Rename a slot and its channel (owner or admin)")
    @app_commands.describe(new_name="New name for this slot")
    async def slot_rename(self, interaction: discord.Interaction, new_name: str):
        slot = await db().fetchrow("SELECT * FROM slots WHERE channel_id=$1", interaction.channel.id)
        if not slot:
            return await interaction.response.send_message("Run this inside a slot channel.", ephemeral=True)
        if interaction.user.id != slot["owner_id"] and not is_admin(interaction.user):
            return await interaction.response.send_message("Only the slot owner or an admin can rename this slot.", ephemeral=True)
        await interaction.response.defer(ephemeral=True)
        updated = await db().fetchrow(
            "UPDATE slots SET name=$1 WHERE id=$2 RETURNING *", new_name[:100], slot["id"]
        )
        try:
            await interaction.channel.edit(name=f"slot-{slugify(new_name)}"[:90])
        except discord.HTTPException:
            pass
        await self._refresh_panel_message(interaction.guild, interaction.channel, updated)
        await interaction.followup.send(f"Slot renamed to **{updated['name']}**.", ephemeral=True)

    @slot.command(name="panel", description="Repost your slot ticket panel at the bottom of the channel")
    async def slot_panel(self, interaction: discord.Interaction):
        slot = await db().fetchrow("SELECT * FROM slots WHERE channel_id=$1", interaction.channel.id)
        if not slot:
            return await interaction.response.send_message("Run this inside a slot channel.", ephemeral=True)
        if interaction.user.id != slot["owner_id"] and not is_admin(interaction.user):
            return await interaction.response.send_message("Only the slot owner or an admin can repost the panel.", ephemeral=True)
        await interaction.response.defer(ephemeral=True)
        if slot["panel_message_id"]:
            try:
                old = await interaction.channel.fetch_message(slot["panel_message_id"])
                await old.delete()
            except discord.HTTPException:
                pass
        msg = await interaction.channel.send(embed=slot_panel_embed(interaction.guild, slot), view=SlotPanelView())
        await db().execute("UPDATE slots SET panel_message_id=$1 WHERE id=$2", msg.id, slot["id"])
        await interaction.followup.send("Fresh slot panel posted.", ephemeral=True)

    @slot.command(name="purge", description="Clear recent messages in your slot channel (keeps pinned & panel)")
    async def slot_purge(self, interaction: discord.Interaction, amount: app_commands.Range[int, 1, 50] = 20):
        slot = await db().fetchrow("SELECT * FROM slots WHERE channel_id=$1", interaction.channel.id)
        if not slot:
            return await interaction.response.send_message("Run this inside your slot channel.", ephemeral=True)
        if interaction.user.id != slot["owner_id"] and not is_admin(interaction.user):
            return await interaction.response.send_message("Only the slot owner or an admin can purge this channel.", ephemeral=True)
        await interaction.response.defer(ephemeral=True)
        deleted = await interaction.channel.purge(
            limit=amount,
            check=lambda m: not m.pinned and m.id != slot["panel_message_id"],
        )
        await interaction.followup.send(f"Cleared {len(deleted)} message(s).", ephemeral=True)

    @slot.command(name="lock", description="Temporarily lock a slot (admin only)")
    async def slot_lock(self, interaction: discord.Interaction, channel: Optional[discord.TextChannel] = None):
        if not await admin_gate(interaction):
            return
        ch = channel or interaction.channel
        slot = await db().fetchrow("SELECT * FROM slots WHERE channel_id=$1", ch.id)
        if not slot:
            return await interaction.response.send_message("That channel is not a registered slot.", ephemeral=True)
        await interaction.response.defer(ephemeral=True)
        updated = await db().fetchrow("UPDATE slots SET status='locked' WHERE id=$1 RETURNING *", slot["id"])
        owner = interaction.guild.get_member(slot["owner_id"])
        await ch.edit(overwrites=build_slot_overwrites(interaction.guild, owner, locked=True))
        await self._refresh_panel_message(interaction.guild, ch, updated)
        await interaction.followup.send(f"Slot {ch.mention} locked.", ephemeral=True)

    @slot.command(name="unlock", description="Unlock a locked slot (admin only)")
    async def slot_unlock(self, interaction: discord.Interaction, channel: Optional[discord.TextChannel] = None):
        if not await admin_gate(interaction):
            return
        ch = channel or interaction.channel
        slot = await db().fetchrow("SELECT * FROM slots WHERE channel_id=$1", ch.id)
        if not slot:
            return await interaction.response.send_message("That channel is not a registered slot.", ephemeral=True)
        await interaction.response.defer(ephemeral=True)
        updated = await db().fetchrow("UPDATE slots SET status='active' WHERE id=$1 RETURNING *", slot["id"])
        owner = interaction.guild.get_member(slot["owner_id"])
        await ch.edit(overwrites=build_slot_overwrites(interaction.guild, owner, locked=False))
        await self._refresh_panel_message(interaction.guild, ch, updated)
        await interaction.followup.send(f"Slot {ch.mention} unlocked.", ephemeral=True)

    @slot.command(name="extend", description="Extend or reactivate a slot duration (admin only)")
    @app_commands.describe(duration="Extra time like 7d, 30d, or lifetime", channel="Slot channel (defaults to current)")
    async def slot_extend(
        self, interaction: discord.Interaction, duration: str, channel: Optional[discord.TextChannel] = None
    ):
        if not await admin_gate(interaction):
            return
        ch = channel or interaction.channel
        slot = await db().fetchrow("SELECT * FROM slots WHERE channel_id=$1", ch.id)
        if not slot:
            return await interaction.response.send_message("That channel is not a registered slot.", ephemeral=True)

        dur_low = duration.strip().lower()
        if dur_low in {"lifetime", "perm", "permanent", "never"}:
            new_exp = None
        else:
            secs = parse_duration(duration, min_secs=3600, max_secs=365 * 86400)
            if secs is None:
                return await interaction.response.send_message(
                    "Invalid duration. Use `7d`, `30d`, `90d`, or `lifetime`.", ephemeral=True
                )
            base = slot["expires_at"] if (slot["expires_at"] and slot["expires_at"] > utcnow()) else utcnow()
            new_exp = base + datetime.timedelta(seconds=secs)

        await interaction.response.defer(ephemeral=True)
        updated = await db().fetchrow(
            "UPDATE slots SET expires_at=$1, status='active' WHERE id=$2 RETURNING *", new_exp, slot["id"]
        )
        owner = interaction.guild.get_member(slot["owner_id"])
        await ch.edit(overwrites=build_slot_overwrites(interaction.guild, owner, locked=False))
        if owner:
            role = interaction.guild.get_role(SLOT_ROLE_ID)
            if role and role not in owner.roles:
                try:
                    await owner.add_roles(role, reason=f"Slot extended by {interaction.user}")
                except discord.HTTPException:
                    pass
        await self._refresh_panel_message(interaction.guild, ch, updated)
        exp_text = discord.utils.format_dt(new_exp, "f") if new_exp else "Lifetime"
        await interaction.followup.send(f"Slot {ch.mention} extended. New expiry: {exp_text}.", ephemeral=True)

    @slot.command(name="revoke", description="Revoke a slot and optionally delete its channel (admin only)")
    async def slot_revoke(
        self,
        interaction: discord.Interaction,
        channel: Optional[discord.TextChannel] = None,
        delete_channel: bool = False,
    ):
        if not await admin_gate(interaction):
            return
        ch = channel or interaction.channel
        slot = await db().fetchrow("SELECT * FROM slots WHERE channel_id=$1", ch.id)
        if not slot:
            return await interaction.response.send_message("That channel is not a registered slot.", ephemeral=True)
        await interaction.response.defer(ephemeral=True)
        updated = await db().fetchrow("UPDATE slots SET status='revoked' WHERE id=$1 RETURNING *", slot["id"])
        await self._maybe_remove_slot_role(interaction.guild, slot["owner_id"])
        await send_log(
            interaction.guild,
            content=f"Slot **{slot['name']}** (<@{slot['owner_id']}>) revoked by {interaction.user.mention}.",
        )
        if delete_channel:
            await interaction.followup.send("Slot revoked. Deleting channel...", ephemeral=True)
            await asyncio.sleep(2)
            try:
                await ch.delete(reason=f"Slot revoked by {interaction.user}")
            except discord.HTTPException:
                pass
        else:
            owner = interaction.guild.get_member(slot["owner_id"])
            await ch.edit(overwrites=build_slot_overwrites(interaction.guild, owner, locked=True))
            await self._refresh_panel_message(interaction.guild, ch, updated)
            await interaction.followup.send(f"Slot {ch.mention} revoked and locked.", ephemeral=True)

    @slot.command(name="info", description="Check details of a slot channel")
    async def slot_info(self, interaction: discord.Interaction, channel: Optional[discord.TextChannel] = None):
        ch = channel or interaction.channel
        slot = await db().fetchrow("SELECT * FROM slots WHERE channel_id=$1", ch.id)
        if not slot:
            return await interaction.response.send_message("No slot found for that channel.", ephemeral=True)
        exp = discord.utils.format_dt(slot["expires_at"], "f") if slot["expires_at"] else "Lifetime"

        e = discord.Embed(title=f"Slot Info  •  {slot['name']}", color=COLOR, timestamp=utcnow())
        e.add_field(name="Slot ID", value=f"#{slot['id']}", inline=True)
        e.add_field(name="Channel", value=f"<#{slot['channel_id']}>", inline=True)
        e.add_field(name="Owner", value=f"<@{slot['owner_id']}>", inline=True)
        e.add_field(name="Status", value=slot["status"].capitalize(), inline=True)
        e.add_field(name="Valid Until", value=exp, inline=True)
        e.add_field(name="Created", value=discord.utils.format_dt(slot["created_at"], "d"), inline=True)
        await interaction.response.send_message(embed=e, ephemeral=True)

    @slot.command(name="list", description="List all active slots (staff only)")
    async def slot_list(self, interaction: discord.Interaction):
        if not await staff_gate(interaction):
            return
        rows = await db().fetch("SELECT * FROM slots WHERE status='active' ORDER BY id")
        if not rows:
            return await interaction.response.send_message("No active slots right now.", ephemeral=True)
        lines = []
        for r in rows:
            exp = discord.utils.format_dt(r["expires_at"], "R") if r["expires_at"] else "Lifetime"
            lines.append(f"`#{r['id']}`  <#{r['channel_id']}>  •  <@{r['owner_id']}>  •  expires {exp}")
        e = discord.Embed(title="Active Slots", description="\n".join(lines)[:4000], color=COLOR, timestamp=utcnow())
        await interaction.response.send_message(embed=e, ephemeral=True)


# ------------------------------------------------------------- order flow
class ProductSelect(discord.ui.Select):
    def __init__(self, rows, guild):
        options = []
        for r in rows[:25]:
            name, trusted = seller_info(guild, r["seller_id"])
            desc = f"{money(r['price'])} | {r['stock']} left | {name}{' (Trusted)' if trusted else ''}"
            options.append(discord.SelectOption(label=r["name"][:100], value=str(r["id"]), description=desc[:100]))
        super().__init__(placeholder="Choose a product", options=options)

    async def callback(self, interaction: discord.Interaction):
        await interaction.response.send_modal(QuantityModal(int(self.values[0])))


class ProductPickView(discord.ui.View):
    def __init__(self, rows, guild):
        super().__init__(timeout=180)
        self.add_item(ProductSelect(rows, guild))


class QuantityModal(discord.ui.Modal, title="Your Order"):
    qty = discord.ui.TextInput(label="Quantity", default="1", max_length=5)
    coupon = discord.ui.TextInput(
        label="Coupon code (optional)", placeholder="Leave empty if you don't have one",
        required=False, max_length=30,
    )

    def __init__(self, product_id: int):
        super().__init__()
        self.product_id = product_id

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        channel = interaction.channel

        if await active_order(channel.id, ("awaiting_payment", "pending_review", "paid")):
            return await interaction.followup.send("You already have an order in progress in this ticket.", ephemeral=True)
        try:
            qty = int(self.qty.value)
            if qty < 1:
                raise ValueError
        except ValueError:
            return await interaction.followup.send(
                "That quantity doesn't look right. Please enter a whole number like 1 or 2.", ephemeral=True
            )

        p = await pool.fetchrow("SELECT * FROM products WHERE id=$1", self.product_id)
        if not p or p["stock"] < qty:
            left = p["stock"] if p else 0
            return await interaction.followup.send(
                f"Sorry, only {left} of that left right now. Try a smaller quantity.", ephemeral=True
            )
        if p["seller_id"] == interaction.user.id:
            return await interaction.followup.send("That's your own listing, so you can't order it.", ephemeral=True)

        total = p["price"] * qty
        code = (self.coupon.value or "").strip().upper()
        used_code = None
        if code:
            c = await pool.fetchrow("SELECT * FROM coupons WHERE code=$1", code)
            if not c or (c["uses_left"] is not None and c["uses_left"] <= 0):
                return await interaction.followup.send(
                    "That coupon code isn't valid or has run out. Double-check it, or leave it empty to continue.",
                    ephemeral=True,
                )
            total = total * (100 - c["percent"]) / 100
            used_code = code

        o = await pool.fetchrow(
            "INSERT INTO orders(channel_id,user_id,seller_id,product_id,product_name,qty,total,coupon,status) "
            "VALUES($1,$2,$3,$4,$5,$6,$7,$8,'awaiting_payment') RETURNING *",
            channel.id, interaction.user.id, p["seller_id"], p["id"], p["name"], qty, total, used_code,
        )

        seller = interaction.guild.get_member(p["seller_id"])
        if seller:
            await channel.set_permissions(
                seller, view_channel=True, send_messages=True, attach_files=True, read_message_history=True
            )

        pay = await pool.fetchval("SELECT payment FROM sellers WHERE user_id=$1", p["seller_id"])
        pay = pay or "The seller will share the payment details with you here in a moment."
        e = order_embed(
            interaction.guild, o, "Order Created",
            f"Nice pick, {interaction.user.mention}. Here's your summary.\n"
            "Once you've paid, press **I've Paid** and share your transaction ID. "
            "Please share the blockchain transaction ID and a payment screenshot in this chat.",
        )
        e.add_field(name="How to pay", value=quote(pay), inline=False)
        await channel.send(
            content=f"<@{p['seller_id']}>, you've got a new order.", embed=e, view=PayView()
        )
        await interaction.followup.send(
            f"Order #{o['id']} is ready. Check the ticket for payment steps.", ephemeral=True
        )


class ProofModal(discord.ui.Modal, title="Payment Details"):
    txn = discord.ui.TextInput(label="Blockchain transaction ID", placeholder="Transaction hash from the blockchain explorer", max_length=100)
    note = discord.ui.TextInput(label="Note (optional)", style=LONG, required=False, max_length=300)

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        o = await active_order(interaction.channel.id, ("awaiting_payment",))
        if not o:
            return await interaction.followup.send("There's no order waiting for payment here.", ephemeral=True)
        o = await pool.fetchrow(
            "UPDATE orders SET status='pending_review', proof=$1 WHERE id=$2 RETURNING *", self.txn.value, o["id"]
        )
        if interaction.message:
            await interaction.message.edit(view=None)

        e = order_embed(
            interaction.guild, o, "Payment Submitted",
            "Thanks. The seller is checking your payment now. This usually doesn't take long.",
        )
        e.add_field(name="Transaction ID", value=f"`{self.txn.value}`", inline=False)
        if self.note.value:
            e.add_field(name="Note", value=quote(self.note.value), inline=False)
        await interaction.channel.send(content=f"<@{o['seller_id']}>", embed=e, view=ReviewView())
        await interaction.followup.send("Got it. We'll confirm shortly.", ephemeral=True)


class PayView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="I've Paid", style=discord.ButtonStyle.success, custom_id="store:paid")
    async def paid(self, interaction: discord.Interaction, button: discord.ui.Button):
        o = await active_order(interaction.channel.id, ("awaiting_payment",))
        if not o:
            return await interaction.response.send_message("There's no order waiting for payment here.", ephemeral=True)
        if interaction.user.id != o["user_id"] and not can_manage(interaction.user, o):
            return await interaction.response.send_message("Only the buyer can do this.", ephemeral=True)
        await interaction.response.send_modal(ProofModal())

    @discord.ui.button(label="Cancel Order", style=discord.ButtonStyle.secondary, custom_id="store:cancel")
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        o = await active_order(interaction.channel.id, ("awaiting_payment", "pending_review"))
        if not o:
            return await interaction.response.send_message("There's nothing to cancel here.", ephemeral=True)
        if interaction.user.id != o["user_id"] and not can_manage(interaction.user, o):
            return await interaction.response.send_message("Only the buyer, seller or our team can cancel this.", ephemeral=True)
        await interaction.response.defer()
        await pool.execute("UPDATE orders SET status='cancelled' WHERE id=$1", o["id"])
        await interaction.message.edit(view=None)
        await interaction.followup.send(f"Order #{o['id']} has been cancelled. You can start a new one anytime.")


class ReviewView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Approve Payment", style=discord.ButtonStyle.success, custom_id="store:approve")
    async def approve(self, interaction: discord.Interaction, button: discord.ui.Button):
        o = await active_order(interaction.channel.id, ("pending_review",))
        if not o:
            return await interaction.response.send_message("There's no payment waiting for review.", ephemeral=True)
        if not can_manage(interaction.user, o):
            return await interaction.response.send_message("Only the seller or our team can approve payments.", ephemeral=True)
        await interaction.response.defer()

        row = await pool.fetchrow(
            "UPDATE products SET stock = stock - $1 WHERE id=$2 AND stock >= $1 RETURNING stock, name",
            o["qty"], o["product_id"],
        )
        if not row:
            return await interaction.followup.send(
                "Stock ran out before this was approved. Restock the product or adjust the order first.", ephemeral=True
            )
        if o["coupon"]:
            await pool.execute(
                "UPDATE coupons SET uses_left = uses_left - 1 WHERE code=$1 AND uses_left IS NOT NULL", o["coupon"]
            )
        o = await pool.fetchrow("UPDATE orders SET status='paid' WHERE id=$1 RETURNING *", o["id"])
        await interaction.message.edit(view=None)

        e = order_embed(
            interaction.guild, o, "Payment Confirmed",
            f"All good, <@{o['user_id']}>. Your payment is confirmed and your order is being prepared now.",
            color=GREEN,
        )
        await interaction.followup.send(embed=e, view=DeliverView())

        if row["stock"] <= LOW_STOCK:
            await send_log(
                interaction.guild,
                content=f"Low stock alert: **{row['name']}** (seller <@{o['seller_id']}>) has {row['stock']} left.",
            )

    @discord.ui.button(label="Reject Payment", style=discord.ButtonStyle.danger, custom_id="store:reject")
    async def reject(self, interaction: discord.Interaction, button: discord.ui.Button):
        o = await active_order(interaction.channel.id, ("pending_review",))
        if not o:
            return await interaction.response.send_message("There's no payment waiting for review.", ephemeral=True)
        if not can_manage(interaction.user, o):
            return await interaction.response.send_message("Only the seller or our team can review payments.", ephemeral=True)
        await interaction.response.defer()
        await pool.execute("UPDATE orders SET status='awaiting_payment' WHERE id=$1", o["id"])
        await interaction.message.edit(view=None)
        await interaction.followup.send(
            f"<@{o['user_id']}>, we couldn't verify that payment. Please double-check the transaction ID and try again, "
            "or tell us here if something looks off.",
            view=PayView(),
        )


class DeliverModal(discord.ui.Modal, title="Deliver Order"):
    details = discord.ui.TextInput(
        label="Delivery details (optional)", style=LONG, required=False, max_length=1500,
        placeholder="Keys, credentials, links or instructions for the buyer",
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer()
        o = await active_order(interaction.channel.id, ("paid",))
        if not o:
            return await interaction.followup.send("There's no paid order waiting for delivery.", ephemeral=True)
        if not can_manage(interaction.user, o):
            return await interaction.followup.send("Only the seller or our team can deliver this order.", ephemeral=True)
        o = await pool.fetchrow("UPDATE orders SET status='delivered' WHERE id=$1 RETURNING *", o["id"])
        if interaction.message:
            await interaction.message.edit(view=None)

        buyer = interaction.guild.get_member(o["user_id"])
        role = interaction.guild.get_role(CUSTOMER_ROLE_ID)
        if buyer and role and role not in buyer.roles:
            try:
                await buyer.add_roles(role, reason=f"Order #{o['id']} delivered")
            except discord.HTTPException:
                pass

        e = order_embed(
            interaction.guild, o, "Order Delivered",
            f"Here you go, <@{o['user_id']}>. Your order is complete. Thank you for shopping with us.",
            color=GREEN,
        )
        if self.details.value:
            e.add_field(name="Delivery", value=quote(self.details.value), inline=False)
        await interaction.followup.send(embed=e)
        await interaction.channel.send(
            f"<@{o['user_id']}>, if you're happy with everything, a quick vouch really helps the seller out. It only takes a few seconds.",
            view=VouchView(),
        )
        await send_log(
            interaction.guild,
            content=(
                f"Order #{o['id']} delivered by {interaction.user.mention}: {o['product_name']} x{o['qty']} "
                f"for {money(o['total'])} (seller <@{o['seller_id']}>)"
            ),
        )


class DeliverView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Mark Delivered", style=discord.ButtonStyle.primary, custom_id="store:deliver")
    async def deliver(self, interaction: discord.Interaction, button: discord.ui.Button):
        o = await active_order(interaction.channel.id, ("paid",))
        if not o:
            return await interaction.response.send_message("There's no paid order waiting for delivery.", ephemeral=True)
        if not can_manage(interaction.user, o):
            return await interaction.response.send_message("Only the seller or our team can deliver orders.", ephemeral=True)
        await interaction.response.send_modal(DeliverModal())


class VouchModal(discord.ui.Modal, title="Leave a Vouch"):
    rating = discord.ui.TextInput(label="Rating (1 to 5)", default="5", max_length=1)
    comment = discord.ui.TextInput(
        label="How was your experience?", style=LONG, required=False, max_length=400,
        placeholder="Anything you'd like other buyers to know",
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        o = await pool.fetchrow(
            "SELECT * FROM orders WHERE channel_id=$1 AND status='delivered' AND vouched=FALSE ORDER BY id DESC LIMIT 1",
            interaction.channel.id,
        )
        if not o:
            return await interaction.followup.send("There's no delivered order here waiting for a vouch.", ephemeral=True)
        if interaction.user.id != o["user_id"]:
            return await interaction.followup.send("Only the buyer can leave a vouch for this order.", ephemeral=True)
        if self.rating.value not in {"1", "2", "3", "4", "5"}:
            return await interaction.followup.send("Please enter a rating from 1 to 5.", ephemeral=True)

        ch = interaction.guild.get_channel(VOUCH_CHANNEL_ID)
        if ch:
            e = discord.Embed(
                title=f"Vouch: {self.rating.value}/5",
                description=quote(self.comment.value or "No comment left."),
                color=COLOR,
                timestamp=discord.utils.utcnow(),
            )
            e.add_field(name="Product", value=f"{o['product_name']} x{o['qty']}", inline=True)
            e.add_field(name="Seller", value=f"<@{o['seller_id']}>", inline=True)
            e.set_author(name=interaction.user.display_name, icon_url=interaction.user.display_avatar.url)
            await ch.send(embed=e)
        await pool.execute("UPDATE orders SET vouched=TRUE WHERE id=$1", o["id"])
        if interaction.message:
            await interaction.message.edit(view=None)
        await interaction.followup.send("Thank you, that means a lot. Your vouch has been posted.", ephemeral=True)


class VouchView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Leave a Vouch", style=discord.ButtonStyle.success, custom_id="store:vouch")
    async def vouch(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.send_modal(VouchModal())


class PaymentModal(discord.ui.Modal, title="Your Crypto Payment Details"):
    def __init__(self, current: str):
        super().__init__()
        self.info = discord.ui.TextInput(
            label="Crypto payment details shown to buyers", style=LONG, max_length=900,
            placeholder="Coin/token, network, wallet address, and any required memo/tag", default=current or None,
        )
        self.add_item(self.info)

    async def on_submit(self, interaction: discord.Interaction):
        await pool.execute(
            "INSERT INTO sellers(user_id, payment) VALUES($1,$2) "
            "ON CONFLICT (user_id) DO UPDATE SET payment=$2",
            interaction.user.id, self.info.value,
        )
        await interaction.response.send_message("Your payment instructions are saved.", ephemeral=True)


# ------------------------------------------------------------------ invites
async def refresh_invites(guild: discord.Guild):
    try:
        invs = await guild.invites()
    except discord.Forbidden:
        print("[invites] Cannot read invite uses; grant the bot Manage Server permission.", flush=True)
        return None
    except discord.HTTPException as exc:
        print(f"[invites] Invite list request failed with HTTP {exc.status}.", flush=True)
        return None
    return {
        i.code: (i.uses or 0, i.inviter.id if i.inviter else None, i.max_uses or 0)
        for i in invs
    }


async def invite_stats(user_id: int) -> dict:
    r = await db().fetchrow(
        """SELECT COUNT(*) AS total,
                  COUNT(*) FILTER (WHERE left_server) AS left_c,
                  COUNT(*) FILTER (WHERE fake) AS fake_c,
                  COUNT(*) FILTER (WHERE rejoined) AS rejoin_c,
                  COUNT(*) FILTER (WHERE NOT left_server AND NOT fake AND NOT rejoined) AS real_c
           FROM invite_joins WHERE inviter_id=$1""",
        user_id,
    )
    bonus = await db().fetchval("SELECT amount FROM invite_bonus WHERE user_id=$1", user_id) or 0
    return {
        "total": r["total"],
        "left": r["left_c"],
        "fake": r["fake_c"],
        "rejoined": r["rejoin_c"],
        "bonus": bonus,
        "real": r["real_c"] + bonus,
    }


async def reset_user_invites(user_id: int) -> tuple[int, int]:
    res = await db().execute(
        "UPDATE invite_joins SET inviter_id=NULL, code=NULL WHERE inviter_id=$1",
        user_id,
    )
    cleared_joins = int(res.split()[-1])
    cleared_bonus = await db().fetchval(
        "DELETE FROM invite_bonus WHERE user_id=$1 RETURNING amount",
        user_id,
    ) or 0
    return cleared_joins, cleared_bonus


async def reset_all_invites() -> tuple[int, int]:
    res_joins = await db().execute(
        "UPDATE invite_joins SET inviter_id=NULL, code=NULL WHERE inviter_id IS NOT NULL"
    )
    cleared_joins = int(res_joins.split()[-1])
    res_bonus = await db().execute("DELETE FROM invite_bonus")
    cleared_bonus_users = int(res_bonus.split()[-1])
    return cleared_joins, cleared_bonus_users


def format_account_age(days: int) -> str:
    if days >= 365:
        years = days // 365
        months = (days % 365) // 30
        return f"{years}y {months}m ({days}d)" if months else f"{years}y ({days}d)"
    if days >= 30:
        months = days // 30
        return f"{months}m ({days}d)"
    return f"{days}d"


def invite_row_status(r) -> str:
    flags = []
    if r["left_server"]:
        flags.append("Left")
    if r["rejoined"]:
        flags.append("Rejoined")
    if r["fake"]:
        flags.append("Fake")
    return ", ".join(flags) if flags else "Active"


def build_invite_details_embed(member: discord.Member, stats: dict, rows: list, page: int, per_page: int = 8) -> discord.Embed:
    total_pages = max(1, math.ceil(len(rows) / per_page))
    page = max(0, min(page, total_pages - 1))
    chunk = rows[page * per_page : (page + 1) * per_page]

    header = (
        f"**Active:** {stats['real']}  •  **Joined:** {stats['total']}  •  **Left:** {stats['left']}  •  "
        f"**Rejoined:** {stats['rejoined']}  •  **Fake:** {stats['fake']}"
    )
    if stats["bonus"]:
        header += f"  •  **Bonus:** {stats['bonus']:+d}"

    if not chunk:
        body = "No invited members recorded for this user yet."
    else:
        lines = []
        now = utcnow()
        start_idx = page * per_page + 1
        for idx, r in enumerate(chunk, start_idx):
            created_at = discord.utils.snowflake_time(r["member_id"])
            age_days = max(0, (now - created_at).days)
            age_str = format_account_age(age_days)
            joined_dt = r["joined_at"]
            joined_str = (
                f"{discord.utils.format_dt(joined_dt, 'd')} ({discord.utils.format_dt(joined_dt, 'R')})"
                if joined_dt
                else "Unknown"
            )
            status = invite_row_status(r)
            lines.append(
                f"`{idx:>2}.` <@{r['member_id']}>  •  **{status}**\n"
                f"      Joined: {joined_str}  •  Account Age: **{age_str}**"
            )
        body = "\n".join(lines)

    e = discord.Embed(
        title=f"{member.display_name}'s Invite Details",
        description=f"{header}\n\n{body}"[:4096],
        color=COLOR,
        timestamp=utcnow(),
    )
    e.set_thumbnail(url=member.display_avatar.url)
    e.set_footer(text=f"Page {page + 1}/{total_pages}  •  Showing {len(chunk)} of {len(rows)} invited member(s)")
    return e


class InviteDetailsView(discord.ui.View):
    def __init__(self, member: discord.Member, stats: dict, rows: list, page: int = 0, per_page: int = 8):
        super().__init__(timeout=180)
        self.member = member
        self.stats = stats
        self.rows = rows
        self.page = page
        self.per_page = per_page
        self.total_pages = max(1, math.ceil(len(rows) / per_page))
        self._sync_buttons()

    def _sync_buttons(self):
        self.prev_btn.disabled = self.page <= 0
        self.next_btn.disabled = self.page >= self.total_pages - 1

    @discord.ui.button(label="Previous", style=discord.ButtonStyle.secondary)
    async def prev_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.page = max(0, self.page - 1)
        self._sync_buttons()
        await interaction.response.edit_message(
            embed=build_invite_details_embed(self.member, self.stats, self.rows, self.page, self.per_page),
            view=self,
        )

    @discord.ui.button(label="Next", style=discord.ButtonStyle.secondary)
    async def next_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.page = min(self.total_pages - 1, self.page + 1)
        self._sync_buttons()
        await interaction.response.edit_message(
            embed=build_invite_details_embed(self.member, self.stats, self.rows, self.page, self.per_page),
            view=self,
        )


class InviteStatsView(discord.ui.View):
    def __init__(self, target: discord.Member, has_records: bool):
        super().__init__(timeout=180)
        self.target = target
        self.details_btn.disabled = not has_records

    @discord.ui.button(label="View Invited Members", style=discord.ButtonStyle.primary)
    async def details_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        stats = await invite_stats(self.target.id)
        rows = await db().fetch(
            """SELECT member_id, code, joined_at, left_server, fake, rejoined
               FROM invite_joins
               WHERE inviter_id=$1
               ORDER BY joined_at DESC""",
            self.target.id,
        )
        view = InviteDetailsView(self.target, stats, rows, page=0)
        embed = build_invite_details_embed(self.target, stats, rows, page=0)
        await interaction.response.send_message(embed=embed, view=view, ephemeral=True)


async def invite_embed(member: discord.Member):
    s = await invite_stats(member.id)
    rank = "Unranked"
    if s["real"] > 0:
        higher = await db().fetchval(TOTALS_SQL + "SELECT COUNT(*) FROM totals WHERE total > $1", s["real"])
        rank = f"#{higher + 1}"
    inviter = await db().fetchval("SELECT inviter_id FROM invite_joins WHERE member_id=$1", member.id)

    active_word = "invite" if s["real"] == 1 else "invites"
    lines = [
        f"{member.mention} currently has **{s['real']} active {active_word}**.",
        "",
        f"**Joined:** {s['total']}",
        f"**Left:** {s['left']}",
        f"**Rejoined:** {s['rejoined']}",
        f"**Fake:** {s['fake']}",
    ]
    if s["bonus"]:
        lines.append(f"**Bonus:** {s['bonus']:+d}")

    e = discord.Embed(
        title=f"{member.display_name}'s Invites",
        description="\n".join(lines),
        color=COLOR,
        timestamp=utcnow(),
    )
    e.set_thumbnail(url=member.display_avatar.url)
    e.add_field(name="Server Rank", value=rank, inline=True)
    e.add_field(name="Invited By", value=f"<@{inviter}>" if inviter else "Unknown", inline=True)
    e.set_footer(text="Accounts under 3 months (90 days) old count as fake  •  Rejoins don't count as active")
    return e, s


class ResetInvitesConfirmView(discord.ui.View):
    def __init__(self, requester_id: int, target: discord.Member):
        super().__init__(timeout=30)
        self.requester_id = requester_id
        self.target = target

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.requester_id:
            await interaction.response.send_message("Only the person who ran this command can use these buttons.", ephemeral=True)
            return False
        return True

    @discord.ui.button(label="Yes, Reset Everything", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        cleared_joins, cleared_bonus = await reset_user_invites(self.target.id)
        if self.target.id == self.requester_id:
            desc = "All of your invites and bonus invites have been wiped clean."
        else:
            desc = f"All invites and bonus invites for {self.target.mention} have been wiped clean."
        e = discord.Embed(
            title="Invites Reset",
            description=(
                f"{desc}\n\n**Cleared Joins:** {cleared_joins}\n**Cleared Bonus:** {cleared_bonus:+d}"
                if cleared_bonus
                else f"{desc}\n\n**Cleared Joins:** {cleared_joins}"
            ),
            color=GREEN,
            timestamp=utcnow(),
        )
        await interaction.response.edit_message(embed=e, view=None)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        e = discord.Embed(
            title="Reset Cancelled",
            description="Nothing was changed. All invites are still intact.",
            color=GREY,
        )
        await interaction.response.edit_message(embed=e, view=None)


class ResetAllInvitesConfirmView(discord.ui.View):
    def __init__(self, requester_id: int):
        super().__init__(timeout=30)
        self.requester_id = requester_id

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.requester_id or not is_admin(interaction.user):
            await interaction.response.send_message("Only the admin who ran this command can confirm it.", ephemeral=True)
            return False
        return True

    @discord.ui.button(label="Yes, Wipe Entire Server", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        cleared_joins, cleared_bonus_users = await reset_all_invites()
        e = discord.Embed(
            title="Server Invites Reset",
            description=(
                "All invites and bonus invites across the entire server have been reset to zero.\n\n"
                f"**Cleared Invite Links:** {cleared_joins}\n"
                f"**Cleared Bonus Profiles:** {cleared_bonus_users}"
            ),
            color=GREEN,
            timestamp=utcnow(),
        )
        await interaction.response.edit_message(embed=e, view=None)
        if interaction.guild:
            await send_log(
                interaction.guild,
                content=(
                    f"Whole-server invite reset executed by {interaction.user.mention} "
                    f"(cleared {cleared_joins} invite record(s), {cleared_bonus_users} bonus profile(s))."
                ),
            )

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        e = discord.Embed(
            title="Reset Cancelled",
            description="No server invites were changed.",
            color=GREY,
        )
        await interaction.response.edit_message(embed=e, view=None)


# ---------------------------------------------------------------- giveaways
def requirement_lines(gw) -> list:
    reqs = []
    if gw["required_role_id"]:
        reqs.append(f"Must have <@&{gw['required_role_id']}>")
    if gw["min_invites"]:
        reqs.append(f"At least **{gw['min_invites']}** active invites")
    return reqs


def active_embed(gw, entries: int = 0) -> discord.Embed:
    ends = gw["ends_at"]
    reqs = requirement_lines(gw)
    lines = [
        f"**Hosted by:** <@{gw['host_id']}>",
        f"**Winners:** {gw['winners']}",
        f"**Entries:** {entries}",
        f"**Ends:** {discord.utils.format_dt(ends, 'R')} ({discord.utils.format_dt(ends, 'f')})",
        "**Requirements (info only; not checked):** " + (", ".join(reqs) if reqs else "None"),
        "",
        f"React with {GIVEAWAY_EMOJI} below to enter or remove your reaction to leave. Anyone can enter!",
    ]
    e = discord.Embed(title=gw["prize"], description="\n".join(lines), color=COLOR, timestamp=ends)
    e.set_footer(text=f"Giveaway #{gw['id']}  •  Ends")
    return e


def ended_embed(gw, winners, entries) -> discord.Embed:
    mentions = " ".join(f"<@{w}>" for w in winners) if winners else "No participants"
    lines = [
        f"**Winner{'s' if len(winners) != 1 else ''}:** {mentions}",
        f"**Hosted by:** <@{gw['host_id']}>",
        f"**Entries:** {entries}",
        f"**Ended:** {discord.utils.format_dt(utcnow(), 'f')}",
    ]
    e = discord.Embed(title=gw["prize"], description="\n".join(lines), color=GREY)
    e.set_footer(text=f"Giveaway #{gw['id']}  •  Ended")
    return e


async def refresh_giveaway_embed(guild: discord.Guild, gw):
    channel = guild.get_channel(gw["channel_id"])
    if not channel or not gw["message_id"]:
        return
    count = await db().fetchval("SELECT COUNT(*) FROM giveaway_entries WHERE giveaway_id=$1", gw["id"])
    try:
        msg = await channel.fetch_message(gw["message_id"])
        await msg.edit(embed=active_embed(gw, count))
    except discord.HTTPException:
        pass




class Extras(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.invite_cache = {}
        self.invite_cache_ready = False
        self.invite_lock = asyncio.Lock()
        self.pending_invite_uses = deque()
        self.reply_cooldowns = {}

    async def cog_load(self):
        self.giveaway_loop.start()

    async def cog_unload(self):
        self.giveaway_loop.cancel()

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message):
        if not message.guild or message.author.bot or not message.content.strip():
            return
        # /msg temporarily receives the admin's source message; don't let
        # auto-replies leak an unrelated second message while it is relayed.
        if (message.channel.id, message.author.id) in pending_msg_relays:
            return
        if re.match(r"^\+shizu(?:\s|$)", message.content, re.IGNORECASE):
            return
        prefix = self.bot.command_prefix
        if isinstance(prefix, str) and message.content.startswith(prefix):
            return
        text = message.content.casefold()
        # Payment related messages should not trigger automatic replies.
        if re.search(r"\b(pay|payment|payments)\b", text):
            return
        try:
            rules = await db().fetch("SELECT id, keywords, response FROM auto_replies ORDER BY id")
        except Exception as exc:
            print(f"Auto-reply lookup failed: {exc!r}", flush=True)
            return
        response = None
        rule_id = None
        for rule in rules:
            if any(keyword.casefold() in text for keyword in rule["keywords"]):
                response = rule["response"]
                rule_id = rule["id"]
                break
        if response is None:
            return
        if not await claim_message_action(message.id, "auto_reply"):
            return
        cooldown_key = (message.channel.id, message.author.id, rule_id)
        now = utcnow().timestamp()
        if now - self.reply_cooldowns.get(cooldown_key, 0) < 12:
            return
        self.reply_cooldowns[cooldown_key] = now
        try:
            await message.channel.send(response, allowed_mentions=discord.AllowedMentions.none())
        except discord.HTTPException:
            pass

    # ------------------------------------------------------ reaction giveaways
    @commands.Cog.listener()
    async def on_raw_reaction_add(self, payload: discord.RawReactionActionEvent):
        if payload.guild_id != GUILD_ID or payload.user_id == self.bot.user.id:
            return
        if str(payload.emoji) != GIVEAWAY_EMOJI:
            return
        gw = await db().fetchrow(
            "SELECT * FROM giveaways WHERE message_id=$1 AND status='active'", payload.message_id
        )
        if not gw or gw["ends_at"] <= utcnow():
            return
        guild = self.bot.get_guild(payload.guild_id)
        member = guild.get_member(payload.user_id) if guild else None
        if member is None and guild:
            try:
                member = await guild.fetch_member(payload.user_id)
            except discord.HTTPException:
                return
        if not member or member.bot:
            return
        await db().execute(
            "INSERT INTO giveaway_entries(giveaway_id,user_id) VALUES($1,$2) ON CONFLICT DO NOTHING",
            gw["id"], member.id,
        )
        await refresh_giveaway_embed(guild, gw)

    @commands.Cog.listener()
    async def on_raw_reaction_remove(self, payload: discord.RawReactionActionEvent):
        if payload.guild_id != GUILD_ID or str(payload.emoji) != GIVEAWAY_EMOJI:
            return
        gw_id = await db().fetchval(
            "SELECT id FROM giveaways WHERE message_id=$1 AND status='active'", payload.message_id
        )
        if gw_id:
            await db().execute(
                "DELETE FROM giveaway_entries WHERE giveaway_id=$1 AND user_id=$2", gw_id, payload.user_id
            )
            guild = self.bot.get_guild(payload.guild_id)
            if guild:
                gw = await db().fetchrow("SELECT * FROM giveaways WHERE id=$1", gw_id)
                if gw:
                    await refresh_giveaway_embed(guild, gw)

    # ------------------------------------------------------ invite tracking
    def _queue_invite_uses(self, code: str, inviter_id: Optional[int], count: int):
        if inviter_id is not None:
            self.pending_invite_uses.extend((code, inviter_id) for _ in range(min(count, 1000)))

    async def _consume_invite_join(self, guild: discord.Guild):
        # Serializing the API snapshot and cache update prevents overlapping join
        # handlers from reading the same delta and dropping one attribution.
        # Let Discord finish updating invite-use counts before taking the snapshot.
        await asyncio.sleep(1.2)
        async with self.invite_lock:
            new = await refresh_invites(guild)
            if new is not None:
                if not self.invite_cache_ready:
                    # The first snapshot is a baseline, not newly used invites.
                    self.invite_cache = new
                    self.invite_cache_ready = True
                else:
                    old = self.invite_cache
                    for code, (uses, inviter_id, _max_uses) in new.items():
                        previous_uses = old.get(code, (0, inviter_id, 0))[0]
                        if uses > previous_uses:
                            self._queue_invite_uses(code, inviter_id, uses - previous_uses)

                    # Discord removes an invite after its final allowed use.
                    # Recover exhausted one-use deltas even when several such
                    # links disappear between consecutive join events.
                    missing = [code for code in old if code not in new]
                    for code in missing:
                        previous_uses, inviter_id, max_uses = old[code]
                        if max_uses > 0 and previous_uses < max_uses <= previous_uses + 1:
                            self._queue_invite_uses(code, inviter_id, 1)
                    self.invite_cache = new

            if self.pending_invite_uses:
                return self.pending_invite_uses.popleft()
            return None, None

    @commands.Cog.listener()
    async def on_ready(self):
        print(
            f"[invites] Gateway intents: members={self.bot.intents.members}, "
            f"invites={self.bot.intents.invites}; enable Server Members Intent in the Developer Portal.",
            flush=True,
        )
        guild = self.bot.get_guild(GUILD_ID)
        if guild is None:
            print(f"[invites] Could not initialize: GUILD_ID={GUILD_ID} is not in the bot's server cache.", flush=True)
            return
        async with self.invite_lock:
            cache = await refresh_invites(guild)
            self.pending_invite_uses.clear()
            if cache is None:
                self.invite_cache_ready = False
                print("[invites] Tracking cannot attribute joins until the invite permission is fixed.", flush=True)
            else:
                self.invite_cache = cache
                self.invite_cache_ready = True
                print(f"[invites] Ready; cached {len(cache)} active invite(s).", flush=True)

    @commands.Cog.listener()
    async def on_invite_create(self, invite: discord.Invite):
        if invite.guild and invite.guild.id == GUILD_ID:
            async with self.invite_lock:
                # New invites start at zero; a use that happens before this
                # gateway event is handled will be caught by the next snapshot.
                self.invite_cache.setdefault(
                    invite.code,
                    (0, invite.inviter.id if invite.inviter else None, invite.max_uses or 0),
                )

    @commands.Cog.listener()
    async def on_invite_delete(self, invite: discord.Invite):
        if invite.guild and invite.guild.id == GUILD_ID:
            async with self.invite_lock:
                cached = self.invite_cache.get(invite.code)
                used = invite.uses
                if cached and used is not None and used > cached[0]:
                    self._queue_invite_uses(invite.code, cached[1], used - cached[0])
                    self.invite_cache.pop(invite.code, None)

    @commands.Cog.listener()
    async def on_member_join(self, member: discord.Member):
        if member.guild.id != GUILD_ID:
            return
        code, inviter_id = await self._consume_invite_join(member.guild)
        if member.bot:
            return

        previous = await db().fetchrow(
            "SELECT inviter_id,code FROM invite_joins WHERE member_id=$1", member.id
        )
        rejoined = previous is not None
        age_days = (utcnow() - member.created_at).days
        fake = age_days < FAKE_DAYS or inviter_id == member.id

        await db().execute(
            """INSERT INTO invite_joins(member_id, inviter_id, code, fake, rejoined) VALUES($1,$2,$3,$4,$5)
               ON CONFLICT (member_id) DO UPDATE SET
                   inviter_id=COALESCE(invite_joins.inviter_id, EXCLUDED.inviter_id),
                   code=COALESCE(invite_joins.code, EXCLUDED.code),
                   joined_at=now(),
                   left_server=FALSE,
                   fake=EXCLUDED.fake,
                   rejoined=TRUE""",
            member.id, inviter_id, code, fake, rejoined,
        )
        print(
            f"[invites] join member={member.id} inviter={inviter_id or 'unknown'} "
            f"code={code or 'unknown'} fake={fake} rejoined={rejoined}",
            flush=True,
        )

        ch = member.guild.get_channel(INVITE_LOG_CHANNEL_ID) if INVITE_LOG_CHANNEL_ID else None
        if ch:
            flags = []
            if rejoined:
                flags.append("Rejoined")
            if fake:
                reason = "Self-invite" if inviter_id == member.id else "Fake (under 3 months old)"
                flags.append(reason)
            status_text = ", ".join(flags) if flags else "Valid invite"

            e = discord.Embed(
                title="Member Rejoined" if rejoined else "Member Joined",
                description=f"{member.mention} {'came back to' if rejoined else 'joined'} the server.",
                color=COLOR,
                timestamp=utcnow(),
            )
            e.set_thumbnail(url=member.display_avatar.url)
            e.add_field(name="Account Age", value=format_account_age(age_days), inline=True)
            if inviter_id:
                s = await invite_stats(inviter_id)
                e.add_field(name="Invited By", value=f"<@{inviter_id}> ({s['real']} active)", inline=True)
            else:
                e.add_field(name="Invited By", value="Unknown", inline=True)
            e.add_field(name="Invite Status", value=status_text, inline=False)
            try:
                await ch.send(embed=e)
            except discord.HTTPException:
                pass

    @commands.Cog.listener()
    async def on_member_remove(self, member: discord.Member):
        if member.guild.id == GUILD_ID:
            await db().execute("UPDATE invite_joins SET left_server=TRUE WHERE member_id=$1", member.id)

    @commands.Cog.listener()
    async def on_command_error(self, ctx, error):
        if isinstance(error, commands.CommandNotFound):
            return
        if isinstance(error, commands.MemberNotFound):
            return await ctx.send("I couldn't find that member.")
        print(f"Command error: {error!r}", flush=True)

    @commands.hybrid_command(
        name="invites", aliases=["i", "inv"], description="Check invite stats for yourself or another member"
    )
    async def invites(self, ctx: commands.Context, member: Optional[discord.Member] = None):
        if ctx.guild is None:
            return
        await ctx.defer()
        member = member or ctx.author
        embed, stats = await invite_embed(member)
        await ctx.send(embed=embed, view=InviteStatsView(member, has_records=stats["total"] > 0))

    @commands.hybrid_command(
        name="invites_details",
        aliases=["id", "invdetails", "invited"],
        description="See who a member invited, when they joined, and their account age",
    )
    async def invites_details(self, ctx: commands.Context, member: Optional[discord.Member] = None):
        if ctx.guild is None:
            return
        await ctx.defer()
        member = member or ctx.author
        stats = await invite_stats(member.id)
        rows = await db().fetch(
            """SELECT member_id, code, joined_at, left_server, fake, rejoined
               FROM invite_joins
               WHERE inviter_id=$1
               ORDER BY joined_at DESC""",
            member.id,
        )
        embed = build_invite_details_embed(member, stats, rows, page=0)
        view = InviteDetailsView(member, stats, rows, page=0) if rows else None
        await ctx.send(embed=embed, view=view)

    @commands.hybrid_command(
        name="invite_leaderboard", aliases=["ilb", "topinvites"], description="Top inviters in the server"
    )
    async def invite_leaderboard(self, ctx: commands.Context):
        if ctx.guild is None:
            return
        await ctx.defer()
        rows = await db().fetch(
            TOTALS_SQL + "SELECT uid, total FROM totals WHERE total > 0 ORDER BY total DESC LIMIT 10"
        )
        if not rows:
            return await ctx.send("No active invites yet. Invites will show up here as people join.")
        lines = [
            f"`{i:>2}.`  <@{r['uid']}>  •  **{r['total']}** active invite{'s' if r['total'] != 1 else ''}"
            for i, r in enumerate(rows, 1)
        ]
        e = discord.Embed(title=f"{BRAND_NAME}  •  Invite Leaderboard", description="\n".join(lines), color=COLOR, timestamp=utcnow())
        e.set_footer(text="Top 10 members by active invites")
        await ctx.send(embed=e)

    @commands.command(name="ri")
    async def reset_invites_prefix(self, ctx: commands.Context, member: Optional[discord.Member] = None):
        if ctx.guild is None:
            return
        if member is not None and member.id != ctx.author.id:
            if not is_admin(ctx.author):
                return await ctx.send("You can only reset your own invites. Just type `-ri` without mentioning anyone.")
            target = member
        else:
            target = ctx.author

        s = await invite_stats(target.id)
        if s["total"] == 0 and s["bonus"] == 0:
            msg = "You don't have any invites to reset." if target.id == ctx.author.id else f"{target.mention} doesn't have any invites to reset."
            return await ctx.send(msg)

        who = "your" if target.id == ctx.author.id else f"{target.mention}'s"
        e = discord.Embed(
            title="Confirm Invite Reset",
            description=(
                f"Are you sure you want to reset all of {who} invites?\n"
                "This clears all tracked joins and bonus invites and cannot be undone.\n\n"
                f"**Active:** {s['real']}  •  **Total Joined:** {s['total']}  •  **Bonus:** {s['bonus']:+d}"
            ),
            color=COLOR,
        )
        await ctx.send(embed=e, view=ResetInvitesConfirmView(ctx.author.id, target))

    @app_commands.command(name="invites_reset", description="Reset all invites for a specific member (admin only)")
    @app_commands.describe(member="The member whose invites you want to reset")
    async def invites_reset(self, interaction: discord.Interaction, member: discord.Member):
        if not is_admin(interaction.user):
            return await interaction.response.send_message("This one is for admins only.", ephemeral=True)
        cleared_joins, cleared_bonus = await reset_user_invites(member.id)
        details = [f"**Cleared Joins:** {cleared_joins}"]
        if cleared_bonus:
            details.append(f"**Cleared Bonus:** {cleared_bonus:+d}")
        e = discord.Embed(
            title="Member Invites Reset",
            description=f"All invites for {member.mention} have been reset to zero.\n\n" + "\n".join(details),
            color=GREEN,
            timestamp=utcnow(),
        )
        await interaction.response.send_message(embed=e, ephemeral=True)

    @app_commands.command(name="invites_reset_all", description="Reset invites for the ENTIRE server (admin only)")
    async def invites_reset_all(self, interaction: discord.Interaction):
        if not is_admin(interaction.user):
            return await interaction.response.send_message("This one is for admins only.", ephemeral=True)
        tracked = await db().fetchval("SELECT COUNT(*) FROM invite_joins WHERE inviter_id IS NOT NULL")
        bonuses = await db().fetchval("SELECT COUNT(*) FROM invite_bonus")
        if tracked == 0 and bonuses == 0:
            return await interaction.response.send_message("There are no active server invites or bonuses to reset.", ephemeral=True)
        e = discord.Embed(
            title="Confirm Whole-Server Invite Reset",
            description=(
                "Are you sure you want to wipe **EVERYONE'S** invites and bonus invites in this server?\n"
                "This cannot be undone.\n\n"
                f"**Tracked Invite Records:** {tracked}\n"
                f"**Bonus Profiles:** {bonuses}"
            ),
            color=RED,
        )
        await interaction.response.send_message(
            embed=e, view=ResetAllInvitesConfirmView(interaction.user.id), ephemeral=True
        )

    @app_commands.command(name="invites_bonus", description="Add or remove bonus invites for a member (admin only)")
    async def invites_bonus(self, interaction: discord.Interaction, member: discord.Member, amount: int):
        if not is_admin(interaction.user):
            return await interaction.response.send_message("This one is for admins only.", ephemeral=True)
        new = await db().fetchval(
            """INSERT INTO invite_bonus(user_id, amount) VALUES($1,$2)
               ON CONFLICT (user_id) DO UPDATE SET amount = invite_bonus.amount + $2 RETURNING amount""",
            member.id, amount,
        )
        e = discord.Embed(
            title="Bonus Invites Updated",
            description=f"{member.mention} now has a bonus of **{new:+d}** invites.",
            color=COLOR,
        )
        await interaction.response.send_message(embed=e, ephemeral=True)

    # ----------------------------------------------------------- giveaways
    giveaway = app_commands.Group(name="giveaway", description="Create and manage reaction-entry giveaways")

    async def pick(self, guild: discord.Guild, gw, count: int, exclude) -> list:
        rows = await db().fetch("SELECT user_id FROM giveaway_entries WHERE giveaway_id=$1", gw["id"])
        eligible = []
        for r in rows:
            uid = r["user_id"]
            if uid in exclude:
                continue
            member = guild.get_member(uid)
            if not member:
                continue
            eligible.append(uid)
        return random.sample(eligible, min(count, len(eligible)))

    async def _dm_winners(self, guild: discord.Guild, gw, winners: list):
        for w in winners:
            m = guild.get_member(w)
            if m:
                try:
                    dm = discord.Embed(
                        title="You Won a Giveaway",
                        description=(
                            f"You won **{gw['prize']}** in **{guild.name}**.\n"
                            f"Open a Reward Claim ticket or contact <@{gw['host_id']}> to claim it."
                        ),
                        color=GREEN,
                    )
                    await m.send(embed=dm)
                except discord.HTTPException:
                    pass

    async def finish(self, gw_id: int):
        gw = await db().fetchrow(
            "UPDATE giveaways SET status='ended' WHERE id=$1 AND status='active' RETURNING *", gw_id
        )
        if not gw:
            return None
        guild = self.bot.get_guild(GUILD_ID)
        if not guild:
            return []
        winners = await self.pick(guild, gw, gw["winners"], [])
        await db().execute("UPDATE giveaways SET winner_ids=$1 WHERE id=$2", winners, gw_id)
        entries = await db().fetchval("SELECT COUNT(*) FROM giveaway_entries WHERE giveaway_id=$1", gw_id)

        channel = guild.get_channel(gw["channel_id"])
        if not channel:
            return winners
        msg = None
        if gw["message_id"]:
            try:
                msg = await channel.fetch_message(gw["message_id"])
                await msg.edit(embed=ended_embed(gw, winners, entries), view=None)
            except discord.HTTPException:
                pass

        if winners:
            mention_text = " ".join(f"<@{w}>" for w in winners)
            text = (
                f"Congratulations {mention_text}! You won **{gw['prize']}**.\n"
                f"Open an **Event & Giveaway Rewards** ticket or contact <@{gw['host_id']}> to claim your prize."
            )
        else:
            text = f"No one entered **{gw['prize']}**, so no winners were picked."
        try:
            if msg:
                await channel.send(text, reference=msg)
            else:
                await channel.send(text)
        except discord.HTTPException:
            pass

        await self._dm_winners(guild, gw, winners)
        return winners

    @tasks.loop(seconds=15)
    async def giveaway_loop(self):
        try:
            rows = await db().fetch(
                "SELECT id FROM giveaways WHERE status='active' AND message_id > 0 AND ends_at <= now()"
            )
            for r in rows:
                try:
                    await self.finish(r["id"])
                except Exception as exc:
                    print(f"Giveaway {r['id']} failed to end: {exc!r}", flush=True)
        except Exception as exc:
            print(f"Giveaway loop error: {exc!r}", flush=True)

    @giveaway_loop.before_loop
    async def before_giveaway_loop(self):
        await self.bot.wait_until_ready()

    @giveaway.command(name="start", description="Start a giveaway")
    @app_commands.describe(
        prize="What are you giving away?",
        duration="How long it runs, e.g. 30s, 30m, 2h, 1d, 1d12h",
        winners="Number of winners",
        required_role="Role requirement to display only; entries are not checked",
        min_invites="Minimum active invites to display (not checked; 0 hides it)",
        channel="Where to post it (defaults to this channel)",
    )
    async def gw_start(
        self,
        interaction: discord.Interaction,
        prize: str,
        duration: str,
        winners: app_commands.Range[int, 1, 20] = 1,
        required_role: Optional[discord.Role] = None,
        min_invites: app_commands.Range[int, 0, 1000] = 0,
        channel: Optional[discord.TextChannel] = None,
    ):
        if not await staff_gate(interaction):
            return
        secs = parse_duration(duration, min_secs=10, max_secs=90 * 86400)
        if secs is None:
            return await interaction.response.send_message(
                "Couldn't read that duration. Try `30m`, `2h`, `1d`, or `1d12h` (10 seconds to 90 days).",
                ephemeral=True,
            )
        await interaction.response.defer(ephemeral=True)
        target = channel or interaction.channel
        ends_at = utcnow() + datetime.timedelta(seconds=secs)
        gid = await db().fetchval(
            """INSERT INTO giveaways(channel_id, host_id, prize, winners, ends_at, required_role_id, min_invites)
               VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING id""",
            target.id, interaction.user.id, prize[:200], winners, ends_at,
            required_role.id if required_role else None, min_invites,
        )
        gw = await db().fetchrow("SELECT * FROM giveaways WHERE id=$1", gid)
        try:
            msg = await target.send(embed=active_embed(gw, entries=0))
            await msg.add_reaction(GIVEAWAY_EMOJI)
        except discord.HTTPException:
            await db().execute("DELETE FROM giveaways WHERE id=$1", gid)
            return await interaction.followup.send(
                f"I couldn't post in {target.mention}. Check that I can send messages and embed links there.",
                ephemeral=True,
            )
        await db().execute("UPDATE giveaways SET message_id=$1 WHERE id=$2", msg.id, gid)
        await interaction.followup.send(f"Giveaway #{gid} is live in {target.mention}.", ephemeral=True)

    @giveaway.command(name="end", description="End a giveaway right now")
    async def gw_end(self, interaction: discord.Interaction, giveaway_id: int):
        if not await staff_gate(interaction):
            return
        await interaction.response.defer(ephemeral=True)
        res = await self.finish(giveaway_id)
        if res is None:
            return await interaction.followup.send("No active giveaway with that ID.", ephemeral=True)
        await interaction.followup.send(f"Giveaway #{giveaway_id} has been ended.", ephemeral=True)

    @giveaway.command(name="reroll", description="Pick new winner(s) for an ended giveaway")
    async def gw_reroll(
        self, interaction: discord.Interaction, giveaway_id: int, count: app_commands.Range[int, 1, 20] = 1
    ):
        if not await staff_gate(interaction):
            return
        await interaction.response.defer(ephemeral=True)
        gw = await db().fetchrow("SELECT * FROM giveaways WHERE id=$1 AND status='ended'", giveaway_id)
        if not gw:
            return await interaction.followup.send("No ended giveaway with that ID.", ephemeral=True)
        prev = list(gw["winner_ids"] or [])
        new = await self.pick(interaction.guild, gw, count, prev)
        if not new:
            return await interaction.followup.send("No other participants left to pick from.", ephemeral=True)
        all_winners = prev + new
        await db().execute("UPDATE giveaways SET winner_ids=$1 WHERE id=$2", all_winners, giveaway_id)

        channel = interaction.guild.get_channel(gw["channel_id"])
        if channel:
            mention_text = " ".join(f"<@{w}>" for w in new)
            text = (
                f"Rerolled winner{'s' if len(new) > 1 else ''} for **{gw['prize']}**: {mention_text}. "
                f"Open an Event & Giveaway Rewards ticket or contact <@{gw['host_id']}>."
            )
            try:
                if gw["message_id"]:
                    msg = await channel.fetch_message(gw["message_id"])
                    await channel.send(text, reference=msg)
                else:
                    await channel.send(text)
            except discord.HTTPException:
                await channel.send(text)

        await self._dm_winners(interaction.guild, gw, new)
        await interaction.followup.send(f"Rerolled {len(new)} new winner(s).", ephemeral=True)

    @giveaway.command(name="cancel", description="Cancel an active giveaway without picking winners")
    async def gw_cancel(self, interaction: discord.Interaction, giveaway_id: int):
        if not await staff_gate(interaction):
            return
        await interaction.response.defer(ephemeral=True)
        gw = await db().fetchrow(
            "UPDATE giveaways SET status='cancelled' WHERE id=$1 AND status='active' RETURNING *", giveaway_id
        )
        if not gw:
            return await interaction.followup.send("No active giveaway with that ID.", ephemeral=True)
        channel = interaction.guild.get_channel(gw["channel_id"])
        if channel and gw["message_id"]:
            try:
                msg = await channel.fetch_message(gw["message_id"])
                e = discord.Embed(title=gw["prize"], description="This giveaway was cancelled.", color=GREY)
                e.set_footer(text=f"Giveaway #{gw['id']}  •  Cancelled")
                await msg.edit(embed=e, view=None)
            except discord.HTTPException:
                pass
        await interaction.followup.send(f"Giveaway #{giveaway_id} cancelled.", ephemeral=True)

    @giveaway.command(name="entries", description="View participants for a giveaway (staff only)")
    async def gw_entries(self, interaction: discord.Interaction, giveaway_id: int):
        if not await staff_gate(interaction):
            return
        gw = await db().fetchrow("SELECT * FROM giveaways WHERE id=$1", giveaway_id)
        if not gw:
            return await interaction.response.send_message("No giveaway with that ID.", ephemeral=True)
        rows = await db().fetch("SELECT user_id FROM giveaway_entries WHERE giveaway_id=$1", giveaway_id)
        if not rows:
            return await interaction.response.send_message(f"Giveaway #{giveaway_id} has 0 entries.", ephemeral=True)
        mentions = [f"<@{r['user_id']}>" for r in rows[:50]]
        extra = f"\n...and {len(rows) - 50} more." if len(rows) > 50 else ""
        e = discord.Embed(
            title=f"Entries for Giveaway #{giveaway_id}",
            description=f"**Prize:** {gw['prize']}\n**Total Entries:** {len(rows)}\n\n" + ", ".join(mentions) + extra,
            color=COLOR,
        )
        await interaction.response.send_message(embed=e, ephemeral=True)

    @giveaway.command(name="list", description="Show active giveaways")
    async def gw_list(self, interaction: discord.Interaction):
        if not await staff_gate(interaction):
            return
        rows = await db().fetch("SELECT * FROM giveaways WHERE status='active' ORDER BY ends_at")
        if not rows:
            return await interaction.response.send_message("No active giveaways right now.", ephemeral=True)
        lines = []
        for r in rows:
            cnt = await db().fetchval("SELECT COUNT(*) FROM giveaway_entries WHERE giveaway_id=$1", r["id"])
            lines.append(
                f"`#{r['id']}`  **{r['prize']}**  •  {cnt} entries  •  {r['winners']} winner(s)  •  ends {discord.utils.format_dt(r['ends_at'], 'R')}"
            )
        e = discord.Embed(title=f"{BRAND_NAME}  •  Active Giveaways", description="\n".join(lines)[:4000], color=COLOR)
        await interaction.response.send_message(embed=e, ephemeral=True)


# --------------------------------------------------------------------- bot
async def start_web():
    async def ok(_request):
        return web.Response(text="ok")

    app = web.Application()
    app.router.add_get("/", ok)
    app.router.add_get("/health", ok)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()


class CommandChannelTree(app_commands.CommandTree):
    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if not interaction.guild or not COMMAND_CHANNEL_ID:
            return True
        if interaction.channel_id == COMMAND_CHANNEL_ID or is_staff(interaction.user):
            return True
        await interaction.response.send_message(
            f"Member commands are available in <#{COMMAND_CHANNEL_ID}>.", ephemeral=True
        )
        return False


class UnpaidCartBot(commands.Bot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.members = True
        intents.invites = True
        if os.getenv("PREFIX_COMMANDS", "true").lower() == "true":
            intents.message_content = True
        super().__init__(
            command_prefix=os.getenv("COMMAND_PREFIX", "?"),
            intents=intents,
            tree_cls=CommandChannelTree,
        )

    async def process_commands(self, message: discord.Message):
        if message.guild and (message.channel.id, message.author.id) in pending_msg_relays:
            return
        if message.author.bot:
            return
        shizu_match = re.match(r"^\+shizu(?:\s+(.*))?$", message.content.strip(), re.IGNORECASE | re.DOTALL)
        if shizu_match:
            if not message.guild or not await claim_message_action(message.id, "prefix_command"):
                return
            await self.handle_shizu(message, shizu_match.group(1) or "")
            return
        ctx = await self.get_context(message)
        if ctx.valid and ctx.command:
            if not await claim_message_action(message.id, "prefix_command"):
                return
            in_command_channel = bool(message.guild and message.channel.id == COMMAND_CHANNEL_ID)
            if not in_command_channel and not is_staff(message.author):
                try:
                    await message.reply(
                        f"Member commands are available in <#{COMMAND_CHANNEL_ID}>.",
                        mention_author=False,
                        delete_after=8,
                    )
                except discord.HTTPException:
                    pass
                return
        await self.invoke(ctx)

    async def handle_shizu(self, message: discord.Message, args: str):
        mentions = message.mentions
        if len(mentions) != 1:
            return await message.reply(
                "Use `+shizu @member` to view vouches, or `+shizu @member reason` in the vouch channel to add one.",
                mention_author=False,
            )

        target = message.guild.get_member(mentions[0].id)
        if target is None:
            return await message.reply("The person you vouch for must be a member of this server.", mention_author=False)
        if target.bot:
            return await message.reply("Vouches are for server members, not bots.", mention_author=False)
        if target.id == message.author.id:
            return await message.reply("You can't vouch for yourself.", mention_author=False)

        mention_token = re.search(r"<@!?\d+>", args)
        reason = (args[:mention_token.start()] + args[mention_token.end():]).strip() if mention_token else args.strip()
        if len(reason) > 300:
            return await message.reply("Keep the vouch reason to 300 characters or fewer.", mention_author=False)

        channel_id = message.channel.id
        if reason:
            if not VOUCH_CHANNEL_ID:
                return await message.reply(
                    "Vouch channel isn't configured yet. Staff needs to set `VOUCH_CHANNEL_ID`.",
                    mention_author=False,
                )
            if channel_id != VOUCH_CHANNEL_ID:
                return await self._shizu_private_notice(
                    message, f"Add vouches in <#{VOUCH_CHANNEL_ID}> using `+shizu @member reason`."
                )

            vouch_id = await db().fetchval(
                "INSERT INTO vouches(voucher_id,target_id,reason) VALUES($1,$2,$3) "
                "ON CONFLICT(voucher_id,target_id) DO NOTHING RETURNING id",
                message.author.id, target.id, reason,
            )
            if vouch_id is None:
                return await message.reply(
                    f"You already left a vouch for {target.mention}; each member can vouch for them once.",
                    mention_author=False,
                    allowed_mentions=discord.AllowedMentions.none(),
                )
            embed = discord.Embed(
                title="Vouch Added",
                description=f"**Member:** {target.mention}\n**Vouched by:** {message.author.mention}\n**Reason:** {quote(reason)}",
                color=COLOR,
                timestamp=utcnow(),
            )
            embed.set_footer(text=f"Vouch #{vouch_id}  •  Unpaid Cart")
            return await message.channel.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())

        # A bare mention is a read-only profile lookup in the command or vouch channel.
        allowed_lookup_channels = {COMMAND_CHANNEL_ID}
        if VOUCH_CHANNEL_ID:
            allowed_lookup_channels.add(VOUCH_CHANNEL_ID)
        if channel_id not in allowed_lookup_channels:
            destination = VOUCH_CHANNEL_ID or COMMAND_CHANNEL_ID
            return await self._shizu_private_notice(
                message, f"Use <#{destination}> for `+shizu @member` vouch lookups."
            )

        total = await db().fetchval("SELECT COUNT(*) FROM vouches WHERE target_id=$1", target.id)
        recent = await db().fetch(
            "SELECT voucher_id,reason,created_at FROM vouches WHERE target_id=$1 "
            "ORDER BY created_at DESC,id DESC LIMIT 5",
            target.id,
        )
        embed = discord.Embed(
            title=f"Vouches for {target.display_name}",
            description=f"**Total vouches:** `{total}`",
            color=COLOR,
            timestamp=utcnow(),
        )
        embed.set_thumbnail(url=target.display_avatar.url)
        if recent:
            for index, row in enumerate(recent, start=1):
                when = int(row["created_at"].timestamp())
                embed.add_field(
                    name=f"Recent vouch {index}  •  <t:{when}:R>",
                    value=f"**From:** <@{row['voucher_id']}>\n**Reason:** {quote(row['reason'])}",
                    inline=False,
                )
        else:
            embed.add_field(name="Recent vouches", value="No vouches recorded yet.", inline=False)
        embed.set_footer(text="Vouch history  •  Unpaid Cart")
        await message.channel.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())

    async def _shizu_private_notice(self, message: discord.Message, content: str):
        try:
            await message.delete()
        except discord.HTTPException:
            pass
        try:
            await message.author.send(content)
        except discord.HTTPException:
            try:
                await message.channel.send(
                    f"{message.author.mention} {content}",
                    delete_after=10,
                    allowed_mentions=discord.AllowedMentions(users=True),
                )
            except discord.HTTPException:
                pass

    async def setup_hook(self):
        global pool
        if not DATABASE_URL:
            raise RuntimeError("DATABASE_URL is missing. Add your PostgreSQL connection URI to the environment.")
        db_scheme = DATABASE_URL.split(":", 1)[0].lower()
        if db_scheme not in {"postgres", "postgresql"}:
            raise RuntimeError(
                "Invalid DATABASE_URL: expected a PostgreSQL connection URI beginning with "
                "postgresql:// or postgres://. The URL currently begins with a non-PostgreSQL scheme; "
                "for Supabase, click Connect in the project dashboard and copy a PostgreSQL database connection URI, "
                "not the https:// project/API URL. Update DATABASE_URL in Render's Environment settings."
            )
        if not GUILD_ID:
            raise RuntimeError("GUILD_ID is missing. Add your server ID to .env.")
        pool = await asyncpg.create_pool(
            DATABASE_URL, min_size=1, max_size=5, ssl="require", statement_cache_size=0
        )
        await pool.execute(SCHEMA)
        await start_web()

        for v in (TicketPanel(), TicketControls(), PayView(), ReviewView(), DeliverView(), VouchView(), ExchangePanelView()):
            self.add_view(v)
        await self.add_cog(Extras(self))
        await self.add_cog(Slots(self))

        guild = discord.Object(id=GUILD_ID)
        self.tree.copy_global_to(guild=guild)
        try:
            await self.tree.sync(guild=guild)
        except discord.Forbidden:
            print(
                f"WARNING: Slash-command sync denied for GUILD_ID={GUILD_ID} (Missing Access). "
                "Check the server ID and bot/application.commands invite scopes. "
                "Continuing startup so member-role events can still run.",
                flush=True,
            )

    async def on_ready(self):
        print(f"Logged in as {self.user} ({self.user.id})", flush=True)
        guild = self.get_guild(GUILD_ID)
        if guild is None:
            print(
                f"WARNING: GUILD_ID={GUILD_ID} is not a server this bot has joined; auto-role cannot run.",
                flush=True,
            )
        elif not CLIENT_ROLE_ID or guild.get_role(CLIENT_ROLE_ID) is None:
            print(
                f"WARNING: CLIENT_ROLE_ID={CLIENT_ROLE_ID} was not found in {guild.name}; check Render Environment.",
                flush=True,
            )

    async def on_member_join(self, member: discord.Member):
        if member.bot or member.guild.id != GUILD_ID:
            return
        role = member.guild.get_role(CLIENT_ROLE_ID) if CLIENT_ROLE_ID else None
        if role is None:
            print(
                f"Auto-role skipped for {member.id}: CLIENT_ROLE_ID={CLIENT_ROLE_ID} was not found.",
                flush=True,
            )
            return
        try:
            await member.add_roles(role, reason="Auto client role")
            print(f"Auto-role assigned to new member {member.id}.", flush=True)
        except discord.Forbidden:
            print(
                f"Auto-role failed for {member.id}: grant Manage Roles and move the bot role above {role.name}.",
                flush=True,
            )
        except discord.HTTPException as exc:
            print(f"Auto-role failed for {member.id}: Discord API error {exc.status}.", flush=True)


bot = UnpaidCartBot()


@bot.group(name="autoreply", invoke_without_command=True)
async def autoreply(ctx: commands.Context):
    if not (ctx.guild and is_staff(ctx.author)):
        return await ctx.send("Only staff and admins can manage auto-replies.")
    await ctx.send(
        "Usage: `?autoreply add keyword,keyword | response`, `?autoreply remove ID`, `?autoreply list`."
    )


@autoreply.command(name="add")
async def autoreply_add(ctx: commands.Context, *, rule: str):
    if not (ctx.guild and is_staff(ctx.author)):
        return await ctx.send("Only staff and admins can manage auto-replies.")
    if "|" not in rule:
        return await ctx.send("Use `?autoreply add keyword,keyword | response`.")
    keyword_part, response = (part.strip() for part in rule.split("|", 1))
    keywords = list(dict.fromkeys(k.strip().casefold() for k in keyword_part.split(",") if k.strip()))
    if not keywords or len(keywords) > 10 or any(len(k) > 80 for k in keywords):
        return await ctx.send("Add 1–10 keywords, each 80 characters or fewer.")
    if not response or len(response) > 1800:
        return await ctx.send("Response must be 1–1,800 characters.")
    rule_id = await db().fetchval(
        "INSERT INTO auto_replies(keywords,response,created_by) VALUES($1,$2,$3) RETURNING id",
        keywords, response, ctx.author.id,
    )
    await ctx.send(f"Auto-reply `#{rule_id}` added for: **{', '.join(keywords)}**.")


@autoreply.command(name="remove")
async def autoreply_remove(ctx: commands.Context, rule_id: int):
    if not (ctx.guild and is_staff(ctx.author)):
        return await ctx.send("Only staff and admins can manage auto-replies.")
    result = await db().execute("DELETE FROM auto_replies WHERE id=$1", rule_id)
    await ctx.send("Auto-reply removed." if result.endswith("1") else "No auto-reply with that ID.")


@autoreply.command(name="list")
async def autoreply_list(ctx: commands.Context):
    if not (ctx.guild and is_staff(ctx.author)):
        return await ctx.send("Only staff and admins can manage auto-replies.")
    rows = await db().fetch("SELECT id,keywords,response FROM auto_replies ORDER BY id")
    if not rows:
        return await ctx.send("No custom auto-replies yet.")
    lines = [f"`#{r['id']}` **{', '.join(r['keywords'])}** → {r['response'][:180]}" for r in rows]
    await ctx.send(embed=discord.Embed(title="Custom Auto-Replies", description="\n".join(lines)[:4000], color=COLOR))


@bot.command(name="txid", help="Check a transaction on BTC, LTC, ETH, DOGE, or DASH: ?txid btc <hash>")
async def txid_check(ctx: commands.Context, network: str = "", transaction_hash: str = ""):
    chains = {
        "btc": ("btc", "Bitcoin", 8), "bitcoin": ("btc", "Bitcoin", 8),
        "ltc": ("ltc", "Litecoin", 8), "litecoin": ("ltc", "Litecoin", 8),
        "eth": ("eth", "Ethereum", 18), "ethereum": ("eth", "Ethereum", 18),
        "doge": ("doge", "Dogecoin", 8), "dash": ("dash", "Dash", 8),
    }
    selected = chains.get(network.casefold())
    if not selected or not transaction_hash:
        return await ctx.send("Use `?txid btc <hash>` (also supports `ltc`, `eth`, `doge`, `dash`).")
    chain, label, decimals = selected
    txid = transaction_hash.strip()
    if chain == "eth" and txid.startswith("0x"):
        txid = txid[2:]
    if not re.fullmatch(r"[0-9a-fA-F]{64}", txid):
        return await ctx.send("That transaction ID format doesn't look right for this network.")

    params = {"token": os.getenv("BLOCKCYPHER_TOKEN", "")} if os.getenv("BLOCKCYPHER_TOKEN") else {}
    timeout = aiohttp.ClientTimeout(total=12)
    checking_msg = await ctx.send(f"{TX_LOADING_EMOJI} Checking the {label} network…")
    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            if chain in {"btc", "ltc"}:
                base = "https://mempool.space/api" if chain == "btc" else "https://litecoinspace.org/api"
                async with session.get(f"{base}/tx/{txid}") as response:
                    if response.status == 404:
                        return await checking_msg.edit(content="That transaction wasn't found on the selected chain (or isn't indexed yet).", embed=None)
                    if response.status == 429:
                        return await checking_msg.edit(content="The public explorer is rate-limiting checks. Please try again shortly.", embed=None)
                    if response.status >= 400:
                        return await checking_msg.edit(content="The blockchain explorer is temporarily unavailable. Please try again later.", embed=None)
                    raw = await response.json()
                tx_status = raw.get("status") or {}
                confirmations = 0
                block_height = tx_status.get("block_height")
                if tx_status.get("confirmed") and block_height:
                    confirmations = 1
                    try:
                        async with session.get(f"{base}/blocks/tip/height") as tip_response:
                            if tip_response.status == 200:
                                tip_height = int(await tip_response.text())
                                confirmations = max(tip_height - int(block_height) + 1, 1)
                    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                        pass
                inputs = []
                for item in raw.get("vin", []):
                    address = ((item.get("prevout") or {}).get("scriptpubkey_address"))
                    inputs.append({"addresses": [address] if address else []})
                outputs = [
                    {"addresses": [item["scriptpubkey_address"]] if item.get("scriptpubkey_address") else [], "value": item.get("value", 0)}
                    for item in raw.get("vout", [])
                ]
                tx = {
                    "confirmations": confirmations,
                    "double_spend": False,
                    "outputs": outputs,
                    "inputs": inputs,
                    "total": sum(int(item.get("value", 0)) for item in raw.get("vout", [])),
                }
            else:
                url = f"https://api.blockcypher.com/v1/{chain}/main/txs/{txid}"
                async with session.get(url, params=params) as response:
                    if response.status == 404:
                        return await checking_msg.edit(content="That transaction wasn't found on the selected chain (or isn't indexed yet).", embed=None)
                    if response.status == 429:
                        return await checking_msg.edit(content="The public explorer is rate-limiting checks. Please try again shortly.", embed=None)
                    if response.status >= 400:
                        return await checking_msg.edit(content="The blockchain explorer is temporarily unavailable. Please try again later.", embed=None)
                    tx = await response.json()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return await checking_msg.edit(content="Couldn't reach the blockchain explorer. Please try again later.", embed=None)
    except (ValueError, KeyError):
        return await checking_msg.edit(content="The explorer returned an unreadable response. Please try again later.", embed=None)

    confirmations = int(tx.get("confirmations") or 0)
    double_spend = bool(tx.get("double_spend"))
    status = "⚠️ Double-spend flagged" if double_spend else ("✅ Confirmed on-chain" if confirmations else "🟡 Seen, not yet confirmed")
    divisor = Decimal(10) ** decimals
    output_rows = tx.get("outputs") or []
    output_lines = []
    for output in output_rows[:4]:
        address_list = output.get("addresses") or ([output["address"]] if output.get("address") else [])
        address = address_list[0] if address_list else "Address unavailable"
        amount = Decimal(str(output.get("value") or 0)) / divisor
        output_lines.append(f"`{address}` · {display_decimal(amount, 8)} {chain.upper()}")
    input_rows = tx.get("inputs") or []
    senders = []
    for item in input_rows[:3]:
        addresses = item.get("addresses") or ([item["address"]] if item.get("address") else [])
        if addresses and addresses[0] not in senders:
            senders.append(addresses[0])
    embed = discord.Embed(title=f"{label} Transaction Check", color=GREEN if confirmations and not double_spend else COLOR, timestamp=discord.utils.utcnow())
    embed.add_field(name="Status", value=status, inline=True)
    embed.add_field(name="Confirmations", value=f"{confirmations:,}", inline=True)
    embed.add_field(name="Recorded output total", value=f"{display_decimal(Decimal(str(tx.get('total', 0))) / divisor, 8)} {chain.upper()}", inline=True)
    embed.add_field(name="From", value="\n".join(f"`{a}`" for a in senders)[:1000] or "Not available", inline=False)
    embed.add_field(name="Outputs", value="\n".join(output_lines)[:1000] or "Not available", inline=False)
    link_chain = "btc" if chain == "btc" else chain
    embed.add_field(name="Explorer", value=f"[Open transaction](https://live.blockcypher.com/{link_chain}/tx/{txid}/)", inline=False)
    embed.set_footer(text="Public chain data only. Check the expected recipient and amount; this does not prove a payment belongs to your order.")
    await checking_msg.edit(content=None, embed=embed)


@bot.command(name="upi", help="UPI references need provider-side verification; don't post UTRs publicly.")
async def upi_check(ctx: commands.Context, reference: Optional[str] = None):
    if reference:
        removed = True
        if ctx.guild:
            try:
                await ctx.message.delete()
            except discord.HTTPException:
                removed = False
        text = (
            "**UPI status was not checked or confirmed.** The bot has no payment-provider connection, "
            "so a reference alone cannot prove payment. Open a private staff ticket for a manual check; "
            "do not post the reference again in public."
        )
        if not removed:
            text += " I couldn't delete your public command; please remove it manually."
        try:
            await ctx.author.send(text)
        except discord.HTTPException:
            await ctx.send("UPI cannot be auto-verified yet. Please use a private staff ticket; don't share UTRs publicly.", delete_after=20)
        return
    await ctx.send(
        "UPI status isn't connected to a provider. Open a private staff ticket for a manual check; "
        "don't post UTRs in a public channel.",
        delete_after=20,
    )


@bot.tree.command(name="msg", description="Send a message as the bot; custom and animated emojis work (admin only)")
@app_commands.describe(channel="Optional target channel (defaults to this channel)")
async def msg_relay(interaction: discord.Interaction, channel: Optional[discord.TextChannel] = None):
    if not await admin_gate(interaction):
        return
    if not interaction.channel:
        return await interaction.response.send_message("Run this inside a server channel.", ephemeral=True)

    key = (interaction.channel.id, interaction.user.id)
    if key in pending_msg_relays:
        return await interaction.response.send_message(
            "Already waiting for your message in this channel. Paste and send it, or type `cancel`.",
            ephemeral=True,
        )

    target = channel or interaction.channel
    pending_msg_relays.add(key)
    await interaction.response.send_message(
        f"Paste and send your exact message in this channel within **2 minutes**. "
        f"It will be posted in {target.mention} and your message will be deleted.\n"
        f"You can use the server emoji picker, including animated custom emojis.\n"
        "Type `cancel` to abort.",
        ephemeral=True,
    )

    def check(m: discord.Message):
        return m.author.id == interaction.user.id and m.channel.id == interaction.channel.id

    try:
        user_msg = await bot.wait_for("message", check=check, timeout=120.0)
    except asyncio.TimeoutError:
        await interaction.edit_original_response(content="Timed out. Run `/msg` again whenever you're ready.")
        return
    finally:
        pending_msg_relays.discard(key)

    raw_content = user_msg.content or ""
    if raw_content.strip().lower() == "cancel" and not user_msg.attachments:
        try:
            await user_msg.delete()
        except discord.HTTPException:
            pass
        await interaction.edit_original_response(content="Cancelled.")
        return

    files = []
    for att in user_msg.attachments:
        try:
            files.append(await att.to_file(spoiler=att.is_spoiler()))
        except discord.HTTPException:
            pass

    if not raw_content and not files:
        try:
            await user_msg.delete()
        except discord.HTTPException:
            pass
        await interaction.edit_original_response(
            content="Your message had no text or supported attachments (stickers alone cannot be copied)."
        )
        return

    deleted = True
    try:
        await user_msg.delete()
    except discord.HTTPException:
        deleted = False

    mentions = discord.AllowedMentions.all()
    try:
        if raw_content:
            chunks = split_message(raw_content, 2000)
            for i, chunk in enumerate(chunks):
                if i == len(chunks) - 1 and files:
                    await target.send(content=chunk, files=files, allowed_mentions=mentions)
                else:
                    await target.send(content=chunk, allowed_mentions=mentions)
        else:
            await target.send(files=files, allowed_mentions=mentions)
    except discord.Forbidden:
        await interaction.edit_original_response(
            content=f"I don't have permission to send messages or attachments in {target.mention}."
        )
        return
    except discord.HTTPException as exc:
        await interaction.edit_original_response(content=f"Failed to send message: `{exc}`")
        return

    status = f"Exact message posted in {target.mention}."
    if not deleted:
        status += " (Could not delete your original message: missing `Manage Messages` permission.)"
    await interaction.edit_original_response(content=status)


@bot.tree.command(name="setup_exchange_panel", description="Post the C2I / I2C exchange panel (admin only)")
async def setup_exchange_panel(interaction: discord.Interaction):
    if not await admin_gate(interaction):
        return
    if not interaction.channel:
        return await interaction.response.send_message("Run this in a server channel.", ephemeral=True)
    embed = discord.Embed(
        title=f"{BRAND_NAME}  /  EXCHANGE DESK",
        description=(
            "Choose an exchange direction to request a quote.\n\n"
            "**C2I · Crypto → INR**\nShare your crypto coin and USD value.\n\n"
            "**I2C · INR → Crypto**\nShare your INR amount and choose USDT or LTC.\n\n"
            "Quotes use **1 USD = ₹100**; LTC uses a live indicative spot price. Estimates are reviewed by staff in a private ticket."
        ),
        color=COLOR,
        timestamp=discord.utils.utcnow(),
    )
    embed.set_footer(text="I2C: USDT / LTC  •  C2I: coin's stated USD value  •  No funds move automatically")
    await interaction.response.defer(ephemeral=True)
    await interaction.channel.send(embed=embed, view=ExchangePanelView())
    await interaction.followup.send("Exchange panel posted.", ephemeral=True)


@bot.command(name="exchange_panel", help="Post the C2I/I2C exchange panel (admin only)")
async def exchange_panel_prefix(ctx: commands.Context):
    if not (ctx.guild and is_admin(ctx.author)):
        return await ctx.send("Only admins can post the exchange panel.")
    embed = discord.Embed(
        title=f"{BRAND_NAME}  /  EXCHANGE DESK",
        description=(
            "Choose an exchange direction to request an estimate.\n\n"
            "**C2I · Crypto → INR**\nShare your coin/token and its USD value.\n\n"
            "**I2C · INR → Crypto**\nShare your INR amount and choose USDT or LTC.\n\n"
            "Quotes use **1 USD = ₹100**; LTC uses a live indicative spot price. Estimates are reviewed by staff in a private ticket."
        ),
        color=COLOR,
        timestamp=discord.utils.utcnow(),
    )
    embed.set_footer(text="I2C: USDT / LTC  ·  C2I: requester-supplied USD value  ·  No automatic transfers")
    await ctx.send(embed=embed, view=ExchangePanelView())


@bot.tree.command(name="setup_panel", description="Post the ticket panel (admin only)")
async def setup_panel(interaction: discord.Interaction):
    if not await admin_gate(interaction):
        return
    embed = discord.Embed(
        title=f"{BRAND_NAME}  /  HELP DESK",
        description=(
            "A private help desk for orders, support, rewards, and safe trade coordination. Choose a category below to open a ticket.\n\n"
            "**▸ Place an Order**\n"
            "Buy products or services. Share your item, quantity, and budget.\n\n"
            "**▸ Get Support**\n"
            "Ask questions or report any issue you are facing.\n\n"
            "**▸ Replacement & Warranty**\n"
            "Having trouble with a past purchase? Request a check or replacement.\n\n"
            "**▸ Event & Giveaway Rewards**\n"
            "Won a giveaway or completed an invite event? Claim your reward here.\n\n"
            "**▸ Request a Middleman**\n"
            "Ask our team to coordinate a trade with both sides."
        ),
        color=COLOR,
    )
    if interaction.guild.icon:
        embed.set_thumbnail(url=interaction.guild.icon.url)
    embed.set_footer(text=f"{BRAND_NAME}  •  Select a category to get started")
    await interaction.channel.send(embed=embed, view=TicketPanel())
    await interaction.response.send_message("Panel posted.", ephemeral=True)


@bot.tree.command(name="ticket_add", description="Add a member to the current ticket (staff or slot owner)")
async def ticket_add(interaction: discord.Interaction, member: discord.Member):
    kind, _, seller_id = parse_ticket_topic(interaction.channel)
    if not kind:
        return await interaction.response.send_message("Run this inside a ticket channel.", ephemeral=True)
    if not (is_staff(interaction.user) or (seller_id and interaction.user.id == seller_id)):
        return await interaction.response.send_message("Only staff or the slot owner can add members to this ticket.", ephemeral=True)
    await interaction.channel.set_permissions(
        member, view_channel=True, send_messages=True, attach_files=True, read_message_history=True
    )
    await interaction.response.send_message(f"{member.mention} was added to this ticket.")


@bot.tree.command(name="ticket_remove", description="Remove a member from the current ticket (staff or slot owner)")
async def ticket_remove(interaction: discord.Interaction, member: discord.Member):
    kind, owner_id, seller_id = parse_ticket_topic(interaction.channel)
    if not kind:
        return await interaction.response.send_message("Run this inside a ticket channel.", ephemeral=True)
    if not (is_staff(interaction.user) or (seller_id and interaction.user.id == seller_id)):
        return await interaction.response.send_message("Only staff or the slot owner can remove members from this ticket.", ephemeral=True)
    if member.id in {owner_id, seller_id} or is_staff(member):
        return await interaction.response.send_message("You cannot remove the ticket owner, slot owner, or staff.", ephemeral=True)
    await interaction.channel.set_permissions(member, overwrite=None)
    await interaction.response.send_message(f"{member.mention} was removed from this ticket.")


@bot.tree.command(name="ticket_rename", description="Rename the current ticket")
@app_commands.describe(title="Short, clear ticket title")
async def ticket_rename(interaction: discord.Interaction, title: str):
    kind, owner_id, seller_id = parse_ticket_topic(interaction.channel)
    if not kind:
        return await interaction.response.send_message("Run this inside a ticket channel.", ephemeral=True)
    if not (is_staff(interaction.user) or interaction.user.id in {owner_id, seller_id}):
        return await interaction.response.send_message("Only the opener, slot owner, or staff can rename this ticket.", ephemeral=True)
    new_name = f"{kind}-{slugify(title)}"[:90]
    try:
        await interaction.channel.edit(name=new_name, reason=f"Ticket renamed by {interaction.user}")
    except discord.HTTPException:
        return await interaction.response.send_message("I couldn't rename this channel. Check my Manage Channels permission.", ephemeral=True)
    await interaction.response.send_message(f"Ticket renamed to **{new_name}**.", ephemeral=True)


@bot.tree.command(name="ticket_transcript", description="Get a copy of this ticket transcript")
async def ticket_transcript(interaction: discord.Interaction):
    kind, owner_id, seller_id = parse_ticket_topic(interaction.channel)
    if not kind:
        return await interaction.response.send_message("Run this inside a ticket channel.", ephemeral=True)
    if not (is_staff(interaction.user) or interaction.user.id in {owner_id, seller_id}):
        return await interaction.response.send_message("Only the opener, slot owner, or staff can export this transcript.", ephemeral=True)
    await interaction.response.defer(ephemeral=True)
    transcript = await build_transcript(interaction.channel)
    if len(transcript.encode("utf-8")) > 7_000_000:
        return await interaction.followup.send("This transcript is too large to send as one file. Ask staff to retrieve it from the ticket logs.", ephemeral=True)
    filename = f"{interaction.channel.name}-transcript.txt"
    await interaction.followup.send(
        content=f"{BRAND_NAME} ticket transcript for **{interaction.channel.name}**.",
        file=discord.File(io.BytesIO(transcript.encode("utf-8")), filename=filename),
        ephemeral=True,
    )


@bot.tree.command(name="seller_role", description="Give or remove a seller role (admin only)")
async def seller_role(
    interaction: discord.Interaction,
    member: discord.Member,
    role_type: Literal["seller", "trusted", "slot"],
    action: Literal["give", "remove"],
):
    if not await admin_gate(interaction):
        return
    role_id = {"seller": SELLER_ROLE_ID, "trusted": TRUSTED_SELLER_ROLE_ID, "slot": SLOT_ROLE_ID}[role_type]
    role = interaction.guild.get_role(role_id)
    if not role:
        return await interaction.response.send_message(
            f"I can't find the {role_type} role. Please check the ID in the config.", ephemeral=True
        )
    try:
        if action == "give":
            await member.add_roles(role, reason=f"By {interaction.user}")
            if role_type == "seller":
                await pool.execute("INSERT INTO sellers(user_id) VALUES($1) ON CONFLICT DO NOTHING", member.id)
        else:
            await member.remove_roles(role, reason=f"By {interaction.user}")
    except discord.Forbidden:
        return await interaction.response.send_message(
            "I don't have permission for that. Move my role above the seller roles and try again.", ephemeral=True
        )
    verb = "added to" if action == "give" else "removed from"
    await interaction.response.send_message(f"**{role.name}** {verb} {member.mention}.", ephemeral=True)


@bot.tree.command(name="sync_client_role", description="Give the default member role to everyone missing it (admin only)")
async def sync_client_role(interaction: discord.Interaction):
    if not await admin_gate(interaction):
        return
    await interaction.response.defer(ephemeral=True)
    role = interaction.guild.get_role(CLIENT_ROLE_ID)
    if not role:
        return await interaction.followup.send("I can't find the default member role. Please check the ID.", ephemeral=True)
    count = 0
    for m in interaction.guild.members:
        if m.bot or role in m.roles:
            continue
        try:
            await m.add_roles(role, reason="Client role sync")
            count += 1
            await asyncio.sleep(0.4)
        except discord.HTTPException:
            pass
    await interaction.followup.send(f"Done. The default member role was given to {count} members.", ephemeral=True)


@bot.tree.command(name="set_payment", description="Set the payment instructions your buyers see (sellers only)")
async def set_payment(interaction: discord.Interaction):
    if not await seller_gate(interaction):
        return
    current = await pool.fetchval("SELECT payment FROM sellers WHERE user_id=$1", interaction.user.id)
    await interaction.response.send_modal(PaymentModal(current or ""))


@bot.tree.command(name="product_add", description="Add a product to your shop (sellers only)")
async def product_add(interaction: discord.Interaction, name: str, price: float, stock: int, description: str = ""):
    if not await seller_gate(interaction):
        return
    if price <= 0 or stock < 0:
        return await interaction.response.send_message("Price must be above 0 and stock can't be negative.", ephemeral=True)
    await pool.execute("INSERT INTO sellers(user_id) VALUES($1) ON CONFLICT DO NOTHING", interaction.user.id)
    try:
        await pool.execute(
            "INSERT INTO products(seller_id,name,price,stock,description) VALUES($1,$2,$3,$4,$5)",
            interaction.user.id, name, price, stock, description,
        )
    except asyncpg.UniqueViolationError:
        return await interaction.response.send_message("You already have a product with that name.", ephemeral=True)
    await interaction.response.send_message(f"Added **{name}** at {money(price)} with {stock} in stock.", ephemeral=True)


async def owned_product(interaction: discord.Interaction, product_id: int):
    p = await pool.fetchrow("SELECT * FROM products WHERE id=$1", product_id)
    if not p:
        await interaction.response.send_message("No product with that ID.", ephemeral=True)
        return None
    if p["seller_id"] != interaction.user.id and not is_admin(interaction.user):
        await interaction.response.send_message("You can only manage your own products.", ephemeral=True)
        return None
    return p


@bot.tree.command(name="product_stock", description="Change the stock of your product by ID")
async def product_stock(interaction: discord.Interaction, product_id: int, stock: int):
    if not await seller_gate(interaction):
        return
    if not await owned_product(interaction, product_id):
        return
    stock = max(stock, 0)
    await pool.execute("UPDATE products SET stock=$1 WHERE id=$2", stock, product_id)
    await interaction.response.send_message(f"Stock for product #{product_id} is now {stock}.", ephemeral=True)


@bot.tree.command(name="product_price", description="Change the price of your product by ID")
async def product_price(interaction: discord.Interaction, product_id: int, price: float):
    if not await seller_gate(interaction):
        return
    if price <= 0:
        return await interaction.response.send_message("Price must be above 0.", ephemeral=True)
    if not await owned_product(interaction, product_id):
        return
    await pool.execute("UPDATE products SET price=$1 WHERE id=$2", price, product_id)
    await interaction.response.send_message(f"Product #{product_id} now costs {money(price)}.", ephemeral=True)


@bot.tree.command(name="product_remove", description="Remove your product by ID")
async def product_remove(interaction: discord.Interaction, product_id: int):
    if not await seller_gate(interaction):
        return
    if not await owned_product(interaction, product_id):
        return
    await pool.execute("DELETE FROM products WHERE id=$1", product_id)
    await interaction.response.send_message("Product removed.", ephemeral=True)


@bot.tree.command(name="product_list", description="See products (yours, or everyone's if you're staff)")
async def product_list(interaction: discord.Interaction):
    if not (is_staff(interaction.user) or can_sell(interaction.user)):
        return await interaction.response.send_message("This one is for sellers and the team only.", ephemeral=True)
    if is_staff(interaction.user):
        rows = await pool.fetch("SELECT * FROM products ORDER BY id")
    else:
        rows = await pool.fetch("SELECT * FROM products WHERE seller_id=$1 ORDER BY id", interaction.user.id)
    if not rows:
        return await interaction.response.send_message("No products yet. Add one with /product_add.", ephemeral=True)
    text = "\n".join(
        f"`#{r['id']}`  **{r['name']}**  •  {money(r['price'])}  •  stock {r['stock']}  •  <@{r['seller_id']}>"
        for r in rows
    )
    await interaction.response.send_message(
        embed=discord.Embed(title="Catalog", description=text[:4000], color=COLOR), ephemeral=True
    )


@bot.tree.command(name="coupon_add", description="Create a coupon (admin only). uses = 0 means unlimited")
async def coupon_add(interaction: discord.Interaction, code: str, percent: int, uses: int = 0):
    if not await admin_gate(interaction):
        return
    if not 1 <= percent <= 90:
        return await interaction.response.send_message("Percent must be between 1 and 90.", ephemeral=True)
    await pool.execute(
        "INSERT INTO coupons(code,percent,uses_left) VALUES($1,$2,$3) "
        "ON CONFLICT (code) DO UPDATE SET percent=$2, uses_left=$3",
        code.strip().upper(), percent, None if uses <= 0 else uses,
    )
    uses_text = "unlimited uses" if uses <= 0 else f"{uses} uses"
    await interaction.response.send_message(
        f"Coupon **{code.upper()}** created: {percent}% off, {uses_text}.", ephemeral=True
    )


@bot.tree.command(name="coupon_remove", description="Delete a coupon (admin only)")
async def coupon_remove(interaction: discord.Interaction, code: str):
    if not await admin_gate(interaction):
        return
    res = await pool.execute("DELETE FROM coupons WHERE code=$1", code.strip().upper())
    await interaction.response.send_message(
        "Coupon removed." if res.endswith("1") else "No coupon with that code.", ephemeral=True
    )


@bot.tree.command(name="orders_stats", description="Sales summary (all for staff, yours for sellers)")
async def orders_stats(interaction: discord.Interaction):
    staff = is_staff(interaction.user)
    if not (staff or can_sell(interaction.user)):
        return await interaction.response.send_message("This one is for sellers and the team only.", ephemeral=True)
    if staff:
        d = await pool.fetchrow("SELECT COUNT(*) c, COALESCE(SUM(total),0) s FROM orders WHERE status='delivered'")
        p = await pool.fetchrow(
            "SELECT COUNT(*) c FROM orders WHERE status IN ('awaiting_payment','pending_review','paid')"
        )
    else:
        uid = interaction.user.id
        d = await pool.fetchrow(
            "SELECT COUNT(*) c, COALESCE(SUM(total),0) s FROM orders WHERE status='delivered' AND seller_id=$1", uid
        )
        p = await pool.fetchrow(
            "SELECT COUNT(*) c FROM orders WHERE status IN ('awaiting_payment','pending_review','paid') AND seller_id=$1",
            uid,
        )
    e = discord.Embed(title=f"{BRAND_NAME}  •  Store Stats" if staff else "Your Stats", color=COLOR)
    e.add_field(name="Delivered orders", value=str(d["c"]), inline=True)
    e.add_field(name="Revenue", value=money(d["s"]), inline=True)
    e.add_field(name="In progress", value=str(p["c"]), inline=True)
    await interaction.response.send_message(embed=e, ephemeral=True)


if __name__ == "__main__":
    if not TOKEN:
        raise SystemExit("DISCORD_TOKEN is missing. Put your bot token in .env.")
    print("Starting bot...", flush=True)
    bot.run(TOKEN)
