# Unpaid Cart Discord Bot

A crypto-only private shop and community bot for the Unpaid Cart server. It includes ticket intake (orders, support, replacements, rewards, and middleman requests), transcripts, seller tools, slots, invite tracking, and reaction-entry giveaways.

## Setup

1. Install Python 3.11 or newer and create a PostgreSQL database.
2. In the Discord Developer Portal, enable **Server Members Intent** and **Message Content Intent** for the bot. Invite it with the `bot` and `applications.commands` scopes. Give it the permissions needed for private tickets, embeds, message management, reactions, and role assignment. Invite attribution also needs **Manage Server** to read invite-use counts and **Manage Channels** for invite create/delete cache events; the bot enables Discord's Guild Invites intent.
3. Copy `.env.example` to `.env` (or edit the included `.env`) and fill in your bot token, PostgreSQL connection URI, server ID, and the IDs for roles/channels/categories in your own server. `DATABASE_URL` must begin with `postgresql://` or `postgres://`. If using Supabase, click **Connect** in the project dashboard and copy a PostgreSQL connection URI; do not use the `https://` project/API URL. In Render, set this under **Environment** and redeploy. IDs are intentionally not copied from the source bot.
4. Install and run:

   ```bash
   python -m venv .venv
   source .venv/bin/activate  # Windows: .venv\\Scripts\\activate
   pip install -r requirements.txt
   python bot.py
   ```

5. In your server, run `/setup_panel` to publish the private help desk. Give the bot the `Manage Roles` permission and move its role above the member/seller roles if you want automatic role assignment. For auto-role troubleshooting, also check that `CLIENT_ROLE_ID` and `GUILD_ID` in Render match your server, and enable **Server Members Intent** in the Discord Developer Portal.

## Main commands

- Prefix commands use `?`; user prefix and slash commands are limited to `COMMAND_CHANNEL_ID` (staff/admins are exempt).
- `+shizu @member reason` records one vouch per member pair in `VOUCH_CHANNEL_ID`; `+shizu @member` shows the total and five recent vouches in the command channel.
- Sellers set crypto payment details with `/set_payment`; buyer flows request blockchain transaction IDs.
- `/setup_panel` — publish the ticket menu.
- `/setup_exchange_panel` — post C2I/I2C quote buttons. C2I accepts a coin symbol and the user’s stated USD value; I2C supports USDT or LTC. Quotes use ₹100 per USD and LTC uses a live spot estimate. Confirmed requests open a private staff ticket; no funds move automatically.
- `?txid <network> <hash>` — look up public on-chain details for BTC, LTC, ETH, DOGE, or DASH with an animated loading indicator. This reports chain status and public addresses only; it cannot identify people, and staff still needs to match the expected recipient and amount.
- `?upi` — explains that UPI references are not automatically verified until a provider integration is configured.
- `?autoreply add keyword,keyword | response`, `?autoreply remove ID`, `?autoreply list` — manage case-insensitive custom replies (staff/admin only). Messages containing `pay`, `payment`, or `payments` do not trigger auto-replies. The **Request a Middleman** category opens a private trade coordination ticket; it does not send members to another server.
- `/giveaway start` — start a giveaway. Role and invite requirements are displayed for information only and never checked; anyone can react with 🎉 to enter or remove their reaction to leave.
- `/ticket_add` and `/ticket_remove` — manage ticket access.
- `/ticket_rename` and `/ticket_transcript` — rename a ticket or download its transcript without closing it.
- `/msg` — post a message as the bot. After running it, send your message in the same channel; use Discord's emoji picker there for animated/custom server emojis. The bot must be able to use that emoji. The source message is deleted after posting.
- `/slot`, `/product_*`, `/orders_stats`, `/seller_role`, and invite commands — staff/store tools.

The bot registers slash commands to `GUILD_ID`. PostgreSQL is required for persistent tickets, orders, giveaway entries, invites, and slots.
