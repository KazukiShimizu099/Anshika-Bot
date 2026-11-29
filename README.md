# Unpaid Cart Discord Bot

A crypto-only private shop and community bot for the Unpaid Cart server. It includes ticket intake (orders, support, replacements, rewards, and middleman requests), transcripts, seller tools, slots, invite tracking, and reaction-entry giveaways.

## Setup

1. Install Python 3.11 or newer and create a PostgreSQL database.
2. In the Discord Developer Portal, enable **Server Members Intent** and **Message Content Intent** for the bot. Invite it with the `bot` and `applications.commands` scopes. Give it the permissions needed for private tickets, embeds, message management, reactions, and role assignment.
3. Copy `.env.example` to `.env` (or edit the included `.env`) and fill in your bot token, database URL, server ID, and the IDs for roles/channels/categories in your own server. IDs are intentionally not copied from the source bot.
4. Install and run:

   ```bash
   python -m venv .venv
   source .venv/bin/activate  # Windows: .venv\\Scripts\\activate
   pip install -r requirements.txt
   python bot.py
   ```

5. In your server, run `/setup_panel` to publish the private help desk. Give the bot the `Manage Roles` permission and move its role above the member/seller roles if you want automatic role assignment.

## Main commands

- Prefix commands use `?`.
- Sellers set crypto payment details with `/set_payment`; buyer flows request blockchain transaction IDs.
- `/setup_panel` — publish the ticket menu. The **Request a Middleman** category opens a private trade coordination ticket; it does not send members to another server.
- `/giveaway start` — start a giveaway. Role and active-invite requirements are optional; participants react with 🎉 to enter and remove their reaction to leave.
- `/ticket_add` and `/ticket_remove` — manage ticket access.
- `/ticket_rename` and `/ticket_transcript` — rename a ticket or download its transcript without closing it.
- `/msg` — post a message as the bot. After running it, send your message in the same channel; use Discord's emoji picker there for animated/custom server emojis. The bot must be able to use that emoji. The source message is deleted after posting.
- `/slot`, `/product_*`, `/orders_stats`, `/seller_role`, and invite commands — staff/store tools.

The bot registers slash commands to `GUILD_ID`. PostgreSQL is required for persistent tickets, orders, giveaway entries, invites, and slots.
