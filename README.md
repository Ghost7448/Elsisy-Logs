# Elsisy LOGS

## 1) Install
```bash
npm install
```

## 2) Configure
Rename `.env.example` to `.env` and put:
- Bot Token
- Main server ID in SOURCE_GUILD_ID
- Logs server ID in LOG_GUILD_ID

You can either:
- put exact channel IDs in `.env`, OR
- leave IDs empty and name the channels exactly:
  - 〘 Logs 〙
  - 〘 Roles 〙
  - 〘 Voice・State 〙
  - 〘 Bans 〙
  - 〘 Kicks 〙
  - 〘 Bot・State 〙 (optional)
  - 〘 Timeouts 〙 (optional; dedicated timeout and AutoMod timeout logs)

## 3) Discord Developer Portal

The bot requests the Auto Moderation Configuration and Execution gateway intents in code.
Enable these Privileged Gateway Intents:
- SERVER MEMBERS INTENT
- MESSAGE CONTENT INTENT
- PRESENCE INTENT (optional)

## 4) Bot permissions
On the main server:
- View Audit Log
- Manage Server (required to receive AutoMod action-execution events)
- View Channels
- Read Message History

On logs server:
- View Channels
- Send Messages
- Embed Links
- Attach Files

## 5) Message database and full history backup

- `DB_PATH`: SQLite file path. On Railway, attach a Persistent Volume and set this to a path inside the mounted volume, for example `/data/messages.db`.
- Every time the bot starts, it automatically scans the complete available message history in every readable text channel, in pages of 100, and saves it to SQLite. Existing message IDs are updated rather than duplicated.
- Every new guild message is also saved immediately, including bot messages. `LOG_BOT_MESSAGES` only controls whether bot messages appear in log embeds; it does not disable database backup.
- The bot needs `View Channel` and `Read Message History` in each channel. Enable `MESSAGE CONTENT INTENT` in the Discord Developer Portal so message text can be read.
- Keep the SQLite database on persistent storage. If the database file is lost or the hosting platform uses ephemeral storage, the saved backup will be lost and must be rebuilt from the history Discord still makes available.
- Node.js `>=22.5.0` is required because the bot uses the built-in `node:sqlite` module.

## 6) Start
```bash
npm start
```

Important:
Discord does not expose every internal action as a separate event. This bot captures the broad Discord events and Audit Log actions available to bots. Deleted/edited message content is best captured while the bot is online and has Message Content Intent.
