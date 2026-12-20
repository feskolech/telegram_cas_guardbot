# TG CAS Guard Bot

Anti-spam bot for Telegram groups with hybrid detection:
- Local blacklist from CAS `export.csv`
- On-demand lols.bot API check
- On-demand CAS API check

What are CAS and lols.bot?
- CAS (Combot Anti-Spam) is a shared blacklist of known spam accounts.
- lols.bot provides an account reputation API.

## Features
- Per-chat modes:
  - /notify (report only)
  - /quickban (ban + delete cached messages)
- /silent (quickban only: ban + delete messages without sending a chat notification)
- Refreshes CAS export every 30m (configurable)
- Rechecks seen users every N (e.g. 15m)
- Supports per-chat recheck overrides in the admin dashboard for aggressive channels
- Deduplicates actions per user (no repeated notifications/bans)
- Whitelist/unban:
  - /unban <userid> (adds to whitelist for this chat + tries to unban)
- Manual diagnostics:
  - /check <userid> (or reply with /check in chat/DM to inspect export, LOLS, CAS, whitelist, and action state)
- Status:
  - /status (bot status, mode, intervals, local DB size)
- Stats:
  - /stats (24h / 7d / 30d counts)
- LOLS and CAS checks are cached for a short TTL to reduce API load.
- Optional admin dashboard (read-only) with per-chat stats, recent actions, and source refresh times.

![Admin dashboard](docs/cas.png)

## Requirements (Telegram)
Bot must be admin with:
- Ban users
- Delete messages

Also disable Privacy Mode in BotFather to receive all messages:
BotFather -> /setprivacy -> Disable

## Run (Docker)
1) Copy `.env.example` to `.env`, set BOT_TOKEN
2) `docker compose up -d --build`

Tuning:
- `HTTP_TIMEOUT_SECONDS` controls HTTP timeouts for CAS, LOLS, and source downloads.
- `RECHECK_WINDOW_HOURS` controls how long a user stays in the recheck watch window after first being seen in a chat.
- `RECHECK_MAX_USERS` limits recheck batch size per chat (`0` means no limit).
- `LOLS_CACHE_TTL` / `CAS_CACHE_TTL` control API cache TTLs.
- `LOLS_COOLDOWN_SEC` / `CAS_COOLDOWN_SEC` enable simple circuit breakers for API errors/timeouts.

### Run from GHCR image (optional)
If you prefer pulling a prebuilt image:
```bash
docker pull ghcr.io/feskolech/telegram_cas_guardbot:latest
```

You can also use a fixed version tag (e.g. `v1.0.1`).

Minimal `docker-compose` example:
```yaml
services:
  bot:
    image: ghcr.io/feskolech/telegram_cas_guardbot:latest
    env_file:
      - .env
    volumes:
      - ./data:/data
    restart: unless-stopped
```

If you use the admin dashboard, set `image:` for both `bot` and `admin` to the same tag.

### Admin dashboard (optional)
1) Set in `.env`:
   - `ADMIN_ENABLED=true`
   - `ADMIN_AUTH_MODE=token|telegram|both`
   - `ADMIN_TOKEN=...` (Bearer token, required for token mode)
   - `ADMIN_PORT=9005`
2) Start with profile:
   - `docker compose --profile admin up -d --build`
3) Open: `http://<host>:9005/`
    - Send header: `Authorization: Bearer <ADMIN_TOKEN>`

The dashboard also lets you override recheck policy per chat:
- enable or disable periodic rechecks;
- set a custom interval for aggressive chats;
- limit the watch window to recently first-seen users in that chat;
- cap how many users are rechecked per cycle.

Note: The admin service is intended to run behind a reverse proxy (HTTPS). This is required for Telegram login and secure cookies. If you do not use Telegram login, you can access it directly on `http://<host>:9005/` with token auth.

#### Telegram login (optional)
If `ADMIN_AUTH_MODE` includes `telegram`:
1) Set in `.env`:
   - `ADMIN_PUBLIC_URL=https://your-domain`
   - `ADMIN_TELEGRAM_BOT_USERNAME=your_bot_username`
   - `ADMIN_TELEGRAM_BOT_TOKEN=` (optional, defaults to `BOT_TOKEN`)
   - `ADMIN_TELEGRAM_IDS=123,456` (allowed Telegram user IDs)
   - `ADMIN_SESSION_SECRET=...`
   - `ADMIN_TELEGRAM_AUTH_MAX_AGE_SEC=86400` (max age of login payload)
2) In BotFather, set domain: `/setdomain` to your `ADMIN_PUBLIC_URL` host.
3) Open `https://your-domain/login` and authenticate.

### Backup / Restore
The bot uses SQLite stored in `./data/bot.sqlite3`.

Backup:
```bash
docker compose down
tar -czf cas-guard-backup.tgz data/
```

Restore on a new server:
1) Copy `cas-guard-backup.tgz` and the repo to the new server.
2) Extract:
```bash
tar -xzf cas-guard-backup.tgz
```
3) Ensure `.env` is configured and start:
```bash
docker compose up -d --build
```

Logs:
- SQLite: ./data/bot.sqlite3
- Ban/notify audit log: ./data/banned.txt

Stats:
- Stored in SQLite action_log table and pruned with seen TTL.
