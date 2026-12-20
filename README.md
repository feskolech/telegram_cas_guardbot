# TG CAS Guard Bot

Anti-spam bot for Telegram groups. Every new member and every message author is
checked against two shared spam databases, and known spammers are banned (or
reported) automatically.

Detection sources:
- **lols.bot API**: account reputation lookup, no key needed.
- **CAS API** (Combot Anti-Spam): shared blacklist of known spam accounts.
  **Requires an API key** (see below).

> The CAS bulk `export.csv` list was discontinued by CAS ("CSV exports are not
> supported anymore, please use /check"), so the bot no longer downloads it.

## Features
- Per-chat modes:
  - `/notify`: report only
  - `/quickban`: ban + delete the spammer's recent messages
- `/silent`: quickban without a chat notification
- `/blockchannels`: delete posts made on behalf of foreign channels and ban those
  channels (quickban) or report them (notify). Anonymous admins and the chat's
  linked channel are never affected.
- Rechecks recently seen users periodically (per-chat overrides in the dashboard)
- Deduplicates actions per user; a failed ban (e.g. missing rights) is retried
  instead of being recorded as done
- Whitelist / unban: `/unban <userid or channel id>`
- Diagnostics: `/check <userid>` or reply with `/check`
- Status: `/status` (mode, recheck policy, **health of every source**)
- Stats: `/stats` (24h / 7d / 30d)
- **Source health alerts**: if lols.bot or CAS keeps failing for
  `SOURCE_ALERT_AFTER` (default 30m), the bot DMs the owners, and DMs again when
  it recovers. Idle sources are probed every `SOURCE_PROBE_INTERVAL` so outages
  are noticed even in quiet chats.
- Optional admin dashboard with per-chat stats, recent actions, errors, source
  health and per-chat recheck settings.

Admin commands (`/notify`, `/quickban`, `/silent`, `/blockchannels`, `/unban`,
`/stats`, and `/check` / `/status` in groups) are available only to chat
administrators, including anonymous admins. In a private chat with the bot,
`/check` is rate limited (`CHECK_RATE_LIMIT_PER_MIN`) and `/status` shows source
health.

![Admin dashboard](docs/dashboard.png)

<sub>Screenshots use demo data.</sub>

## Requirements (Telegram)
Bot must be admin with:
- Ban users
- Delete messages

Also disable Privacy Mode in BotFather to receive all messages:
BotFather -> /setprivacy -> Disable

## CAS API key
Since late 2026 every CAS API request needs a key (the same key as the Combot API):
1. Sign in at [combot.org](https://combot.org) with Telegram.
2. Open **Settings**, find the **API key** block, click **Reset API key** if none
   is shown, and copy it.
3. Put it in `.env` as `CAS_API_KEY=...` and restart the bot.

Without a key the bot still works with lols.bot only; `/status` shows CAS as
`disabled`. If the key is revoked, CAS shows as `down` (HTTP 401) and the owners
get an alert.

## Run (Docker)
1. Copy `.env.example` to `.env`, set `BOT_TOKEN` and `CAS_API_KEY`.
2. Set `ALERT_CHAT_IDS` (or `ADMIN_TELEGRAM_IDS`) to your Telegram user ID and
   send `/start` to the bot once, so it is allowed to DM you.
3. `docker compose up -d --build`

The containers run as an unprivileged user with UID/GID 1000. If `./data` on the
host belongs to another user, build with `--build-arg UID=$(id -u) --build-arg GID=$(id -g)`
or `chown -R 1000:1000 data`. Both services have Docker healthchecks.

Tuning:
- `HTTP_TIMEOUT_SECONDS`: HTTP timeout for CAS and LOLS.
- `LOLS_CACHE_TTL` / `CAS_CACHE_TTL`: lookup cache TTLs (cached per user, shared across chats).
- `LOLS_COOLDOWN_SEC` / `CAS_COOLDOWN_SEC`: circuit breaker after errors. CAS auth
  errors (401/403) back off for 10 minutes.
- `RECHECK_INTERVAL`, `RECHECK_WINDOW_HOURS`, `RECHECK_MAX_USERS`: periodic recheck of
  recently seen users.
- `SOURCE_ALERT_AFTER`, `SOURCE_PROBE_INTERVAL`, `ALERT_CHAT_IDS`: outage alerts.
- `ERROR_LOG_TTL_DAYS` (default 14), `ACTION_LOG_TTL_DAYS` (default 180, `0` keeps
  forever): database retention.

### Run from GHCR image (optional)
CI publishes an image on every push to `main` (`latest`), on version tags
(`vX.Y.Z`) and per commit (`sha-xxxxxxx`):
```bash
docker pull ghcr.io/feskolech/telegram_cas_guardbot:latest
```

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
1. Set in `.env`:
   - `ADMIN_ENABLED=true`
   - `ADMIN_AUTH_MODE=token|telegram|both`
   - `ADMIN_TOKEN=...` (required for token mode; use a long random value)
   - `ADMIN_PORT=9005`
2. Start with profile: `docker compose --profile admin up -d --build`
3. Open `http://127.0.0.1:9005/` (or your reverse proxy), or call the API with
   `Authorization: Bearer <ADMIN_TOKEN>`.

The dashboard shows source health (with a 24h error strip per source), activity
for 24h / 7d / 30d, actions per day, time to action, recent actions and errors.
Selecting a chat opens its settings: mode (quickban / notify), silent, blocking of
foreign channels, and the recheck policy (enable/disable, interval, watch window,
users per cycle). Changes apply to the bot immediately. The page refreshes every 30s.

![Chat settings](docs/chat-settings.png)

Security notes:
- Run it behind HTTPS (see `nginx-cas-admin.example.conf`); Telegram login and
  secure cookies require it.
- API docs (`/docs`, `/openapi.json`) are disabled.
- Token login is limited to 10 failed attempts per IP per 15 minutes.
- Telegram login only admits IDs listed in `ADMIN_TELEGRAM_IDS`; an empty or
  unparsable list admits nobody.

#### Telegram login (optional)
If `ADMIN_AUTH_MODE` includes `telegram`:
1. Set in `.env`:
   - `ADMIN_PUBLIC_URL=https://your-domain`
   - `ADMIN_TELEGRAM_BOT_USERNAME=your_bot_username`
   - `ADMIN_TELEGRAM_BOT_TOKEN=` (optional, defaults to `BOT_TOKEN`)
   - `ADMIN_TELEGRAM_IDS=123,456` (allowed Telegram user IDs)
   - `ADMIN_SESSION_SECRET=...`
   - `ADMIN_TELEGRAM_AUTH_MAX_AGE_SEC=86400` (max age of login payload)
2. In BotFather, set domain: `/setdomain` to your `ADMIN_PUBLIC_URL` host.
3. Open `https://your-domain/login` and authenticate.

## Development
```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt pytest httpx
.venv/bin/python -m pytest -q
```
CI runs the tests on every push and pull request.

## Backup / Restore
The bot uses SQLite stored in `./data/bot.sqlite3`.

Backup:
```bash
docker compose down
tar -czf cas-guard-backup.tgz data/
```

Restore on a new server:
1. Copy `cas-guard-backup.tgz` and the repo to the new server.
2. Extract: `tar -xzf cas-guard-backup.tgz`
3. Ensure `.env` is configured and start: `docker compose up -d --build`

Logs:
- SQLite: `./data/bot.sqlite3` (action log, error log, source health)
- Ban/notify audit log: `./data/banned.txt`
