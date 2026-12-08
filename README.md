# tg-queue-poster

A zero-dependency Telegram bot that collects media in a queue and reposts it to your channel on a schedule, with no "Forwarded from" header. Send or forward photos, videos, documents and albums to the bot, and it posts them one at a time, at fixed or random intervals. Works well fed by [TG-channel-forwarder](https://github.com/infinity6901/TG-channel-forwarder).

## Features

- **Python 3.9+ standard library only**: no pip install, suits tiny free hosts.
- **No media stored on disk**: it keeps Telegram `file_id`s in SQLite, so sends are instant and server-side.
- **Albums preserved**: grouped media is collected (debounced by `media_group_id`) and posted as one album.
- **Clean posts**: the forward header is gone, and the caption is reduced to its `#hashtags` (configurable).
- **No repeats**: dedupes by album id, original channel post and file id, so the same media is never queued or posted twice.
- **Scheduling**: fixed interval or a random window, plus quiet hours.
- **Safe failures**: network errors, Telegram 5xx and flood limits are retried, and the item stays queued. Only a real rejection (bad or expired file id) marks it failed, and `/retry` puts failed items back.
- **Admin only**: only the listed `ADMIN_USER_ID`s can feed or control the bot. The bot refuses to start without one.
- **Restart-safe**: an item interrupted mid-post returns to the queue on restart. The scheduler and `/post` never send the same item twice.
- **Several admins**: `ADMIN_USER_ID=111,222` (comma or space separated). Every listed user can feed and control the bot.
- **`/update`**: updates the bots from GitHub and restarts them, no host access needed.
- **Gist backup**: queue and checkpoint are saved to a GitHub gist and restored automatically if the host wipes its disk.
- **Command menu**: the commands are registered in Telegram, so they show up when you type `/`.
- Optional HTTP health endpoint via `PORT`.

## Setup

1. Create a bot with @BotFather and add it as an admin of your target channel (permission to post).
2. Copy `.env.example` to `.env` and fill in the three required values.
3. Run `python queue_poster_bot.py`.
4. Send or forward media to the bot in DM. It queues everything it receives.

## Configuration

Required:

| Variable | Meaning |
|---|---|
| `TELEGRAM_BOT_TOKEN` | Bot token from @BotFather |
| `TELEGRAM_CHAT_ID` | Target channel, `@name` or `-100…` id |
| `ADMIN_USER_ID` | Comma-separated numeric user ids allowed to feed and control the bot |

Optional:

| Variable | Default | Meaning |
|---|---|---|
| `POSTS_PER_RUN` | `1` | Queue items (single or album) posted per drop |
| `INTERVAL_MINUTES` | `60` | Fixed interval, used when the random window is off |
| `RANDOM_MIN_MINUTES`, `RANDOM_MAX_MINUTES` | `0` | Set both above 0 for a random interval, e.g. 30 and 90 |
| `QUIET_HOURS` | empty | e.g. `23:30-07:00`, no scheduled drops in that window |
| `CAPTION_MODE` | `tags` | `tags` = only hashtags, `full` = keep caption, `none` = blank |
| `EXTRA_HASHTAGS` | empty | Tags added to every post |
| `DB_PATH` | `./data/queue_bot.sqlite3` | SQLite file |
| `TZ` | system | Timezone for logs and quiet hours |
| `PORT` | off | Health endpoint port |
| `TELEGRAM_API` | `https://api.telegram.org` | Custom Bot API server |

## Admin commands (DM the bot)

| Command | What it does |
|---|---|
| `/post [n]` | Post `n` queued items now (default: `POSTS_PER_RUN`) |
| `/pause`, `/resume` | Stop or restart the scheduler |
| `/set interval 60` | Change the interval (minutes) |
| `/set random 30 90` | Random interval window, in minutes |
| `/set posts_per_run 2` | Items per drop |
| `/set caption_mode tags\|full\|none` | Caption handling |
| `/set extra_hashtags #tag` | Extra hashtags |
| `/set quiet_hours 23:30-07:00` or `none` | Quiet hours (validated) |
| `/retry` | Put failed items back in the queue |
| `/fwd`, `/backfill …` | Control the channel forwarder (status, backfill, settings): see below |
| `/backup` | Back up to the gist right now |
| `/restore` | Show what the gist holds, then `/restore confirm` (within 2 minutes) replaces the current queue, bot settings and forwarder checkpoint/settings with it and restarts. The data you had is kept as `*.pre-restore` files next to the originals |
| `/update` | Download the newest scripts from GitHub, install them and restart (see below) |
| `/clear` | Delete queued items and forget their dedupe keys, so they can be queued again |
| any other message | Shows queue status |

Settings changed with `/set` are saved in the database and survive restarts.

## Running both programs on one host

`run_both.py` is a launcher for hosts that give you a single startup command. Put `queue_poster_bot.py`, `channel_forwarder.py` (from [TG-channel-forwarder](https://github.com/infinity6901/TG-channel-forwarder)), `gist_backup.py` and `run_both.py` in one folder, install Telethon (`pip install telethon`) and start it with:

```bash
python run_both.py
```

It restores missing data from the gist, starts the poster and the forwarder (the forwarder when `TG_API_ID` and `TG_API_HASH` are set; `SOURCE_CHANNELS` and `TARGET_BOT` are optional because you can set them from the admin DM), and restarts either one if it crashes. Set `FORWARDER_ARGS` for extra forwarder flags (e.g. `--backfill 50`) and `RUN_FORWARDER=0` to run only the poster. Both programs read the same environment, so one `.env` (or the host's variable panel) is enough.

The forwarder runs as **your own Telegram account**, so set `TARGET_BOT` to this bot's username and put your own user id in `ADMIN_USER_ID`. You then control the bot from your normal account, in the same chat the forwarded posts arrive in.

On a host with no terminal, log in once on your computer, generate a Telethon `StringSession`, and put it in `TG_SESSION`.

## Controlling the forwarder from the DM

When `channel_forwarder.py` runs next to the poster (same folder, or the same `CONTROL_DIR`), you can drive it from your admin DM. The two programs talk through small files in a `control/` folder.

| Command | What it does |
|---|---|
| `/fwd` | Status: running or paused, sources, current backfill with live counts, live forwards, last forward, every setting (✎ marks ones you changed) |
| `/backfill 50` | Forward the last 50 posts of each source |
| `/backfill all` | Forward the whole history, continuing from the saved checkpoint |
| `/backfill from=2026-11-30 to=2026-12-06` | Forward only that date window (host's local time). Add a time with `from=2026-11-30T09:00` |
| `/backfill … dry` | Preview only: logs what would be kept or skipped, forwards nothing |
| `/backfill … source=@chan` | Only that source (`@username`, id or part of the title) |
| `/backfill … from_id=N to_id=N` | Limit by message id |
| `/backfill … reset` | Redo posts even if an earlier run (or live forwarding) already handled them |
| `/fwd set key value` | Change a setting while it runs (see below). `/fwd set` lists the keys; `/fwd set key reset` restores the default |
| `/fwd pause`, `/fwd resume` | Hold or release forwarding (live posts wait and go out after resume) |
| `/fwd cancel` | Stop the running backfill and drop queued ones |
| `/fwd reset [@source]` | Clear the saved checkpoint |
| `/fwd restart` | Restart the forwarder |
| `/fwd source` | List the source channels (and any that couldn't be found) |
| `/fwd source add @chan` / `remove @chan` / `set @a @b` | Change which channels are forwarded. Usernames or numeric ids; the forwarder's Telegram account must have joined them. Each name is checked first, a wrong one changes nothing, and the forwarder restarts itself to apply the change |
| `/fwd target` / `/fwd target here` / `/fwd target @bot` | Show or change where the forwarder sends posts. `here` means this poster bot |
| `/set channel @yourchannel` | Change the channel this bot posts to (username or `-100…` id). The bot must be an admin with Post messages; it is checked first. `/set channel reset` goes back to `TELEGRAM_CHAT_ID`. Saved in the database, so it is part of the gist backup |
| `/fwd joins` | Count pending join requests of your channel (set `/fwd set joins_channel @chan` first) |
| `/fwd joins approve 50` / `approve all` / `stop` | Approve the backlog slowly, one every `joins_delay` seconds (default 1.5). Uses the forwarder's user session, so that account must be a channel admin with the invite-users right. Bots cannot see this backlog |

Backfills run alongside live forwarding, one at a time, and the forwarder messages you when each one starts and finishes. The forwarder remembers which message ids of each source it has already handled, whatever kind of run did it, so a later backfill (for example a date window over all sources) skips what is finished and only does what is new. Use `source=@chan` to limit a run to one channel. A date-window backfill never moves the resume checkpoint, so testing a week of history can't make a later full backfill skip older posts.

Settings you can change: `media_only`, `photos_only`, `skip_forwards`, `skip_links`, `skip_buttons`, `drop_author`, `dry_run` (on/off), `max_caption_len`, `forward_delay`, `backfill_delay`, `joins_delay` (seconds), `skip_words`, `allow_links`, `sources`, `target`, `joins_channel` (`/fwd source` and `/fwd target` are friendlier ways to change the first two). List settings take a full list (`/fwd set skip_words vip promo`), `+item` / `-item` to add or remove (`/fwd set skip_words +ads -promo`), or `none` to clear. Changes are saved (in `forwarder_settings.json`, included in the gist backup) and survive restarts; `dry_run` is the exception and always resets to off on restart. `sources` and `target` restart the forwarder to take effect.

## Updating with `/update`

`/update` downloads `queue_poster_bot.py`, `gist_backup.py` and `run_both.py` from this repo's `main` branch, plus `channel_forwarder.py` from TG-channel-forwarder, for whichever of those files exist in the folder. It only installs if every download is the expected script and compiles; otherwise nothing changes. Old versions are kept as `*.bak`. After installing, the bot restarts itself, and under `run_both.py` both programs restart.

If an updated version crashes straight away three times in a row, `run_both.py` puts the `*.bak` files back.

Set `SELF_UPDATE=1` (and `SELF_UPDATE_HOURS`) to also check automatically. Use `SELF_UPDATE_BASE` / `FORWARDER_UPDATE_BASE` to update from a fork. Only enable this for repos you trust: whatever is on `main` runs on your host.

## Backup to a GitHub gist

Set `GIST_TOKEN` to a GitHub token with **only the `gist` scope**. The bot then uploads the queue (queued and failed items, dedupe keys, `/set` settings) and the forwarder's `forwarder_state.json` a few minutes after something changes (`BACKUP_MINUTES`, default 15), and restores them on start when the local files are missing. `/backup` uploads immediately; `/restore` brings the gist copy back on demand (the automatic restore on start only fills in files that are missing). The bot token and Telegram session are never uploaded.

The gist is found by its description, so you don't need `GIST_ID` unless you want to pin one. A "secret" gist is unlisted, not private: anyone with its link can read it. It contains file ids, captions and channel ids.

## Tests

```bash
python3 -m unittest discover -s tests
```

## Notes

- Telegram doesn't allow documents in the same album as photos or videos, so such items are posted as two albums: photos/videos first, then documents.
- File ids belong to your bot. Media must be sent to this bot, not another one, for the ids to work.

### Setting up from scratch without a `.env` for channels

With only `TG_API_ID`, `TG_API_HASH`, the poster's `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` and `ADMIN_USER_ID` set, `run_both.py` starts both programs. The forwarder stays idle (and `/fwd` says why) until you send `/fwd target here` and `/fwd source add @somechannel` from your admin DM. Use `/set channel` to point the poster at a different channel at any time.
