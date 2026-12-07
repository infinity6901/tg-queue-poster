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
| `/clear` | Delete queued items and forget their dedupe keys, so they can be queued again |
| any other message | Shows queue status |

Settings changed with `/set` are saved in the database and survive restarts.

## Tests

```bash
python3 -m unittest discover -s tests
```

## Notes

- Telegram doesn't allow documents in the same album as photos or videos, so such items are posted as two albums: photos/videos first, then documents.
- File ids belong to your bot. Media must be sent to this bot, not another one, for the ids to work.
