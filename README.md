# Channel-Cloning

An owner-only Telegram group and channel assistant.

- **Copy** all content (videos, photos, files, text) from one channel to another,
  with optional extras:
  - **Replace words** in captions/text and/or file names.
  - **Replace links** — rewrite the hidden URL inside hyperlinks (e.g.
    `t.me/oldchannel` → `t.me/newchannel`).
  - **Custom thumbnail** — upload a photo to use as the thumbnail for copied
    videos/documents.
  - **Caption / promo link** — add extra text (and a clickable promo link) to
    every caption, appended or prepended.
  - **Live speed** — `/status` shows transfer speed and messages/min with a
    progress bar and ETA.
- **Create** several private channels with the same name in one go.

## Setup

1. Get `API_ID` and `API_HASH` from [my.telegram.org](https://my.telegram.org).
2. Create a bot with [@BotFather](https://t.me/BotFather) and get its `BOT_TOKEN`.
3. Set the environment variables and run the worker.

### Environment variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `API_ID` | yes | — | From my.telegram.org (used to log in every user) |
| `API_HASH` | yes | — | From my.telegram.org |
| `OWNER_ID` | yes | — | Numeric Telegram ID allowed to use the bot |
| `BOT_TOKEN` | yes | — | From @BotFather |
| `RESTRICT` | no | `1` | Created channels block forwarding |
| `MAX_COUNT` | no | `50` | Max channels per `/create` |
| `CREATE_DELAY` | no | `3` | Seconds between created channels |
| `DELAY` | no | `1.5` | Seconds between copied messages |
| `EDIT_EVERY` | no | `4` | Seconds between live status updates |
| `SESSIONS_FILE` | no | `sessions.json` | Where logged-in sessions are stored |
| `THUMB_DIR` | no | `thumbs` | Folder for per-user custom thumbnails |
| `DOWNLOAD_DIR` | no | `./dl_tmp` | Where big files are downloaded temporarily. Keep it on large storage, not `/tmp` |
| `USE_FAST` | no | `1` | Parallel multi-connection **upload** (fast uploads). Set `0` to disable |
| `USE_FAST_DL` | no | `1` | Parallel **download** via FastTelethon. Set `0` for plain download |
| `STALL_SECONDS` | no | `180` | Abort and retry a transfer if it makes no progress for this long (dead connection) |
| `PIPELINE` | no | `0` | `1` = overlap download+upload (~2x, more connections). `0` = one at a time (stable) |
| `FAST_UPLOAD_MB` | no | `5` | When `USE_FAST=1`, files larger than this use parallel transfer |
| `FT_CONNECTIONS` | no | `8` | Parallel connections per transfer (lower = more stable on small hosts) |
| `PROGRESS_FILE` | no | `progress.json` | Per-user copy progress |
| `SETTINGS_FILE` | no | `settings.json` | Per-user saved settings |

`SESSION_STRING` is no longer used.

### Run

```bash
pip install -r requirements.txt
python bot.py
```

Then open your bot in Telegram, press **Start**, and send `/login`.

## Logging in

1. Send `/login` from the configured owner account.
2. Open the QR on a second screen. On your phone open Telegram → Settings → Devices → Link Desktop Device and scan it before it expires.
3. Accounts with two-step verification use the private hosting secret `GROUP_OWNER_2FA`. After a successful login, remove this secret and apply the configuration. The saved owner session supports restarts. Use `/logout` to end the session.

## Commands

`/login`, `/logout`, `/copy`, `/group`, `/create`, `/status`, `/errors`, `/stop`,
`/ping`, `/about`, `/help`.

Shortcuts: `/copy <source> <destination> [message id]` and `/create <name> <number>`.

## Privacy note

Logged-in session strings are stored in `SESSIONS_FILE`. A session string grants
full access to that account, so keep the file private and use persistent storage
on your host so users stay logged in across restarts.

## Clone a group

After logging in, send `/group` and enter the source group's @username or
numeric ID. You can also send `/group @sourcegroup`. The bot creates a fresh
private group under the logged-in account and sends its invite link. It copies
the group name, description and available profile photo. In forums it recreates
topics, routes messages and albums to their corresponding topics, and restores
topic pins and closed or hidden states.

Text, photos, videos, documents and albums use the same transfer and retry
functions as `/copy`, including its download/re-upload fallback and speed setting.
Both commands forward eligible native polls and quizzes, including all options
and Telegram grading. The group command routes each to its matching new topic.
When link rewriting requires a new quiz, the account needs a visible answer key.
For protected third-party items both commands request a native Telegram forward to the
matching topic. Telegram forwarding denials are skipped and listed in /errors. Any skips leave
the group clone marked incomplete. Use
`/status`, `/errors` and `/stop` during a clone.

The bot remaps clickable text, visible Telegram URLs and URL-button labels in
messages and captions using the actual new message and topic IDs. It handles
public and private post links and the primary source invite when available.
Links to later messages are updated after copying. A missing target opens the
new group, and the status includes the affected message count. Rebuilt polls
with links to later posts use the new group invite, as poll text cannot be
edited afterward.

Each run creates a separate group. A stopped run leaves the partial group in
your account. Telegram assigns new message dates and sender information.
Members, admins, individual permissions and bot callback actions do not transfer.

### Recreate quizzes from a question bank

Attach your JSON file in the owner's bot chat and use `/group <source ID>` as
the file caption. See `quiz-template.json` for the format. Each entry supplies
its source poll message ID, question, options in order, the 1-based correct
option number, and an optional explanation. Include entries for any quizzes you want to supply yourself. The bot validates all entries
and their source positions before creating the group. It publishes fresh
anonymous Telegram quizzes in the matching topics, with new vote counts.
