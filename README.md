# Smart Telegram Bot User ID Extractor

A sequential, checkpointed Python utility built on **Pyrogram** that uses Telegram's MTProto `updates.getDifference` slices to safely recover and extract unique user IDs from bot update payloads using telegram bot token.

---

## Features
- **Single sequential cursor:** Advances `pts`, `qts`, and `date` in strict order.
- **Crash-safe:** Appends and `fsync`s newly discovered IDs to `all_users.txt` before atomically updating `extraction_checkpoint.json`.
- **Resumable:** Automatically continues from the last saved checkpoint and extends `target_pts` if new server updates arrive in between run.
- **Explicit gap handling:** Proceeds safely on `DifferenceTooLong` rather than silently skipping unavailable update history.

---

## Limitations & Scope
- This utility does not **guarantee** a complete history of every user who has ever interacted with the bot, it only collects user IDs present in recoverable `updates.getDifference` responses (though in most cases, the full list is available)
- **No group member scraping**: Does not enumerate members of a group or channel.
- Use this script strictly on accounts and bots you are **authorized** to manage.

---

## Prerequisites
- **[Python 3.9+](https://python.org)** with a **[Python virtual environment (`venv`)](https://python.org)**
- Telegram **API ID** and **API Hash** from **[my.telegram.org](https://telegram.org)** (see **[Telegram's API guide](https://telegram.org)** for steps)
- A valid **Telegram Bot Token** from **[@BotFather](https://t.me/botfather)**

---

## Setup & Installation

1. **Clone the repository:**
   ```bash
   git clone https://github.com/shaan-dwivedi/telegram-bot-user-extractor.git
   cd telegram-bot-user-extractor
   ```

2. **Create a virtual environment and install dependencies:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   python -m pip install -U pip
   python -m pip install -r requirements.txt
   ```

---

## Configuration

Create a `.env` file (or configure your environment variables) with your Telegram credentials:

```bash
cp .env.example .env
```
```env
API_ID=12345678
API_HASH=your_telegram_api_hash
BOT_TOKEN=your_telegram_bot_token
```

---

## Usage

Run the extractor script:
```bash
python main.py
```

### Output Files
- `all_users.txt` — Plain-text list of unique extracted user IDs (one per line).
- `extraction_checkpoint.json` — Tracks the latest `pts`, `qts`, and `date` state so interrupted runs can resume safely.

---

## License
Distributed under the MIT License. See `LICENSE` for more information.