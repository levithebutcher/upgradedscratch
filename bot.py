# bot.py
# ---------------------------------------------------------------
# Main entry point.
# Commands: /start, /forums, /mode, /priority, /status, /stop, /polling
# Message handler: URL or hybrid filter input handler
# JobQueue: polling setup + restart persistence
# ---------------------------------------------------------------

import asyncio
import html
import logging
from logging.handlers import RotatingFileHandler
import os
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from telegram import BotCommand, Update
from telegram.constants import ChatType, ParseMode
from telegram.error import BadRequest, Conflict, NetworkError, TimedOut
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    MessageHandler,
    filters,
    ContextTypes,
)

from config import (
    BOT_TOKEN,
    DATA_DIR,
    DEFAULT_PRIORITY,
    POLL_INTERVAL_SECONDS,
    POLL_TARGET_CHAT_ID,
    SITE_DOMAINS,
    LOG_LEVEL,
    is_admin,
)
from scraper import (
    get_post_details,
    is_topic_url,
    is_forum_url,
    is_valid_dropmms_url,
)
from storage import (
    get_user_settings,
    set_user_mode,
    set_user_priority,
    has_sent_posts_file,
    get_polling_state,
    set_polling_state,
)
from polling import (
    poll_new_posts,
    mark_existing_posts_as_sent,
    send_formatted_post,
    resolve_polling_chat_id,
)
from keyboards import build_start_menu_keyboard
from forum_handlers import (
    cmd_forums,
    handle_forum_callback,
    show_filter_menu_for_url,
    try_handle_filter_text,
    clear_awaiting_filter,
    cleanup_ephemeral_msg,
    delete_message_safe,
    is_chat_busy,
    request_stop,
    track_ephemeral_msg,
)

# ===============================================================
# LOGGING SETUP (Console + Rotating bot.log)
# ===============================================================
def _setup_logging() -> None:
    log_dir = DATA_DIR or os.path.dirname(os.path.abspath(__file__))
    os.makedirs(log_dir, exist_ok=True)
    log_path = os.path.join(log_dir, "bot.log")
    log_level = getattr(logging, LOG_LEVEL, logging.INFO)

    handlers: list[logging.Handler] = [logging.StreamHandler()]
    try:
        handlers.append(
            RotatingFileHandler(
                log_path,
                maxBytes=2 * 1024 * 1024,
                backupCount=2,
                encoding="utf-8",
            )
        )
    except OSError:
        pass

    logging.basicConfig(
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        level=log_level,
        handlers=handlers,
        force=True,
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


_setup_logging()
logger = logging.getLogger(__name__)

_URL_IN_TEXT_RE = re.compile(r"https?://[^\s<>\"']+", re.I)


def _extract_first_url(text: str) -> str | None:
    """Extract first HTTP/HTTPS URL from message text."""
    match = _URL_IN_TEXT_RE.search(text or "")
    if not match:
        return None
    return match.group(0).rstrip(".,;:!?)]}")


# ===============================================================
# /start COMMAND
# ===============================================================
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return

    chat_id = message.chat_id
    clear_awaiting_filter(context)
    if not is_chat_busy(chat_id):
        await cleanup_ephemeral_msg(context, chat_id)

    settings = get_user_settings(user.id)
    mode = settings["mode"]
    priority = " > ".join(settings["priority"][:4])

    text = (
        "<blockquote>🤖 <b>DropMMS Bot</b>\n"
        "<i>Send a /topic/ or /forum/ URL, or browse below.</i>\n\n"
        f"⚙️ Mode: <code>{mode}</code> • Priority: <code>{priority}</code></blockquote>"
    )
    sent = await message.reply_text(
        text,
        parse_mode=ParseMode.HTML,
        reply_markup=build_start_menu_keyboard(),
    )
    if not is_chat_busy(chat_id):
        track_ephemeral_msg(context, chat_id, getattr(sent, "message_id", None))


# ===============================================================
# /mode COMMAND
# ===============================================================
async def cmd_mode(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return

    args = context.args or []
    if not args:
        settings = get_user_settings(user.id)
        await message.reply_text(
            f"<blockquote>⚙️ <b>Mode:</b> <code>{settings['mode']}</code>\n"
            "Use: <code>/mode poster</code> or <code>/mode direct</code></blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    mode = args[0].lower().strip()
    if mode not in ("poster", "direct"):
        await message.reply_text(
            "<blockquote>❌ Invalid mode. Use <code>poster</code> or <code>direct</code>.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    set_user_mode(user.id, mode)
    if mode == "direct":
        await message.reply_text(
            "<blockquote>✅ Mode set to <b>direct</b>.\n"
            "<i>Note: Direct video is not yet enabled; poster fallback applies.</i></blockquote>",
            parse_mode=ParseMode.HTML,
        )
    else:
        await message.reply_text(
            "<blockquote>✅ Mode set to <b>poster</b>.</blockquote>",
            parse_mode=ParseMode.HTML,
        )


# ===============================================================
# /priority COMMAND
# ===============================================================
async def cmd_priority(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return

    args = context.args or []
    valid_providers = set(DEFAULT_PRIORITY)

    if not args:
        settings = get_user_settings(user.id)
        priority = " > ".join(settings["priority"])
        await message.reply_text(
            f"<blockquote>⚙️ <b>Priority:</b>\n<code>{priority}</code>\n\n"
            "Use: <code>/priority streamtape doodstream vidara</code></blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    new_priority = []
    for raw_p in args:
        p = raw_p.lower().strip()
        if p not in valid_providers:
            await message.reply_text(
                f"<blockquote>❌ Invalid provider: <code>{html.escape(p)}</code>\n"
                f"Valid: <code>{', '.join(DEFAULT_PRIORITY)}</code></blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return
        if p not in new_priority:
            new_priority.append(p)

    for p in DEFAULT_PRIORITY:
        if p not in new_priority:
            new_priority.append(p)

    set_user_priority(user.id, new_priority)
    await message.reply_text(
        f"<blockquote>✅ <b>Priority updated:</b>\n<code>{' > '.join(new_priority)}</code></blockquote>",
        parse_mode=ParseMode.HTML,
    )


# ===============================================================
# /status COMMAND
# ===============================================================
async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return

    settings = get_user_settings(user.id)
    mode = settings["mode"]
    priority = " > ".join(settings["priority"])

    job_queue = context.application.job_queue
    if job_queue is None:
        polling_status = "UNAVAILABLE"
    else:
        polling_jobs = job_queue.get_jobs_by_name("polling")
        polling_status = "ON" if polling_jobs else "OFF"

    lines = [
        "⚙️ <b>Settings</b>",
        f"• Mode: <code>{mode}</code>",
        f"• Priority: <code>{priority}</code>",
        f"• Polling: <code>{polling_status}</code>",
    ]
    if is_admin(user.id):
        target = resolve_polling_chat_id()
        lines.append(f"• Target: <code>{target or 'Not set'}</code>")

    await message.reply_text(
        "<blockquote>" + "\n".join(lines) + "</blockquote>",
        parse_mode=ParseMode.HTML,
    )


# ===============================================================
# /stop & /cancel COMMAND
# ===============================================================
async def cmd_stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if not message:
        return

    chat_id = message.chat_id
    clear_awaiting_filter(context)
    was_active = request_stop(chat_id)

    if was_active:
        await message.reply_text(
            "<blockquote>🛑 <b>Stopping active scrape...</b></blockquote>",
            parse_mode=ParseMode.HTML,
        )
    else:
        await cleanup_ephemeral_msg(context, chat_id)
        await message.reply_text(
            "<blockquote>ℹ️ No active scrape.</blockquote>",
            parse_mode=ParseMode.HTML,
        )


# ===============================================================
# /polling COMMAND (Admin-only)
# ===============================================================
async def cmd_polling(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return

    if not is_admin(user.id):
        await message.reply_text(
            "<blockquote>⛔ Admin-only command.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    job_queue = context.application.job_queue
    if job_queue is None:
        await message.reply_text(
            "<blockquote>❌ JobQueue unavailable. Install <code>python-telegram-bot[job-queue]</code>.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    args = context.args or []
    if not args:
        jobs = job_queue.get_jobs_by_name("polling")
        status = "ON" if jobs else "OFF"
        target = resolve_polling_chat_id()
        await message.reply_text(
            f"<blockquote>📡 <b>Polling:</b> <b>{status}</b>\n"
            f"Target: <code>{target or 'Not set'}</code>\n"
            "Use: <code>/polling on</code>, <code>/polling on here</code>, or <code>/polling off</code></blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    action = args[0].lower().strip()

    if action == "on":
        use_here = len(args) > 1 and args[1].lower().strip() == "here"
        if use_here:
            target_chat_id = str(message.chat_id)
        else:
            saved_target = get_polling_state().get("chat_id")
            target_chat_id = saved_target or POLL_TARGET_CHAT_ID or str(message.chat_id)

        set_polling_state(True, chat_id=target_chat_id)

        existing = job_queue.get_jobs_by_name("polling")
        if existing:
            await message.reply_text(
                f"<blockquote>✅ Polling already <b>ON</b> → <code>{html.escape(str(target_chat_id))}</code></blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return

        job_queue.run_repeating(
            poll_new_posts,
            interval=POLL_INTERVAL_SECONDS,
            first=10,
            name="polling",
        )
        await message.reply_text(
            f"<blockquote>✅ Polling <b>ON</b> • Every {POLL_INTERVAL_SECONDS // 60}m → "
            f"<code>{html.escape(str(target_chat_id))}</code></blockquote>",
            parse_mode=ParseMode.HTML,
        )

    elif action == "off":
        set_polling_state(False)
        jobs = job_queue.get_jobs_by_name("polling")
        if not jobs:
            await message.reply_text(
                "<blockquote>ℹ️ Polling is already <b>OFF</b>.</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            return
        for job in jobs:
            job.schedule_removal()
        await message.reply_text(
            "<blockquote>✅ Polling <b>OFF</b>.</blockquote>",
            parse_mode=ParseMode.HTML,
        )

    else:
        await message.reply_text(
            "<blockquote>❌ Use: <code>/polling on</code>, <code>/polling on here</code>, or <code>/polling off</code></blockquote>",
            parse_mode=ParseMode.HTML,
        )


# ===============================================================
# MESSAGE HANDLER (URL or hybrid chat filter input)
# ===============================================================
async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if not message or not user or not message.text:
        return

    raw_text = message.text.strip()
    url = _extract_first_url(raw_text)

    # 1. Non-URL input: check active filter prompt first
    if not url:
        if await try_handle_filter_text(update, context):
            return
        await message.reply_text(
            "<blockquote>❌ Send a valid URL or use <code>/forums</code>.</blockquote>",
            parse_mode=ParseMode.HTML,
            reply_markup=build_start_menu_keyboard(),
        )
        return

    # URL received -> clear any stale filter prompt state
    clear_awaiting_filter(context)

    if not is_valid_dropmms_url(url):
        domains_str = ", ".join(SITE_DOMAINS[:4]) + ", ..."
        await message.reply_text(
            f"<blockquote>❌ Unsupported domain. Supported: <code>{html.escape(domains_str)}</code></blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    chat_id = message.chat_id
    settings = get_user_settings(user.id)
    mode = settings["mode"]
    priority = settings["priority"]
    reply_to = (
        message.message_id
        if update.effective_chat and update.effective_chat.type != ChatType.PRIVATE
        else None
    )

    # ============ Case 1: Post link (/topic/) ============
    if is_topic_url(url):
        if not is_chat_busy(chat_id):
            await cleanup_ephemeral_msg(context, chat_id)
        status_msg = await message.reply_text(
            "<blockquote>⏳ Extracting links...</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        try:
            details = await asyncio.to_thread(get_post_details, url, priority=priority)
            await send_formatted_post(
                context.bot,
                chat_id,
                details,
                mode=mode,
                reply_to_message_id=reply_to,
            )
            # Ephemeral progress cleanup: delete status message after post card delivery
            await delete_message_safe(status_msg)
        except Exception as e:
            logger.exception(f"Post scrape failed: {e}")
            try:
                await status_msg.edit_text(
                    f"<blockquote>❌ Error: <code>{html.escape(str(e)[:400])}</code></blockquote>",
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                pass

    # ============ Case 2: Forum page link (/forum/) ============
    elif is_forum_url(url):
        await show_filter_menu_for_url(update, context, url)

    else:
        await message.reply_text(
            "<blockquote>❌ Send a <code>/topic/</code> or <code>/forum/</code> URL, or use <code>/forums</code>.</blockquote>",
            parse_mode=ParseMode.HTML,
        )


# ===============================================================
# ERROR HANDLER, HEALTH SERVER & STARTUP HOOK
# ===============================================================
async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    err = context.error
    if isinstance(err, Conflict):
        logger.warning("⚠️ Another bot instance was running; this instance has taken over polling.")
        return
    if isinstance(err, BadRequest):
        msg = str(err)
        if "Message is not modified" in msg or "Query is too old" in msg:
            logger.debug(f"Ignored harmless BadRequest: {msg}")
            return
    if isinstance(err, (TimedOut, NetworkError)) and update is None:
        logger.warning(f"⚠️ Transient Telegram network/polling glitch: {err}")
        return
    logger.error(f"Update {update} caused error: {err}", exc_info=err)


def start_health_server():
    """Start HTTP 200 health server when PORT env var is set (Render / Cloud Run)."""
    port_str = os.getenv("PORT", "").strip()
    if not port_str:
        return None
    try:
        port = int(port_str)
    except ValueError:
        logger.warning(f"Invalid PORT value {port_str!r}; skipping health server.")
        return None

    class _HealthHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(b"OK")

        def do_HEAD(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()

        def log_message(self, format, *args):
            return

    server = ThreadingHTTPServer(("0.0.0.0", port), _HealthHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logger.info(f"🌐 Health-check server listening on 0.0.0.0:{port}")
    return server


async def post_init(app: Application) -> None:
    """Register commands, run first-run setup, and resume saved polling state."""
    try:
        await app.bot.set_my_commands([
            BotCommand("start", "Welcome & quick menu"),
            BotCommand("forums", "Browse video forums & filters"),
            BotCommand("mode", "Set output mode (poster/direct)"),
            BotCommand("priority", "Set provider priority"),
            BotCommand("status", "View settings & polling status"),
            BotCommand("stop", "Stop active scraping"),
            BotCommand("polling", "Toggle auto polling (Admin)"),
        ])
    except Exception as e:
        logger.warning(f"Could not register bot commands: {e}")

    if not has_sent_posts_file():
        try:
            await asyncio.to_thread(mark_existing_posts_as_sent, 20)
        except Exception as e:
            logger.warning(f"Could not mark existing posts: {e}")

    polling_state = get_polling_state()
    if polling_state.get("enabled") and app.job_queue is not None:
        if not app.job_queue.get_jobs_by_name("polling"):
            app.job_queue.run_repeating(
                poll_new_posts,
                interval=POLL_INTERVAL_SECONDS,
                first=15,
                name="polling",
            )
            logger.info("Polling auto-resumed from saved state.")


# ===============================================================
# MAIN
# ===============================================================
def main():
    if not BOT_TOKEN or BOT_TOKEN == "YAHAN_APNA_TOKEN_DAALEIN":
        logger.error("BOT_TOKEN missing in .env or config.py.")
        sys.exit(1)

    logger.info("Starting bot...")

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .connect_timeout(15.0)
        .read_timeout(30.0)
        .write_timeout(30.0)
        .pool_timeout(15.0)
        .concurrent_updates(True)
        .post_init(post_init)
        .build()
    )

    # Commands
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler(["forums", "scrape"], cmd_forums))
    app.add_handler(CommandHandler("mode", cmd_mode))
    app.add_handler(CommandHandler("priority", cmd_priority))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler(["stop", "cancel"], cmd_stop))
    app.add_handler(CommandHandler("polling", cmd_polling))

    # Inline button callbacks
    app.add_handler(CallbackQueryHandler(handle_forum_callback))

    # Message handler (ignore edited messages)
    app.add_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND & ~filters.UpdateType.EDITED_MESSAGE,
            handle_message,
        )
    )

    # Error handler
    app.add_error_handler(error_handler)

    start_health_server()
    logger.info("Bot ready. Polling...")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
