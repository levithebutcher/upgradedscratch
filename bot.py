# bot.py
# ---------------------------------------------------------------
# Main entry point.
# Commands: /start, /forums, /mode, /priority, /status, /stop, /polling
# Message handler: URL ya hybrid filter input handle karta hai
# JobQueue: polling setup + restart persistence
# ---------------------------------------------------------------

import asyncio
import html
import logging
import os
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from telegram import BotCommand, Update
from telegram.constants import ChatType, ParseMode
from telegram.error import BadRequest, Conflict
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
    request_stop,
)

# ===============================================================
# LOGGING SETUP
# ===============================================================
logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=getattr(logging, LOG_LEVEL, logging.INFO),
)
logger = logging.getLogger(__name__)

_URL_IN_TEXT_RE = re.compile(r"https?://[^\s<>\"']+", re.I)


def _extract_first_url(text: str) -> str | None:
    """Message text se pehla HTTP/HTTPS URL nikaalein."""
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

    clear_awaiting_filter(context)
    settings = get_user_settings(user.id)
    mode = settings["mode"]
    priority = " > ".join(settings["priority"][:4])

    text = (
        "👋 <b>Welcome!</b>\n\n"
        "Main <b>dropmms</b> aur uske mirror sites se streaming links nikaal kar deta hoon.\n\n"
        "📌 <b>Kaise use karein:</b>\n"
        "• <code>/forums</code> dabakar usable video forums list se choose karein\n"
        "• Ya seedha koi post (<code>/topic/</code>) ya forum (<code>/forum/</code>) link bhejein\n\n"
        f"⚙️ <b>Aapki settings:</b>\n"
        f"• Mode: <code>{mode}</code>\n"
        f"• Top Priority: <code>{priority}</code>\n\n"
        "🔧 <b>Commands:</b>\n"
        "/forums — usable video forums list & time/date filters\n"
        "/mode poster — thumbnail + title + link\n"
        "/mode direct — sirf streaming link\n"
        "/priority streamtape doodstream vidara — priority set karein\n"
        "/status — current settings dekhein\n"
        "/stop — active scraping rokein\n"
        "/polling on — auto polling on karein (Admin)\n"
        "/polling off — auto polling off karein (Admin)"
    )
    await message.reply_text(
        text,
        parse_mode=ParseMode.HTML,
        reply_markup=build_start_menu_keyboard(),
    )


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
            f"Current mode: <code>{settings['mode']}</code>\n\n"
            "Use: <code>/mode poster</code> ya <code>/mode direct</code>",
            parse_mode=ParseMode.HTML,
        )
        return

    mode = args[0].lower().strip()
    if mode not in ("poster", "direct"):
        await message.reply_text(
            "❌ Invalid mode. Sirf <code>poster</code> ya <code>direct</code> use karein.",
            parse_mode=ParseMode.HTML,
        )
        return

    set_user_mode(user.id, mode)
    if mode == "direct":
        await message.reply_text(
            "✅ Mode set to <b>direct</b>.\n\n"
            "⚠️ Note: Direct video mode abhi implement nahi hua. "
            "Abhi poster jaisa hi kaam karega (streaming link text ke roop mein).",
            parse_mode=ParseMode.HTML,
        )
    else:
        await message.reply_text(
            "✅ Mode set to <b>poster</b>.",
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
            f"Current priority:\n<code>{priority}</code>\n\n"
            "Use: <code>/priority streamtape doodstream vidara lplaygo</code>\n"
            "(Jo pehle likhenge, woh sabse pehle try hoga)",
            parse_mode=ParseMode.HTML,
        )
        return

    new_priority = []
    for raw_p in args:
        p = raw_p.lower().strip()
        if p not in valid_providers:
            await message.reply_text(
                f"❌ Invalid provider: <code>{html.escape(p)}</code>\n\n"
                f"Valid providers: <code>{', '.join(DEFAULT_PRIORITY)}</code>",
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
        f"✅ Priority set:\n<code>{' > '.join(new_priority)}</code>",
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
        polling_status = "UNAVAILABLE (install python-telegram-bot[job-queue])"
    else:
        polling_jobs = job_queue.get_jobs_by_name("polling")
        polling_status = "ON" if polling_jobs else "OFF"

    lines = [
        "⚙️ <b>Current Settings</b>",
        "",
        f"• Mode: <code>{mode}</code>",
        f"• Priority: <code>{priority}</code>",
        f"• Polling: <code>{polling_status}</code>",
    ]
    if is_admin(user.id):
        target = resolve_polling_chat_id()
        lines.append(f"• Polling Target: <code>{target or 'Not set'}</code>")

    await message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)


# ===============================================================
# /stop & /cancel COMMAND
# ===============================================================
async def cmd_stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if not message:
        return

    clear_awaiting_filter(context)
    was_active = request_stop(message.chat_id)

    if was_active:
        await message.reply_text(
            "🛑 <b>Scraping stopped.</b>\n\nActive extraction rok di gayi hai.",
            parse_mode=ParseMode.HTML,
        )
    else:
        await message.reply_text("ℹ️ Abhi koi active scraping nahi chal rahi.")


# ===============================================================
# /polling COMMAND (Admin-only)
# ===============================================================
async def cmd_polling(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return

    if not is_admin(user.id):
        await message.reply_text("⛔ Yeh command sirf bot admins ke liye hai.")
        return

    job_queue = context.application.job_queue
    if job_queue is None:
        await message.reply_text(
            "❌ JobQueue available nahi hai. "
            "<code>pip install \"python-telegram-bot[job-queue]\"</code> run karein.",
            parse_mode=ParseMode.HTML,
        )
        return

    args = context.args or []
    if not args:
        jobs = job_queue.get_jobs_by_name("polling")
        status = "ON" if jobs else "OFF"
        target = resolve_polling_chat_id()
        await message.reply_text(
            f"Polling is currently <b>{status}</b>.\n"
            f"Target chat: <code>{target or 'Not set'}</code>\n\n"
            "Use: <code>/polling on</code>, <code>/polling on here</code>, ya <code>/polling off</code>",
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
                f"✅ Polling already ON hai (Target: <code>{html.escape(str(target_chat_id))}</code>).",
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
            f"✅ Polling ON (Target: <code>{html.escape(str(target_chat_id))}</code>).\n"
            f"Har {POLL_INTERVAL_SECONDS // 60} minute mein naye posts check honge.",
            parse_mode=ParseMode.HTML,
        )

    elif action == "off":
        set_polling_state(False)
        jobs = job_queue.get_jobs_by_name("polling")
        if not jobs:
            await message.reply_text("Polling already OFF hai.")
            return
        for job in jobs:
            job.schedule_removal()
        await message.reply_text("✅ Polling OFF.")

    else:
        await message.reply_text(
            "❌ Use: <code>/polling on</code>, <code>/polling on here</code>, ya <code>/polling off</code>",
            parse_mode=ParseMode.HTML,
        )


# ===============================================================
# MESSAGE HANDLER (URL ya hybrid chat filter input)
# ===============================================================
async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if not message or not user or not message.text:
        return

    raw_text = message.text.strip()
    url = _extract_first_url(raw_text)

    # 1. Agar URL nahi hai, toh dekhein ki user filter prompt ka jawab de raha hai ya nahi
    if not url:
        if await try_handle_filter_text(update, context):
            return
        await message.reply_text(
            "❌ Kripya ek valid URL bhejein ya <code>/forums</code> use karein.",
            parse_mode=ParseMode.HTML,
            reply_markup=build_start_menu_keyboard(),
        )
        return

    # URL mila hai -> koi purana filter wait state ho toh clear karein
    clear_awaiting_filter(context)

    if not is_valid_dropmms_url(url):
        domains_str = ", ".join(SITE_DOMAINS[:4]) + ", ..."
        await message.reply_text(
            f"❌ Abhi sirf <b>dropmms</b> aur uske mirror domains ({html.escape(domains_str)}) support hain.",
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
        status_msg = await message.reply_text("🔍 Post se streaming links nikaal raha hoon...")
        try:
            details = await asyncio.to_thread(get_post_details, url, priority=priority)
            await send_formatted_post(
                context.bot,
                chat_id,
                details,
                mode=mode,
                reply_to_message_id=reply_to,
            )
            try:
                await status_msg.delete()
            except Exception:
                pass
        except Exception as e:
            logger.exception(f"Post scrape failed: {e}")
            await status_msg.edit_text(f"❌ Error: {str(e)[:500]}")

    # ============ Case 2: Forum page link (/forum/) ============
    elif is_forum_url(url):
        await show_filter_menu_for_url(update, context, url)

    else:
        await message.reply_text(
            "❌ Yeh link samajh nahi aaya. Kripya <code>/topic/...</code> ya <code>/forum/...</code> ka link bhejein (ya <code>/forums</code> chalayein).",
            parse_mode=ParseMode.HTML,
        )


# ===============================================================
# ERROR HANDLER, HEALTH SERVER & STARTUP HOOK
# ===============================================================
async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    if isinstance(context.error, Conflict):
        logger.warning("⚠️ Another bot instance was running; this instance has taken over polling.")
        return
    if isinstance(context.error, BadRequest) and "Message is not modified" in str(context.error):
        return
    logger.error(f"Update {update} caused error: {context.error}", exc_info=context.error)


def start_health_server():
    """Agar PORT env var set ho (jaise Render/Cloud Run par), toh HTTP 200 health server start karein."""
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
    """Startup setup: commands register karein, first-run mark karein, aur saved polling resume karein."""
    try:
        await app.bot.set_my_commands([
            BotCommand("start", "Bot welcome & help"),
            BotCommand("forums", "Usable video forums list & filters"),
            BotCommand("mode", "Output mode set karein (poster/direct)"),
            BotCommand("priority", "Streaming provider priority set karein"),
            BotCommand("status", "Current settings aur polling status dekhein"),
            BotCommand("stop", "Active scraping rokein"),
            BotCommand("polling", "Auto polling on/off karein (Admin)"),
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
        logger.error("BOT_TOKEN set nahi hai! .env ya config.py mein daalein.")
        sys.exit(1)

    logger.info("Bot start ho raha hai...")

    app = (
        Application.builder()
        .token(BOT_TOKEN)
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

    # Message handler (edited messages ignore karein)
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
