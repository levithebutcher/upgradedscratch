# bot.py
# ---------------------------------------------------------------
# Main entry point.
# Commands: /start, /mode, /priority, /status, /polling
# Message handler: user link bhejta hai → scrape → reply
# JobQueue: polling setup + restart persistence
# ---------------------------------------------------------------

import asyncio
import html
import logging
import re
import sys

from telegram import BotCommand, Update
from telegram.constants import ChatType, ParseMode
from telegram.ext import (
    Application,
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
    get_post_links_from_forum,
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

    settings = get_user_settings(user.id)
    mode = settings["mode"]
    priority = " > ".join(settings["priority"])

    text = (
        "👋 <b>Welcome!</b>\n\n"
        "Main <b>dropmms</b> aur uske mirror sites se streaming links nikaal kar deta hoon.\n\n"
        "📌 <b>Kaise use karein:</b>\n"
        "• Mujhe koi post ka link bhejein → streaming link milega\n"
        "• Ya forum page ka link bhejein → saare posts ke links milenge\n\n"
        f"⚙️ <b>Aapki settings:</b>\n"
        f"• Mode: <code>{mode}</code>\n"
        f"• Priority: <code>{priority}</code>\n\n"
        "🔧 <b>Commands:</b>\n"
        "/mode poster — thumbnail + title + link\n"
        "/mode direct — sirf streaming link\n"
        "/priority streamtape streamfiles vidara lplaygo — priority set karein\n"
        "/status — current settings dekhein\n"
        "/polling on — auto polling on karein (Admin)\n"
        "/polling off — auto polling off karein (Admin)"
    )
    await message.reply_text(text, parse_mode=ParseMode.HTML)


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
            f"Current priority: <code>{priority}</code>\n\n"
            "Use: <code>/priority streamtape streamfiles vidara lplaygo</code>\n"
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
                f"Valid providers: {', '.join(DEFAULT_PRIORITY)}",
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
        f"✅ Priority set: <code>{' > '.join(new_priority)}</code>",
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
# MESSAGE HANDLER (User link bhejta hai)
# ===============================================================
async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if not message or not user or not message.text:
        return

    url = _extract_first_url(message.text.strip())
    if not url:
        await message.reply_text(
            "❌ Kripya ek valid URL bhejein (http/https se shuru hone wala)."
        )
        return

    if not is_valid_dropmms_url(url):
        domains_str = ", ".join(SITE_DOMAINS[:4]) + ", ..."
        await message.reply_text(
            f"❌ Abhi sirf <b>dropmms</b> aur uske mirror domains ({html.escape(domains_str)}) support hain.",
            parse_mode=ParseMode.HTML,
        )
        return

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
                message.chat_id,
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
            await status_msg.edit_text(f"❌ Error: {e}")

    # ============ Case 2: Forum page link (/forum/) ============
    elif is_forum_url(url):
        status_msg = await message.reply_text("🔍 Forum page se posts dhoondh raha hoon...")
        try:
            posts = await asyncio.to_thread(get_post_links_from_forum, url, limit=5)
            if not posts:
                await status_msg.edit_text("❌ Is page par koi post nahi mila.")
                return

            await status_msg.edit_text(
                f"✅ {len(posts)} posts mile. Har post se streaming links nikaal raha hoon..."
            )

            for i, post in enumerate(posts):
                try:
                    details = await asyncio.to_thread(
                        get_post_details, post["url"], priority=priority
                    )
                    await send_formatted_post(
                        context.bot,
                        message.chat_id,
                        details,
                        mode=mode,
                        reply_to_message_id=reply_to,
                    )
                except Exception as e:
                    logger.error(f"Failed to process {post['url']}: {e}")
                    await message.reply_text(f"❌ Failed: {post['url']}")
                if i < len(posts) - 1:
                    await asyncio.sleep(0.4)
        except Exception as e:
            logger.exception(f"Forum scrape failed: {e}")
            await status_msg.edit_text(f"❌ Error: {e}")

    else:
        await message.reply_text(
            "❌ Yeh link samajh nahi aaya. Kripya <code>/topic/...</code> ya <code>/forum/...</code> ka link bhejein.",
            parse_mode=ParseMode.HTML,
        )


# ===============================================================
# ERROR HANDLER & STARTUP HOOK
# ===============================================================
async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    logger.error(f"Update {update} caused error: {context.error}", exc_info=context.error)


async def post_init(app: Application) -> None:
    """Startup setup: commands register karein, first-run mark karein, aur saved polling resume karein."""
    try:
        await app.bot.set_my_commands([
            BotCommand("start", "Bot welcome & help"),
            BotCommand("mode", "Output mode set karein (poster/direct)"),
            BotCommand("priority", "Streaming provider priority set karein"),
            BotCommand("status", "Current settings aur polling status dekhein"),
            BotCommand("polling", "Auto polling on/off karein (Admin)"),
        ])
    except Exception as e:
        logger.warning(f"Could not register bot commands: {e}")

    # Sirf TRUE first run par (jab sent_posts.json na ho) purane posts mark karein
    if not has_sent_posts_file():
        try:
            await asyncio.to_thread(mark_existing_posts_as_sent, 20)
        except Exception as e:
            logger.warning(f"Could not mark existing posts: {e}")

    # Agar pehle /polling on kiya tha toh restart par auto-resume karein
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

    app = Application.builder().token(BOT_TOKEN).post_init(post_init).build()

    # Commands
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("mode", cmd_mode))
    app.add_handler(CommandHandler("priority", cmd_priority))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("polling", cmd_polling))

    # Message handler (edited messages ignore karein)
    app.add_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND & ~filters.UpdateType.EDITED_MESSAGE,
            handle_message,
        )
    )

    # Error handler
    app.add_error_handler(error_handler)

    logger.info("Bot ready. Polling...")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
