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
    ALL_SITE_DOMAINS,
    BOT_TOKEN,
    DATA_DIR,
    ENV_POLL_TARGET_CHAT_ID,
    POLL_INTERVAL_SECONDS,
    LOG_LEVEL,
    is_admin,
)
from dropmms_scraper import (
    is_forum_url,
    is_topic_url,
)
from erome_adapter import get_erome_post_details, is_erome_album_url, is_erome_profile_url
from erome_handlers import (
    clear_awaiting_erome,
    cmd_erome,
    handle_erome_album_direct,
    handle_erome_album_urls_batch,
    handle_erome_callback,
    handle_erome_profile_url,
    request_stop_erome_jobs,
    send_erome_resume_prompts,
    try_handle_erome_text,
)
from torrent_leecher import (
    cmd_leech,
    handle_leech_callback,
    handle_torrent_document,
    try_handle_leech_text,
)
from scraper_common import has_post_actionable_content
from site_router import (
    detect_site_key,
    get_post_details_for_site,
    is_valid_any_site_url,
)
from videmms_scraper import is_videmms_topic_url
from mmstown_scraper import is_mmstown_forum_url, is_mmstown_topic_url
from mmsbee_scraper import is_mmsbee_category_url, is_mmsbee_post_url
from next_direct_scraper import is_next_post_url
from wp_stream_scraper import is_wp_stream_category_url, is_wp_stream_post_url
from storage import (
    get_user_settings,
    has_sent_posts_file,
    get_polling_state,
    list_manual_jobs,
    run_camrip_watchlist_reset_once,
    sync_env_polling_target,
)
from keyboards import build_resume_job_keyboard
from polling import (
    poll_new_posts,
    mark_existing_posts_as_sent,
    send_formatted_post,
)
from settings_handlers import (
    clear_awaiting_poll_target,
    cmd_settings,
    cmd_status,
    cmd_mode,
    cmd_priority,
    cmd_polling,
    handle_settings_callback,
    try_handle_poll_target_input,
)
from forum_handlers import (
    cmd_forums,
    handle_forum_callback,
    show_filter_menu_for_url,
    try_handle_filter_text,
    clear_awaiting_filter,
    cleanup_ephemeral_msg,
    delete_message_safe,
    end_scrape,
    is_chat_busy,
    is_scrape_cancelled,
    request_stop,
    start_scrape,
)
from keyboards import build_stop_keyboard
from search_handlers import (
    clear_awaiting_search,
    cmd_search,
    handle_search_callback,
    try_handle_search_text,
)
from extra_sites_test import cmd_testsite, handle_testsite_callback
from watchlist_adapters import detect_watchlist_site_key
from watchlist_handlers import (
    cmd_watch,
    handle_direct_watchlist_url,
    handle_watchlist_callback,
    send_watchlist_resume_prompts,
    try_handle_watchlist_input,
)
from media_engine.aria2_manager import aria2_manager
from media_engine.mtproto_uploader import close_mtproto_client
from media_engine.staging import clean_stale_direct_jobs
from transfer_coordinator import (
    acquire_manual_direct_slot,
    finish_manual_status,
    is_direct_busy,
    is_polling_pending,
    make_direct_stage_callback,
    request_stop_polling_jobs,
    start_manual_status,
    update_manual_status,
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
    clear_awaiting_search(context)
    clear_awaiting_poll_target(context)
    if not is_chat_busy(chat_id):
        await cleanup_ephemeral_msg(context, chat_id)

    text = (
        "<blockquote>🔪 <b>ButcherScraper</b>\n"
        "<i>Send a /topic/ or /forum/ link, use /forums to browse, or /search to find posts.</i></blockquote>"
    )
    await message.reply_text(text, parse_mode=ParseMode.HTML)


# ===============================================================
# /stop & /cancel COMMAND
# ===============================================================
async def cmd_stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if not message:
        return

    chat_id = message.chat_id
    clear_awaiting_filter(context)
    clear_awaiting_search(context)
    clear_awaiting_poll_target(context)
    uid = getattr(update.effective_user, "id", None)
    args = getattr(context, "args", None) or []
    sub = args[0].strip().lower() if args else ""

    if sub in ("poll", "polling"):
        poll_stopped = request_stop_polling_jobs(chat_id, is_admin_caller=is_admin(uid))
        await message.reply_text(
            "<blockquote>🛑 <b>Stopping active polling job...</b></blockquote>"
            if poll_stopped
            else "<blockquote>ℹ️ No active polling job.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    manual_stopped = request_stop(chat_id)
    erome_stopped = request_stop_erome_jobs(chat_id)
    if manual_stopped or erome_stopped:
        txt = (
            "<blockquote>🛑 <b>Stopping active manual scrape...</b>\n"
            "<i>Auto-polling stays active (use <code>/stop poll</code> to stop it).</i></blockquote>"
            if is_polling_pending()
            else "<blockquote>🛑 <b>Stopping active scrape...</b></blockquote>"
        )
        await message.reply_text(txt, parse_mode=ParseMode.HTML)
        return

    target_poll_stopped = request_stop_polling_jobs(chat_id, is_admin_caller=False)
    if target_poll_stopped:
        await message.reply_text(
            "<blockquote>🛑 <b>Stopping active polling job...</b></blockquote>",
            parse_mode=ParseMode.HTML,
        )
    elif is_admin(uid) and is_polling_pending():
        await cleanup_ephemeral_msg(context, chat_id)
        await message.reply_text(
            "<blockquote>ℹ️ No active manual scrape.\n"
            "<i>Polling is active in the target chat — use <code>/stop poll</code> or its Stop button to stop it.</i></blockquote>",
            parse_mode=ParseMode.HTML,
        )
    else:
        await cleanup_ephemeral_msg(context, chat_id)
        await message.reply_text(
            "<blockquote>ℹ️ No active scrape.</blockquote>",
            parse_mode=ParseMode.HTML,
        )


# ===============================================================
# MESSAGE HANDLER (URL or hybrid chat filter input)
# ===============================================================
async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return

    # 0. Forwarded channel/group or ID input for polling target setup
    if await try_handle_poll_target_input(update, context):
        return

    # 0b. Active /watch prompt (model search, video keyword search, or URL)
    if await try_handle_watchlist_input(update, context):
        return

    # 0c. Active /erome prompt (add profile URL or custom Latest N count)
    if await try_handle_erome_text(update, context):
        return

    # 0d. Testing-phase torrent / magnet leecher
    if await try_handle_leech_text(update, context):
        return

    if not message.text:
        return

    raw_text = message.text.strip()
    url = _extract_first_url(raw_text)

    # 1. Non-URL input: check active forum filter or /search prompt first
    if not url:
        if await try_handle_filter_text(update, context):
            return
        if await try_handle_search_text(update, context):
            return
        await message.reply_text(
            "<blockquote>❌ Send a valid URL, use <code>/forums</code>, or <code>/search</code>.</blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    # URL received -> clear any stale filter / search / target / erome prompt state
    clear_awaiting_filter(context)
    clear_awaiting_search(context)
    clear_awaiting_poll_target(context)
    clear_awaiting_erome(context)

    if is_erome_profile_url(url):
        await handle_erome_profile_url(update, context, url)
        return

    all_urls = re.findall(r"https?://[^\s<>\"']+", raw_text)
    erome_batch_urls = [u for u in all_urls if is_erome_album_url(u)]
    if len(erome_batch_urls) > 1 and len(erome_batch_urls) == len(all_urls):
        settings = get_user_settings(user.id)
        prio = list(settings["priority"])
        if "erome" not in prio:
            prio.append("erome")
        reply_to = (
            message.message_id
            if update.effective_chat and update.effective_chat.type != ChatType.PRIVATE
            else None
        )
        if settings["mode"] == "direct":
            await handle_erome_album_urls_batch(
                update, context, erome_batch_urls, priority=prio, reply_to=reply_to
            )
            return

    watchlist_sk = detect_watchlist_site_key(url)
    if watchlist_sk:
        await handle_direct_watchlist_url(update, context, url, watchlist_sk)
        return

    is_erome_post = is_erome_album_url(url)
    if not is_erome_post and not is_valid_any_site_url(url):
        domains_str = ", ".join(ALL_SITE_DOMAINS[:4]) + ", ..."
        await message.reply_text(
            f"<blockquote>❌ Unsupported domain. Supported: <code>{html.escape(domains_str)}</code></blockquote>",
            parse_mode=ParseMode.HTML,
        )
        return

    chat_id = message.chat_id
    settings = get_user_settings(user.id)
    mode = settings["mode"]
    priority = list(settings["priority"])
    if is_erome_post and "erome" not in priority:
        priority.append("erome")
    reply_to = (
        message.message_id
        if update.effective_chat and update.effective_chat.type != ChatType.PRIVATE
        else None
    )

    is_any_topic = (
        is_erome_post
        or is_topic_url(url)
        or is_videmms_topic_url(url)
        or is_mmstown_topic_url(url)
        or is_mmsbee_post_url(url)
        or is_next_post_url(url)
        or is_wp_stream_post_url(url)
    )
    _fetch_single_post = get_erome_post_details if is_erome_post else get_post_details_for_site
    is_any_forum = (
        is_forum_url(url)
        or is_mmstown_forum_url(url)
        or is_mmsbee_category_url(url)
        or is_wp_stream_category_url(url)
        or (detect_site_key(url) == "videmms" and "/forum/" in url.lower() and not is_any_topic)
    )

    # ============ Case 1: Post link (/topic/) ============
    if is_any_topic:
        if mode == "direct":
            if is_erome_post:
                await handle_erome_album_direct(
                    update, context, url, priority=priority, reply_to=reply_to
                )
                return
            if is_chat_busy(chat_id):
                await message.reply_text(
                    "<blockquote>⚠️ Scrape already running in this chat. Use /stop first.</blockquote>",
                    parse_mode=ParseMode.HTML,
                )
                return

            from media_engine.direct_runner import run_direct_job

            await cleanup_ephemeral_msg(context, chat_id)
            init_txt = (
                "<blockquote>⌛ Active polling upload finishing first — queued next...</blockquote>"
                if (is_direct_busy() or is_polling_pending())
                else "<blockquote>⏳ Extracting priority links on server...</blockquote>"
            )
            start_scrape(chat_id)
            start_manual_status(
                chat_id,
                source=url,
                filter_label="Single Post",
                mode="direct",
                total_posts=1,
                stage="Queued (polling finishing)" if (is_direct_busy() or is_polling_pending()) else "Extracting links",
            )
            status_msg = None
            cancel_fn = lambda cid=chat_id: is_scrape_cancelled(cid)
            topic_outcome = {"outcome": "done", "done_ok": 0, "skipped": 0, "videos_uploaded": 0, "error": ""}
            on_topic_stage = make_direct_stage_callback(chat_id, kind="manual")

            try:
                status_msg = await message.reply_text(
                    init_txt,
                    parse_mode=ParseMode.HTML,
                    reply_markup=build_stop_keyboard(),
                )
                details = await asyncio.to_thread(_fetch_single_post, url, priority=priority)
                topic_title = details.get("title") or url
                update_manual_status(chat_id, source=topic_title, post_title=topic_title)
                if is_direct_busy() or is_polling_pending():
                    update_manual_status(chat_id, stage="Queued (polling finishing)")
                async with acquire_manual_direct_slot(
                    chat_id, label=topic_title, is_cancelled_fn=cancel_fn
                ):
                    run_res = await run_direct_job(
                        context.bot,
                        chat_id,
                        [details],
                        priority,
                        label=topic_title,
                        status_msg=status_msg,
                        reply_markup=build_stop_keyboard(),
                        cancel_check=cancel_fn,
                        on_status_update=on_topic_stage,
                    )
                topic_outcome["done_ok"] = int(run_res.get("posts_succeeded", 0))
                topic_outcome["skipped"] = int(run_res.get("posts_failed", 0))
                topic_outcome["videos_uploaded"] = int(run_res.get("videos_uploaded", 0))
                await delete_message_safe(status_msg)
                if run_res.get("cancelled") or cancel_fn():
                    topic_outcome["outcome"] = "stopped"
                    await message.reply_text(
                        f"<blockquote>🛑 <b>Stopped</b> • {run_res['videos_uploaded']} video(s) uploaded.</blockquote>",
                        parse_mode=ParseMode.HTML,
                    )
            except asyncio.CancelledError:
                topic_outcome["outcome"] = "stopped"
                await delete_message_safe(status_msg)
                await message.reply_text(
                    "<blockquote>🛑 <b>Stopped</b> • Cancelled while queued.</blockquote>",
                    parse_mode=ParseMode.HTML,
                )
            except Exception as e:
                topic_outcome["outcome"] = "error"
                topic_outcome["error"] = str(e)[:180]
                logger.exception(f"Direct post upload failed: {e}")
                try:
                    await status_msg.edit_text(
                        f"<blockquote>❌ Error: <code>{html.escape(str(e)[:400])}</code></blockquote>",
                        parse_mode=ParseMode.HTML,
                    )
                except Exception:
                    pass
            finally:
                finish_manual_status(
                    chat_id,
                    outcome=topic_outcome["outcome"],
                    done_ok=topic_outcome["done_ok"],
                    skipped=topic_outcome["skipped"],
                    videos_uploaded=topic_outcome["videos_uploaded"],
                    total_posts=1,
                    error=topic_outcome["error"],
                )
                end_scrape(chat_id)
            return

        if not is_chat_busy(chat_id):
            await cleanup_ephemeral_msg(context, chat_id)
        start_manual_status(
            chat_id,
            source=url,
            filter_label="Single Post",
            mode=mode,
            total_posts=1,
            stage="Extracting links",
        )
        status_msg = None
        m1_outcome = {"outcome": "done", "done_ok": 0, "skipped": 0, "error": ""}
        try:
            status_msg = await message.reply_text(
                "<blockquote>⏳ Extracting links...</blockquote>",
                parse_mode=ParseMode.HTML,
            )
            details = await asyncio.to_thread(_fetch_single_post, url, priority=priority)
            if not has_post_actionable_content(details):
                logger.info(f"Ignoring single post without supported links: {url}")
                await delete_message_safe(status_msg)
            else:
                update_manual_status(
                    chat_id,
                    source=details.get("title") or url,
                    post_title=details.get("title") or "",
                    stage="Sending poster",
                    current_post=1,
                )
                await send_formatted_post(
                    context.bot,
                    chat_id,
                    details,
                    mode=mode,
                    reply_to_message_id=reply_to,
                )
                m1_outcome["done_ok"] = 1
                # Ephemeral progress cleanup: delete status message after post card delivery
                await delete_message_safe(status_msg)
        except Exception as e:
            m1_outcome["outcome"] = "error"
            m1_outcome["error"] = str(e)[:180]
            logger.exception(f"Post scrape failed: {e}")
            try:
                await status_msg.edit_text(
                    f"<blockquote>❌ Error: <code>{html.escape(str(e)[:400])}</code></blockquote>",
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                pass
        finally:
            finish_manual_status(
                chat_id,
                outcome=m1_outcome["outcome"],
                done_ok=m1_outcome["done_ok"],
                skipped=m1_outcome["skipped"],
                total_posts=1,
                error=m1_outcome["error"],
            )

    # ============ Case 2: Forum page link (/forum/) ============
    elif is_any_forum:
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
        logger.warning(
            "⚠️ Telegram 409 Conflict: another bot instance or webhook is active on this token. "
            "Stop the duplicate instance to avoid missed updates."
        )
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

    try:
        server = ThreadingHTTPServer(("0.0.0.0", port), _HealthHandler)
    except OSError as e:
        logger.warning(f"Could not bind health-check server on port {port}: {e}")
        return None
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logger.info(f"🌐 Health-check server listening on 0.0.0.0:{port}")
    return server


async def post_init(app: Application) -> None:
    """Register commands, wipe stale temp jobs, run first-run setup, and resume polling."""
    try:
        removed_tmp = clean_stale_direct_jobs()
        if removed_tmp:
            logger.info(f"Cleaned {removed_tmp} stale Mode 2 temp job folder(s).")
    except Exception as e:
        logger.debug(f"Temp startup cleanup note: {e}")

    try:
        await app.bot.set_my_commands([
            BotCommand("start", "Welcome guide"),
            BotCommand("forums", "Browse video forums & filters"),
            BotCommand("search", "Advanced whole-site & multi-forum search"),
            BotCommand("watch", "Model/creator watchlist"),
            BotCommand("erome", "Erome profiles (manual check)"),
            BotCommand("settings", "Mode, priority & polling settings"),
            BotCommand("status", "View settings & polling status"),
            BotCommand("stop", "Stop active scraping"),
        ])
    except Exception as e:
        logger.warning(f"Could not register bot commands: {e}")

    if not has_sent_posts_file():
        try:
            await asyncio.to_thread(mark_existing_posts_as_sent, 20)
        except Exception as e:
            logger.warning(f"Could not mark existing posts: {e}")

    synced_target = sync_env_polling_target(ENV_POLL_TARGET_CHAT_ID)
    if synced_target:
        logger.info(f"Synced polling target from env/Colab: {synced_target}")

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

    for mjob in list_manual_jobs():
        rem_n = len(mjob.get("pending") or [])
        if rem_n <= 0:
            continue
        tot_n = int(mjob.get("total") or rem_n)
        done_n = int(mjob.get("done_count") or max(0, tot_n - rem_n))
        cid_str = str(mjob.get("chat_id") or "")
        if not cid_str:
            continue
        try:
            cid_val = int(cid_str)
        except ValueError:
            cid_val = cid_str
        f_name = html.escape(str((mjob.get("forum") or {}).get("title") or "Forum"))
        f_lbl = html.escape(str((mjob.get("filter_spec") or {}).get("label") or "Manual Scrape"))
        try:
            await app.bot.send_message(
                chat_id=cid_val,
                text=(
                    f"<blockquote>♻️ <b>Interrupted Scrape Found</b>\n"
                    f"📂 <b>{f_name}</b> • <code>{f_lbl}</code>\n"
                    f"📊 Progress: <code>{done_n}/{tot_n}</code> • Remaining: <code>{rem_n}</code></blockquote>"
                ),
                parse_mode=ParseMode.HTML,
                reply_markup=build_resume_job_keyboard(cid_str),
            )
        except Exception as e:
            logger.debug(f"Could not send resume notice to {cid_str}: {e}")

    run_camrip_watchlist_reset_once()
    await send_erome_resume_prompts(app.bot)
    await send_watchlist_resume_prompts(app.bot)


async def post_shutdown(app: Application) -> None:
    """Cleanly stop aria2c daemon and optional MTProto uploader client on shutdown."""
    await aria2_manager.close()
    await close_mtproto_client()


# ===============================================================
# MAIN
# ===============================================================
def main():
    if not BOT_TOKEN or BOT_TOKEN == "YAHAN_APNA_TOKEN_DAALEIN":
        logger.error("BOT_TOKEN missing in .env or config.py.")
        sys.exit(1)

    if sys.platform != "win32":
        try:
            import uvloop
            uvloop.install()
            logger.info("uvloop event loop policy installed.")
        except ImportError:
            pass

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
        .post_shutdown(post_shutdown)
        .build()
    )

    # Commands
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler(["forums", "scrape"], cmd_forums))
    app.add_handler(CommandHandler("search", cmd_search))
    app.add_handler(CommandHandler("settings", cmd_settings))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler(["stop", "cancel"], cmd_stop))
    app.add_handler(CommandHandler("mode", cmd_mode))
    app.add_handler(CommandHandler("priority", cmd_priority))
    app.add_handler(CommandHandler("polling", cmd_polling))
    app.add_handler(CommandHandler("watch", cmd_watch))
    app.add_handler(CommandHandler("erome", cmd_erome))
    app.add_handler(CommandHandler("leech", cmd_leech))
    app.add_handler(CommandHandler("testsite", cmd_testsite))

    # Inline button callbacks (settings, advanced search, testsite sandbox, then forum/filter)
    app.add_handler(CallbackQueryHandler(handle_settings_callback, pattern=r"^stg:"))
    app.add_handler(CallbackQueryHandler(handle_search_callback, pattern=r"^srch:"))
    app.add_handler(CallbackQueryHandler(handle_watchlist_callback, pattern=r"^wl:"))
    app.add_handler(CallbackQueryHandler(handle_erome_callback, pattern=r"^er:"))
    app.add_handler(CallbackQueryHandler(handle_leech_callback, pattern=r"^tl:"))
    app.add_handler(CallbackQueryHandler(handle_testsite_callback, pattern=r"^ts:"))
    app.add_handler(CallbackQueryHandler(handle_forum_callback))

    # Torrent document handler (.torrent files)
    app.add_handler(
        MessageHandler(
            filters.Document.FileExtension("torrent") & ~filters.UpdateType.EDITED_MESSAGE,
            handle_torrent_document,
        )
    )

    # Message handler (text, URLs, or forwarded channel/group messages; ignore edited messages)
    app.add_handler(
        MessageHandler(
            (filters.TEXT | filters.FORWARDED) & ~filters.COMMAND & ~filters.UpdateType.EDITED_MESSAGE,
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
