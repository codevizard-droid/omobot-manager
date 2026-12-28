"""Telegram-бот: анонімна публікація фото/відео + заявки на вступ до чату.

Працює через webhook на Render.com (безкоштовний web service).
"""

from __future__ import annotations

import asyncio
import hashlib
import html
import json
import logging
import os
import random
import re
import tempfile
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

from aiohttp import ClientSession, ClientTimeout, web
from dotenv import load_dotenv
from telegram import (
    BotCommand,
    BotCommandScopeChat,
    BotCommandScopeDefault,
    ChatPermissions,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Update,
)
from telegram.constants import ChatMemberStatus, ParseMode
from telegram.error import BadRequest, RetryAfter, TelegramError
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

load_dotenv()

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Конфігурація
# ---------------------------------------------------------------------------

# Головний адміністратор завжди має доступ, навіть якщо env не налаштований.
HARDCODED_ADMIN_IDS = {5178202764}


def _parse_ids(*names: str) -> set[int]:
    result: set[int] = set()
    for name in names:
        raw = os.getenv(name, "")
        for part in raw.replace(";", ",").split(","):
            part = part.strip()
            if part:
                try:
                    result.add(int(part))
                except ValueError:
                    logger.warning("Некоректний ID у змінній %s: %r", name, part)
    return result


ADMIN_IDS = HARDCODED_ADMIN_IDS | _parse_ids(
    "ADMIN_IDS", "OWNER_IDS", "OWNER_ID", "APPROVED_USER_ID"
)

BOT_TOKEN = (os.getenv("BOT_TOKEN") or os.getenv("TG_TOKEN") or "").strip()


def parse_chat_ref(raw: str | None) -> int | str | None:
    """Перетворити ID чату з env/налаштувань у придатне для Bot API значення.

    Підтримуються:
    - числовий ID: -1001234567890 (супергрупа/канал) або -123456789 (група);
    - публічний юзернейм: @channel або channel (перетворюється на @channel).
    """
    if raw is None:
        return None
    value = str(raw).strip().strip('"').strip("'").strip()
    if not value:
        return None
    try:
        return int(value)
    except ValueError:
        pass
    if value.startswith("@"):
        return value
    if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{3,}", value):
        return "@" + value
    return None


def _env_chat_ref() -> int | str | None:
    raw_chat = os.getenv("CHAT_ID", "").strip()
    raw_channel = os.getenv("CHANNEL_ID", "").strip()
    chat_ref = parse_chat_ref(raw_chat)
    channel_ref = parse_chat_ref(raw_channel)
    if raw_chat and chat_ref is None:
        logger.error("CHAT_ID має бути числом або @username, отримано: %r", raw_chat)
    if raw_channel and channel_ref is None:
        logger.error("CHANNEL_ID має бути числом або @username, отримано: %r", raw_channel)
    if chat_ref is not None and channel_ref is not None and chat_ref != channel_ref:
        logger.warning(
            "CHAT_ID (%r) і CHANNEL_ID (%r) відрізняються — використовується CHAT_ID",
            chat_ref,
            channel_ref,
        )
    return chat_ref if chat_ref is not None else channel_ref

# Секрет для перевірки, що запит на /webhook справді від Telegram.
WEBHOOK_SECRET = (
    os.getenv("WEBHOOK_SECRET", "").strip()
    or hashlib.sha256(BOT_TOKEN.encode("utf-8")).hexdigest()[:48]
)

BASE_DIR = Path(__file__).resolve().parent
STATE_FILE = Path(os.getenv("STATE_FILE", str(BASE_DIR / "data" / "state.json")))
# JSON-манифест для серверного переносу повідомлень (copyMessage / copyMessages).
EXPORT_MANIFEST_FILE = Path(
    os.getenv("EXPORT_MANIFEST_FILE", "").strip()
    or str(BASE_DIR / "export_for_bot.json")
)
# Локальний журнал уже перенесених unit_id (дублюється у State/Upstash).
EXPORT_JOURNAL_FILE = Path(
    os.getenv("EXPORT_JOURNAL_FILE", "").strip()
    or str(STATE_FILE.parent / "export_journal.json")
)
MAX_EXPORT_FLOOD_RETRIES = 5
MEDIA_DIR = Path(tempfile.gettempdir()) / "anon_media_bot"
MAX_DOWNLOAD_SIZE = 20 * 1024 * 1024  # ліміт Bot API на getFile
MAX_WELCOME_LENGTH = 3500
INVITE_TTL_HOURS = 24

DEFAULT_WELCOME = (
    "👋 Привет! Чтобы подать заявку на вступление в чат, отправьте в ответ "
    "любое сообщение (например: «Хочу присоединиться»).\n\n"
    "📸 Также сюда можно отправлять фото и видео для публикации в канале — "
    "они появятся там анонимно, от имени бота."
)


# ---------------------------------------------------------------------------
# Стан (налаштування, заявки, медіа)
# ---------------------------------------------------------------------------


class State:
    """Налаштування, заявки та медіа. Локальний JSON + зовнішнє сховище Upstash Redis (REST)."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.welcome_message = (
            os.getenv("WELCOME_MESSAGE", "").strip() or DEFAULT_WELCOME
        )
        self.chat_id: int | str | None = None
        # Заявки на вступ: request_id -> {user_id, username, label, reply_text, admin_text, status}
        self.join_requests: dict[str, dict] = {}
        # Медіа на модерації: "chat_id:message_id" -> {user_id, label, media_type, path, admin_caption, status}
        self.pending_media: dict[str, dict] = {}
        # Скарги на користувачів: complaint_id -> {reporter_id, offender_*, text, status, ...}
        self.complaints: dict[str, dict] = {}
        # Завдання для «Потерпеть»: task_id -> {id, text, level, catalog_message_id, created_at}
        self.tasks: dict[str, dict] = {}
        # Досягнення: ach_id -> {id, name, description, condition_type, threshold, created_at}
        self.achievements: dict[str, dict] = {}
        # Статистика користувачів: str(user_id) -> {...}
        self.user_stats: dict[str, dict] = {}
        # Отримані досягнення: str(user_id) -> {ach_id: {earned_at, source}}
        self.user_achievements: dict[str, dict] = {}
        # Активні сесії «Потерпеть»: user_id -> {...}
        self.patience_sessions: dict[int, dict] = {}
        # Опубліковані історії (для редагування/видалення): story_id -> {...}
        self.published_stories: dict[str, dict] = {}
        # Журнал переносу повідомлень: unit_id -> {status, message_ids, copied_message_ids, ...}
        self.export_journal: dict[str, dict] = {}

        # Upstash Redis REST (безкоштовний тариф, без картки)
        self.upstash_url = os.getenv("UPSTASH_REDIS_REST_URL", "").strip().rstrip("/")
        self.upstash_token = os.getenv("UPSTASH_REDIS_REST_TOKEN", "").strip()
        self.upstash_key = (
            os.getenv("UPSTASH_REDIS_KEY", "").strip() or "anon_bot_state"
        )
        self.remote_enabled = bool(self.upstash_url and self.upstash_token)
        self._remote_lock: asyncio.Lock | None = None
        self._save_tasks: set[asyncio.Task] = set()

        self._load()

    # ----- серіалізація -----

    def _snapshot(self) -> dict:
        return {
            "welcome_message": self.welcome_message,
            "chat_id": self.chat_id,
            "join_requests": self.join_requests,
            "pending_media": self.pending_media,
            "complaints": self.complaints,
            "tasks": self.tasks,
            "achievements": self.achievements,
            "user_stats": self.user_stats,
            "user_achievements": self.user_achievements,
            "patience_sessions": self.patience_sessions,
            "published_stories": self.published_stories,
            "export_journal": self.export_journal,
        }

    def _apply_data(self, data: dict) -> None:
        if not isinstance(data, dict):
            return
        self.welcome_message = (
            os.getenv("WELCOME_MESSAGE", "").strip() or DEFAULT_WELCOME
        )
        welcome = data.get("welcome_message")
        if isinstance(welcome, str) and welcome.strip():
            self.welcome_message = welcome

        self.chat_id = None
        saved_chat = data.get("chat_id")
        if isinstance(saved_chat, int) or (
            isinstance(saved_chat, str) and saved_chat.strip()
        ):
            self.chat_id = saved_chat

        self.join_requests.clear()
        saved_joins = data.get("join_requests")
        if isinstance(saved_joins, dict):
            for rid, request in saved_joins.items():
                if isinstance(rid, str) and isinstance(request, dict):
                    if isinstance(request.get("user_id"), int):
                        if request.get("status") == "processing":
                            request["status"] = "pending"
                        self.join_requests[rid] = request

        self.pending_media.clear()
        saved_media = data.get("pending_media")
        if isinstance(saved_media, dict):
            for key, item in saved_media.items():
                if isinstance(key, str) and isinstance(item, dict):
                    if isinstance(item.get("user_id"), int):
                        if item.get("status") == "processing":
                            item["status"] = "pending"
                        self.pending_media[key] = item

        self.complaints.clear()
        saved_complaints = data.get("complaints")
        if isinstance(saved_complaints, dict):
            for cid, complaint in saved_complaints.items():
                if isinstance(cid, str) and isinstance(complaint, dict):
                    self.complaints[cid] = complaint

        self.tasks.clear()
        saved_tasks = data.get("tasks")
        if isinstance(saved_tasks, dict):
            for tid, task in saved_tasks.items():
                if isinstance(tid, str) and isinstance(task, dict):
                    self.tasks[tid] = task

        self.achievements.clear()
        saved_achievements = data.get("achievements")
        if isinstance(saved_achievements, dict):
            for aid, ach in saved_achievements.items():
                if isinstance(aid, str) and isinstance(ach, dict):
                    self.achievements[aid] = ach

        self.user_stats.clear()
        saved_stats = data.get("user_stats")
        if isinstance(saved_stats, dict):
            for uid, stats in saved_stats.items():
                if isinstance(uid, str) and isinstance(stats, dict):
                    self.user_stats[uid] = stats

        self.user_achievements.clear()
        saved_user_ach = data.get("user_achievements")
        if isinstance(saved_user_ach, dict):
            for uid, earned in saved_user_ach.items():
                if isinstance(uid, str) and isinstance(earned, dict):
                    self.user_achievements[uid] = earned

        self.patience_sessions.clear()
        saved_sessions = data.get("patience_sessions")
        if isinstance(saved_sessions, dict):
            for uid, session in saved_sessions.items():
                try:
                    uid_int = int(uid)
                except (TypeError, ValueError):
                    continue
                if isinstance(session, dict):
                    self.patience_sessions[uid_int] = session

        self.published_stories.clear()
        saved_stories = data.get("published_stories")
        if isinstance(saved_stories, dict):
            for sid, story in saved_stories.items():
                if isinstance(sid, str) and isinstance(story, dict):
                    self.published_stories[sid] = story

        # Журнал переносу об'єднуємо (не очищаємо): статус "copied" незворотний,
        # а локальний файл-журнал може містити свіжіші записи, ніж Redis.
        saved_journal = data.get("export_journal")
        if isinstance(saved_journal, dict):
            for uid, entry in saved_journal.items():
                if not isinstance(uid, str) or not isinstance(entry, dict):
                    continue
                existing = self.export_journal.get(uid)
                if isinstance(existing, dict) and existing.get("status") == "copied":
                    continue
                if entry.get("status") == "copied" or existing is None:
                    self.export_journal[uid] = entry

    def _load(self) -> None:
        try:
            if self.path.exists():
                data = json.loads(self.path.read_text(encoding="utf-8"))
                self._apply_data(data)
        except (OSError, ValueError) as exc:
            logger.warning("Не вдалося прочитати %s: %s", self.path, exc)

    def _write_local(self) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(self._snapshot(), ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            tmp.replace(self.path)
        except (OSError, ValueError, TypeError) as exc:
            logger.error("Не вдалося зберегти %s: %s", self.path, exc)

    # ----- зовнішнє сховище (Upstash Redis REST) -----

    def _remote_headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.upstash_token}",
            "Content-Type": "text/plain; charset=utf-8",
        }

    async def save_remote(self) -> bool:
        """Зберегти поточний стан у Upstash Redis (ключ UPSTASH_REDIS_KEY)."""
        if not self.remote_enabled:
            return False
        if self._remote_lock is None:
            self._remote_lock = asyncio.Lock()
        async with self._remote_lock:
            payload = json.dumps(self._snapshot(), ensure_ascii=False)
            url = f"{self.upstash_url}/set/{quote(self.upstash_key, safe='')}"
            try:
                async with ClientSession(timeout=ClientTimeout(total=8)) as session:
                    async with session.post(
                        url, data=payload.encode("utf-8"), headers=self._remote_headers()
                    ) as resp:
                        body = await resp.json(content_type=None)
                        if resp.status != 200 or (
                            isinstance(body, dict) and body.get("error")
                        ):
                            logger.error(
                                "Upstash: не вдалося зберегти стан (%s): %s",
                                resp.status,
                                body,
                            )
                            return False
                return True
            except Exception as exc:  # noqa: BLE001
                logger.error("Upstash: помилка збереження стану: %s", exc)
                return False

    async def load_remote(self) -> bool:
        """Завантажити стан із Upstash Redis при старті.

        Повертає True, якщо віддалений стан знайдено і застосовано.
        Якщо ключа ще немає — поточний стан одразу зберігається у Redis.
        """
        if not self.remote_enabled:
            logger.info("Upstash не налаштований — використовується локальний state.json")
            return False
        url = f"{self.upstash_url}/get/{quote(self.upstash_key, safe='')}"
        try:
            async with ClientSession(timeout=ClientTimeout(total=8)) as session:
                async with session.get(url, headers=self._remote_headers()) as resp:
                    body = await resp.json(content_type=None)
                    if resp.status != 200 or (
                        isinstance(body, dict) and body.get("error")
                    ):
                        logger.error(
                            "Upstash: не вдалося завантажити стан (%s): %s",
                            resp.status,
                            body,
                        )
                        return False
        except Exception as exc:  # noqa: BLE001
            logger.error("Upstash: помилка завантаження стану: %s", exc)
            return False

        result = body.get("result") if isinstance(body, dict) else None
        if not result:
            logger.info("Upstash: ключ %s порожній — зберігаємо поточний стан", self.upstash_key)
            await self.save_remote()
            return False

        try:
            data = json.loads(result) if isinstance(result, str) else result
            self._apply_data(data)
            rebuild_active_join_index()
            self._write_local()
            logger.info("Стан завантажено з Upstash Redis (ключ %s)", self.upstash_key)
            return True
        except (ValueError, TypeError) as exc:
            logger.error("Upstash: некоректний JSON стану: %s", exc)
            return False

    async def flush_remote(self) -> None:
        """Дочекатися завершення фонових збережень (викликається при зупинці)."""
        if self._save_tasks:
            await asyncio.gather(*list(self._save_tasks), return_exceptions=True)

    # ----- публічні методи зміни стану -----

    def save(self) -> None:
        self._write_local()
        if not self.remote_enabled:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        task = loop.create_task(self.save_remote())
        self._save_tasks.add(task)
        task.add_done_callback(self._save_tasks.discard)

    def set_welcome(self, text: str) -> None:
        self.welcome_message = text
        self.save()

    def set_chat_id(self, chat_id: int | str) -> None:
        self.chat_id = chat_id
        self.save()

state = State(STATE_FILE)
ENV_CHAT_ID = _env_chat_ref()
# Пріоритет: чат, збережений через /settings; інакше — env CHAT_ID/CHANNEL_ID.
CHAT_ID: int | str | None = (
    state.chat_id if state.chat_id is not None else ENV_CHAT_ID
)


def _parse_topic_id(*names: str) -> int | None:
    for name in names:
        raw = os.getenv(name, "").strip().strip('"').strip("'").strip()
        if not raw:
            continue
        try:
            return int(raw)
        except ValueError:
            logger.error("%s має бути числом (ID теми форуму), отримано: %r", name, raw)
    return None


# ID тем (thread) одного форуму/супергрупи, куди публікуються пропозиції.
TOPIC_ID_MEDIA = _parse_topic_id("TOPIC_ID_MEDIA", "MEDIA_TOPIC_ID")
TOPIC_ID_STORIES = _parse_topic_id("TOPIC_ID_STORIES", "STORIES_TOPIC_ID")
# Тема форуму, де лежить каталог завдань (бот сам публікує туди завдання)
TOPIC_ID_TASKS = _parse_topic_id("TOPIC_ID_TASKS", "TASKS_TOPIC_ID")
# Тема форуму, де бот реагує на слово «потерпеть» та +уровень/-уровень
TOPIC_ID_PATIENCE = _parse_topic_id("TOPIC_ID_PATIENCE", "PATIENCE_TOPIC_ID")


def _env_crosspost_channel() -> int | str | None:
    raw = (
        os.getenv("CROSSPOST_CHANNEL_ID", "").strip()
        or os.getenv("CROSSPOST_CHAT_ID", "").strip()
    )
    ref = parse_chat_ref(raw)
    if raw and ref is None:
        logger.error(
            "CROSSPOST_CHANNEL_ID має бути числом або @username, отримано: %r", raw
        )
    return ref


# Канал/група (без тем), куди дублюються всі схвалені публікації
CROSSPOST_CHANNEL_ID: int | str | None = _env_crosspost_channel()

CATEGORY_LABELS = {"media": "Медиа", "story": "Истории"}
FORMAT_LABELS = {"anon": "Анонимно", "signed": "С подписью"}
CONTENT_TYPE_LABELS = {
    "photo": "Фото",
    "video": "Видео",
    "video_note": "Кружок",
    "text": "История (текст)",
}
SIGNATURE_PREFIX = "Автор: "
MAX_SIGNATURE_LENGTH = 64
MAX_STORY_PARTS = 10
MAX_REJECT_REASON_LENGTH = 1000

# Заявки та медіа зберігаються у state.json і відновлюються після перезапуску.
join_requests: dict[str, dict] = state.join_requests
pending_media: dict[str, dict] = state.pending_media
complaints: dict[str, dict] = state.complaints
tasks: dict[str, dict] = state.tasks
achievements: dict[str, dict] = state.achievements
user_stats: dict[str, dict] = state.user_stats
user_achievements: dict[str, dict] = state.user_achievements
patience_sessions: dict[int, dict] = state.patience_sessions
published_stories: dict[str, dict] = state.published_stories
export_journal: dict[str, dict] = state.export_journal
# user_id -> активний request_id (відновлюємо зі збережених заявок)
user_join_request: dict[int, str] = {}


def rebuild_active_join_index() -> None:
    user_join_request.clear()
    for rid, request in join_requests.items():
        if request.get("status") in ("pending", "processing"):
            try:
                user_join_request[int(request["user_id"])] = rid
            except (KeyError, TypeError, ValueError):
                continue


rebuild_active_join_index()
# Користувачі, які натиснули /start і ще не відповіли на вітальне повідомлення
awaiting_join_reply: set[int] = set()
# Адміністратори, які зараз вводять новий текст вітального повідомлення
awaiting_welcome: set[int] = set()
# Адміністратори, які зараз вводять ID/юзернейм чату для публікацій
awaiting_chat: set[int] = set()
# Чернетки пропозицій користувачів: user_id -> {category, format, stage, ...}
user_drafts: dict[int, dict] = {}
# Очікування причини відхилення: admin_id -> дані про заявку/пропозицію
pending_rejections: dict[int, dict] = {}
# Чернетки скарг: user_id -> {stage, offender_id, offender_username, offender_label, text}
complaint_drafts: dict[int, dict] = {}
complaint_in_progress: set[str] = set()
# Адмін-флоу для керування завданнями/досягненнями: admin_id -> {type, step, ...}
admin_flows: dict[int, dict] = {}
# Рівні складності завдань
MIN_TASK_LEVEL = 1
MAX_TASK_LEVEL = 5

# Захист від повторного/паралельного натискання кнопок
join_processed: set[str] = set()
join_in_progress: set[str] = set()
media_processed: set[str] = set()
media_in_progress: set[str] = set()


# ---------------------------------------------------------------------------
# Допоміжні функції
# ---------------------------------------------------------------------------


def is_admin(user_id: int | None) -> bool:
    return user_id is not None and user_id in ADMIN_IDS


def user_label(username: str | None, full_name: str | None) -> str:
    if username:
        return f"@{html.escape(username)}"
    name = html.escape(full_name or "без имени")
    return f"{name} (без @username)"


async def notify_admins(
    context: ContextTypes.DEFAULT_TYPE,
    text: str,
    reply_markup: InlineKeyboardMarkup | None = None,
) -> int:
    """Надіслати приватне повідомлення всім адміністраторам."""
    sent = 0
    for admin_id in sorted(ADMIN_IDS):
        try:
            await context.bot.send_message(
                chat_id=admin_id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=reply_markup,
            )
            sent += 1
        except TelegramError as exc:
            logger.warning("Не вдалося написати адміністратору %s: %s", admin_id, exc)
    return sent


async def send_welcome_text(bot, chat_id: int, text: str) -> None:
    """Надіслати вітальний текст; якщо власник вказав невалідний HTML — без розмітки."""
    try:
        await bot.send_message(chat_id=chat_id, text=text, parse_mode=ParseMode.HTML)
    except BadRequest:
        await bot.send_message(chat_id=chat_id, text=text)


def cleanup_media_dir() -> None:
    """При старті прибираємо тимчасові файли, що залишилися з минулого запуску."""
    try:
        MEDIA_DIR.mkdir(parents=True, exist_ok=True)
        for path in MEDIA_DIR.iterdir():
            if path.is_file():
                path.unlink(missing_ok=True)
    except OSError as exc:
        logger.warning("Не вдалося очистити %s: %s", MEDIA_DIR, exc)


def remove_media_file(path_str: str | None) -> None:
    if not path_str:
        return
    try:
        Path(path_str).unlink(missing_ok=True)
    except OSError as exc:
        logger.warning("Не вдалося видалити %s: %s", path_str, exc)


async def send_media(
    bot,
    chat_id: int | str,
    media_type: str,
    path: str,
    caption: str | None = None,
    reply_markup: InlineKeyboardMarkup | None = None,
    message_thread_id: int | None = None,
    reply_to_message_id: int | None = None,
    has_spoiler: bool = False,
):
    """Надіслати фото/відео/кружок як НОВЕ повідомлення (без forward і даних відправника)."""
    kwargs: dict = {"chat_id": chat_id, "reply_markup": reply_markup}
    if message_thread_id is not None:
        kwargs["message_thread_id"] = message_thread_id
    if has_spoiler:
        kwargs["has_spoiler"] = True
    if reply_to_message_id is not None:
        kwargs["reply_to_message_id"] = reply_to_message_id
        kwargs["allow_sending_without_reply"] = True
    if media_type == "photo":
        if caption:
            kwargs.update(caption=caption, parse_mode=ParseMode.HTML)
        return await bot.send_photo(photo=path, **kwargs)
    if media_type == "video":
        if caption:
            kwargs.update(caption=caption, parse_mode=ParseMode.HTML)
        return await bot.send_video(video=path, **kwargs)
    if media_type == "video_note":
        # Telegram Bot API поки не підтримує has_spoiler для відеокружків (video_note).
        kwargs.pop("has_spoiler", None)
        return await bot.send_video_note(video_note=path, **kwargs)
    raise ValueError(f"Неподдерживаемый тип медиа: {media_type}")



def split_text(text: str, limit: int = 4096) -> list[str]:
    """Розбити текст на частини не довші за limit (ліміт Telegram — 4096)."""
    chunks: list[str] = []
    remaining = text
    while len(remaining) > limit:
        cut = remaining.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = remaining.rfind(" ", 0, limit)
        if cut < limit // 2:
            cut = limit
        chunk = remaining[:cut].rstrip()
        if chunk:
            chunks.append(chunk)
        remaining = remaining[cut:].lstrip("\n ")
    if remaining or not chunks:
        chunks.append(remaining)
    return chunks


def signature_line(signature: str | None) -> str | None:
    if not signature:
        return None
    return f"{SIGNATURE_PREFIX}{signature}"


def proposal_type_label(item: dict) -> str:
    content_type = item.get("content_type") or item.get("media_type") or "text"
    return CONTENT_TYPE_LABELS.get(content_type, str(content_type))


def proposal_admin_text(item: dict, status_suffix: str = "") -> str:
    category = item.get("category", "media")
    category_label = CATEGORY_LABELS.get(category, category)
    fmt = item.get("format", "anon")
    fmt_label = FORMAT_LABELS.get(fmt, fmt)
    if fmt == "signed" and item.get("signature"):
        fmt_line = (
            f"{fmt_label}: <i>{html.escape(str(item['signature']))}</i>"
        )
    else:
        fmt_line = fmt_label
    text = (
        "📥 <b>Новое предложение</b>\n\n"
        f"Категория: <b>{category_label}</b>\n"
        f"Формат: {fmt_line}\n"
        f"Тип: <b>{proposal_type_label(item)}</b>\n"
        f"От: {item.get('label', '—')}\n"
        f"ID: <code>{item.get('user_id', '?')}</code>"
    )
    if status_suffix:
        text += "\n\n" + status_suffix
    return text


def proposal_admin_keyboard(item: dict) -> InlineKeyboardMarkup:
    user_id = item.get("user_id", 0)
    category = item.get("category", "media")
    category_label = CATEGORY_LABELS.get(category, category)
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    "✅ Опубликовать", callback_data=f"media:approve:{user_id}"
                ),
                InlineKeyboardButton(
                    "❌ Отклонить", callback_data=f"media:reject:{user_id}"
                ),
            ],
            [
                InlineKeyboardButton(
                    f"🔄 Категория: {category_label}",
                    callback_data=f"media:category:{user_id}",
                )
            ],
        ]
    )


async def is_chat_member(context: ContextTypes.DEFAULT_TYPE, user_id: int) -> bool:
    """Чи є користувач учасником основного чату (для доступу до пропозицій)."""
    if CHAT_ID is None:
        return False
    try:
        member = await context.bot.get_chat_member(chat_id=CHAT_ID, user_id=user_id)
    except TelegramError as exc:
        logger.warning("get_chat_member для %s: %s", user_id, exc)
        return False
    status = member.status
    if status in (
        ChatMemberStatus.MEMBER,
        ChatMemberStatus.ADMINISTRATOR,
        ChatMemberStatus.OWNER,
    ):
        return True
    if status == ChatMemberStatus.RESTRICTED:
        return bool(getattr(member, "is_member", False))
    return False


def target_topic_id(category: str) -> int | None:
    return TOPIC_ID_MEDIA if category == "media" else TOPIC_ID_STORIES


def missing_topic_message(category: str) -> str:
    env_name = "TOPIC_ID_MEDIA" if category == "media" else "TOPIC_ID_STORIES"
    category_label = CATEGORY_LABELS.get(category, category)
    return (
        f"❌ <b>Не настроена тема для категории «{category_label}».</b>\n\n"
        f"Добавьте переменную среды <code>{env_name}</code> с ID темы (thread) "
        "форума и перезапустите бота."
    )


def settings_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    "✏️ Изменить приветственное сообщение",
                    callback_data="settings:edit_welcome",
                )
            ],
            [
                InlineKeyboardButton(
                    "👁 Текущее приветствие", callback_data="settings:show_welcome"
                ),
                InlineKeyboardButton(
                    "♻️ Сбросить приветствие", callback_data="settings:reset_welcome"
                ),
            ],
            [
                InlineKeyboardButton("📋 Текущие заявки", callback_data="settings:pending"),
                InlineKeyboardButton(
                    "🎯 Чат для публикаций", callback_data="settings:chat_info"
                ),
            ],
            [
                InlineKeyboardButton(
                    "🚩 Текущие жалобы", callback_data="settings:complaints"
                )
            ],
            [
                InlineKeyboardButton("📖 Истории", callback_data="stories:menu"),
                InlineKeyboardButton("🎯 Задания", callback_data="admin:tasks_menu"),
                InlineKeyboardButton("🏆 Достижения", callback_data="admin:ach_menu"),
            ],
            [
                InlineKeyboardButton(
                    "📦 Перенос сообщений", callback_data="export:menu"
                )
            ],
            [InlineKeyboardButton("📊 Статус", callback_data="settings:status")],
        ]
    )


def settings_text() -> str:
    return (
        "⚙️ <b>Настройки бота</b>\n\n"
        "Выберите действие кнопкой ниже."
    )


# ---------------------------------------------------------------------------
# Команди
# ---------------------------------------------------------------------------


def format_chat(chat) -> str:
    title = html.escape(str(getattr(chat, "title", None) or getattr(chat, "full_name", None) or "без названия"))
    result = f"<b>{title}</b> (ID: <code>{getattr(chat, 'id', '?')}</code>)"
    username = getattr(chat, "username", None)
    if username:
        result += f", @{html.escape(str(username))}"
    return result


async def _apply_chat_setting(message, context: ContextTypes.DEFAULT_TYPE, raw: str, user_id: int) -> bool:
    """Проверить и сохранить чат для публикаций (числовой ID или @username)."""
    global CHAT_ID
    ref = parse_chat_ref(raw)
    if ref is None:
        await message.reply_text(
            "❌ Некорректный формат. Отправьте числовой ID (например, "
            "<code>-1001234567890</code>) или @username канала/чата.\n"
            "Чтобы отменить — /cancel.",
            parse_mode=ParseMode.HTML,
        )
        return False
    try:
        chat = await context.bot.get_chat(ref)
    except TelegramError as exc:
        await message.reply_text(
            "❌ Не удалось найти чат "
            f"<code>{html.escape(str(raw))}</code>:\n<code>{html.escape(str(exc))}</code>\n\n"
            "Проверьте ID/юзернейм и убедитесь, что бот добавлен в этот чат.\n"
            "Попробуйте ещё раз или /cancel.",
            parse_mode=ParseMode.HTML,
        )
        return False

    state.set_chat_id(chat.id)
    CHAT_ID = chat.id
    awaiting_chat.discard(user_id)
    await message.reply_text(
        f"✅ Чат для публикаций сохранён:\n{format_chat(chat)}",
        parse_mode=ParseMode.HTML,
    )
    logger.info("Чат для публикаций изменён на %s (%s)", chat.id, getattr(chat, "title", None))
    return True


async def cmd_setchat(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user or message.chat.type != "private":
        return
    if not is_admin(user.id):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip():
        awaiting_chat.add(user.id)
        awaiting_welcome.discard(user.id)
        await message.reply_text(
            "✏️ Отправьте ID чата для публикаций (например, <code>-1001234567890</code>) "
            "или @username канала/чата.\n"
            "Бот должен быть администратором этого чата.\n\n"
            "Чтобы отменить — /cancel.",
            parse_mode=ParseMode.HTML,
        )
        return
    await _apply_chat_setting(message, context, parts[1].strip(), user.id)


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user or message.chat.type != "private":
        return

    member = await is_chat_member(context, user.id)
    can_propose = is_admin(user.id) or member
    text = "👋 Выберите действие:"
    hints: list[str] = []
    if can_propose:
        hints.append(
            "📤 «Предложить материал» — фото, видео, кружок или текстовая история."
        )
    if member:
        hints.append(
            "🚩 «Пожаловаться на пользователя» — сообщить администрации о нарушителе."
        )
        hints.append("⏳ «Терпеть» — задания на выдержку, каталог и достижения.")
    if hints:
        text += "\n\n" + "\n".join(hints)
    else:
        text += "\n\nℹ️ Предлагать материалы и жаловаться могут только участники чата."
    await message.reply_text(
        text, reply_markup=main_menu_keyboard(member, can_propose)
    )


def main_menu_keyboard(member: bool, can_propose: bool | None = None) -> InlineKeyboardMarkup:
    if can_propose is None:
        can_propose = member
    rows = []
    if can_propose:
        rows.append(
            [InlineKeyboardButton("📤 Предложить материал", callback_data="prop:start")]
        )
    if member:
        rows.append(
            [
                InlineKeyboardButton(
                    "🚩 Пожаловаться на пользователя", callback_data="report:start"
                )
            ]
        )
        rows.append(
            [InlineKeyboardButton("⏳ Терпеть", callback_data="wait:open")]
        )
    rows.append(
        [
            InlineKeyboardButton(
                "📝 Подать заявку на вступление", callback_data="menu:join"
            )
        ]
    )
    return InlineKeyboardMarkup(rows)


async def cmd_settings(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user or message.chat.type != "private":
        return
    if not is_admin(user.id):
        return
    await message.reply_text(
        settings_text(), parse_mode=ParseMode.HTML, reply_markup=settings_keyboard()
    )


async def cmd_setwelcome(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user or message.chat.type != "private":
        return
    if not is_admin(user.id):
        return

    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip():
        awaiting_welcome.add(user.id)
        await message.reply_text(
            "✏️ Отправьте новый текст приветственного сообщения одним сообщением.\n"
            "Чтобы отменить — /cancel."
        )
        return

    new_text = parts[1].strip()
    if len(new_text) > MAX_WELCOME_LENGTH:
        await message.reply_text(
            f"❌ Текст слишком длинный ({len(new_text)} символов). "
            f"Максимум — {MAX_WELCOME_LENGTH}."
        )
        return

    state.set_welcome(new_text)
    awaiting_welcome.discard(user.id)
    await message.reply_text("✅ Приветственное сообщение обновлено.")


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return
    awaiting_welcome.discard(user.id)
    awaiting_chat.discard(user.id)
    awaiting_join_reply.discard(user.id)
    user_drafts.pop(user.id, None)
    pending_rejections.pop(user.id, None)
    complaint_drafts.pop(user.id, None)
    admin_flows.pop(user.id, None)
    await message.reply_text("Отменено.")


# ---------------------------------------------------------------------------
# Текстові повідомлення
# ---------------------------------------------------------------------------


async def _ask_signature(context: ContextTypes.DEFAULT_TYPE, chat_id: int) -> None:
    await context.bot.send_message(
        chat_id=chat_id,
        text=(
            "✍️ Отправьте подпись одним сообщением: имя, @username или несколько слов "
            f"(до {MAX_SIGNATURE_LENGTH} символов).\n"
            "Чтобы отменить — /cancel."
        ),
        reply_markup=InlineKeyboardMarkup(
            [[InlineKeyboardButton("❌ Отмена", callback_data="prop:cancel")]]
        ),
    )


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user or not message.text or message.chat.type != "private":
        return

    # --- Адміністратор вводить новий текст вітального повідомлення / ID чату ---
    if is_admin(user.id):
        if user.id in admin_flows:
            await handle_admin_flow_text(update, context, message.text)
            return
        if user.id in pending_rejections:
            reason = message.text.strip()
            if not reason:
                await message.reply_text(
                    "❌ Причина не может быть пустой. Отправьте текст причины или /cancel."
                )
                return
            if len(reason) > MAX_REJECT_REASON_LENGTH:
                await message.reply_text(
                    f"❌ Причина слишком длинная ({len(reason)} символов). "
                    f"Максимум — {MAX_REJECT_REASON_LENGTH}. Попробуйте ещё раз или /cancel."
                )
                return
            await _complete_rejection(context, user.id, reason)
            return
        if user.id in awaiting_chat:
            await _apply_chat_setting(message, context, message.text.strip(), user.id)
            return
        if user.id in awaiting_welcome:
            new_text = message.text.strip()
            awaiting_welcome.discard(user.id)
            if not new_text:
                await message.reply_text("❌ Текст не может быть пустым.")
                return
            if len(new_text) > MAX_WELCOME_LENGTH:
                await message.reply_text(
                    f"❌ Текст слишком длинный ({len(new_text)} символов). "
                    f"Максимум — {MAX_WELCOME_LENGTH}."
                )
                return
            state.set_welcome(new_text)
            await message.reply_text("✅ Приветственное сообщение обновлено.")
            await message.reply_text("Предварительный просмотр:\n\n" + new_text)
            return
        # Якщо адмін не в адмін-флоу — далі працюють звичайні користувацькі сценарії
        # (подання пропозицій, скарги, «Потерпеть» тощо).

    # --- Рівень складності та тригер «потерпеть» в особистих повідомленнях ---
    low_text = message.text.strip().lower()
    if low_text in ("+уровень", "-уровень"):
        await process_level_command(
            context, user, message, 1 if low_text == "+уровень" else -1, "dm"
        )
        return
    if re.fullmatch(r"потерпеть[!?.]*", low_text):
        if await is_chat_member(context, user.id):
            await message.reply_text(
                patience_menu_text(),
                parse_mode=ParseMode.HTML,
                reply_markup=patience_menu_keyboard(),
            )
        else:
            await message.reply_text(
                "Раздел «Терпеть» доступен только участникам чата."
            )
        return

    # --- Чернетка скарги на користувача ---
    complaint_draft = complaint_drafts.get(user.id)
    if complaint_draft is not None:
        stage = complaint_draft.get("stage")
        if stage == "offender":
            forwarded = extract_forwarded_user(message)
            if forwarded:
                off_id, off_username, off_name = forwarded
            else:
                resolved = resolve_offender_text(message.text)
                if resolved is None:
                    await message.reply_text(
                        "❌ Не удалось распознать пользователя. Отправьте @username, "
                        "числовой ID или перешлите сообщение от нарушителя."
                    )
                    return
                off_id, off_username, off_name = resolved
                if off_id is None and off_username:
                    known_id, known_username, _ = find_known_user_by_username(
                        off_username
                    )
                    off_id = known_id
                    off_username = known_username or off_username
            complaint_draft.update(
                {
                    "offender_id": off_id,
                    "offender_username": off_username,
                    "offender_name": off_name,
                    "stage": "text",
                }
            )
            preview = {
                "offender_id": off_id,
                "offender_username": off_username,
                "offender_name": off_name,
            }
            await message.reply_text(
                "👤 Нарушитель: "
                + complaint_offender_label(preview)
                + "\n\n"
                + _complaint_text_prompt(),
                parse_mode=ParseMode.HTML,
            )
            return
        if stage == "text":
            text = message.text.strip()
            if not text:
                return
            complaint_draft["text"] = text[:4096]
            complaint_draft["stage"] = "anonymity"
            await message.reply_text(
                "🔒 <b>Шаг 3 из 3.</b> Как отправить жалобу администрации?",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton(
                                "🕶 Анонимно", callback_data="report:anon"
                            ),
                            InlineKeyboardButton(
                                "👤 С указанием профиля", callback_data="report:named"
                            ),
                        ],
                        [
                            InlineKeyboardButton(
                                "❌ Отмена", callback_data="report:cancel"
                            )
                        ],
                    ]
                ),
            )
            return
        await message.reply_text(
            "Пожалуйста, выберите вариант кнопками в сообщении выше или нажмите /cancel."
        )
        return

    # --- Чернетка пропозиції (історія або підпис) ---
    draft = user_drafts.get(user.id)
    if draft is not None:
        stage = draft.get("stage")
        if stage in ("content", "text_parts"):
            text = message.text
            if not text.strip():
                return
            parts = draft.setdefault("text_parts", [])
            if len(parts) >= MAX_STORY_PARTS:
                await message.reply_text(
                    f"❌ Достигнут лимит частей ({MAX_STORY_PARTS}). "
                    "Нажмите «Готово» или /cancel."
                )
                return
            parts.append(text)
            draft["content_type"] = "text"
            draft["stage"] = "text_parts"
            total_chars = sum(len(p) for p in parts)
            await message.reply_text(
                f"📝 Часть {len(parts)} принята (всего символов: {total_chars}).\n"
                "Отправьте следующую часть или нажмите «Готово».",
                reply_markup=InlineKeyboardMarkup(
                    [
                        [InlineKeyboardButton("✅ Готово", callback_data="prop:done")],
                        [InlineKeyboardButton("❌ Отмена", callback_data="prop:cancel")],
                    ]
                ),
            )
            return

        if stage == "signature":
            signature = " ".join(message.text.split())
            if not signature:
                await message.reply_text("❌ Подпись не может быть пустой. Попробуйте ещё раз.")
                return
            if len(signature) > MAX_SIGNATURE_LENGTH:
                await message.reply_text(
                    f"❌ Подпись слишком длинная ({len(signature)} символов). "
                    f"Максимум — {MAX_SIGNATURE_LENGTH}. Попробуйте ещё раз или /cancel."
                )
                return
            draft["signature"] = signature
            user_drafts.pop(user.id, None)
            await _finalize_proposal(context, user, draft)
            return

        await message.reply_text(
            "Пожалуйста, выберите вариант кнопками в сообщении выше или нажмите /cancel."
        )
        return

    # --- Відповідь користувача на вітальне повідомлення (заявка на вступ) ---
    if user.id in awaiting_join_reply:
        reply_text = message.text.strip()
        if not reply_text:
            return
        awaiting_join_reply.discard(user.id)

        request_id = uuid.uuid4().hex[:12]
        label = user_label(user.username, user.full_name)
        safe_reply = html.escape(reply_text[:1500])
        admin_text = (
            "🔐 <b>Новая заявка на вступление</b>\n\n"
            f"Пользователь: {label}\n"
            f"ID: <code>{user.id}</code>\n\n"
            f"Ответ на приветственное сообщение:\n<i>{safe_reply}</i>"
        )

        join_requests[request_id] = {
            "user_id": user.id,
            "username": user.username,
            "label": label,
            "reply_text": reply_text,
            "admin_text": admin_text,
            "status": "pending",
        }
        user_join_request[user.id] = request_id
        state.save()

        await message.reply_text(
            "✅ Ваша заявка отправлена на рассмотрение. "
            "Сообщение со ссылкой придёт сюда после решения."
        )

        keyboard = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(
                        "✅ Одобрить", callback_data=f"join:approve:{request_id}"
                    ),
                    InlineKeyboardButton(
                        "❌ Отклонить", callback_data=f"join:reject:{request_id}"
                    ),
                ]
            ]
        )
        sent = 0
        admin_message_keys: list[str] = []
        for admin_id in sorted(ADMIN_IDS):
            try:
                sent_msg = await context.bot.send_message(
                    chat_id=admin_id,
                    text=admin_text,
                    parse_mode=ParseMode.HTML,
                    reply_markup=keyboard,
                )
                admin_message_keys.append(f"{admin_id}:{sent_msg.message_id}")
                sent += 1
            except TelegramError as exc:
                logger.warning(
                    "Не вдалося надіслати заявку адміністратору %s: %s", admin_id, exc
                )
        join_requests[request_id]["admin_message_keys"] = admin_message_keys
        user_join_request[user.id] = request_id
        state.save()
        if sent == 0:
            logger.error("Не вдалося надіслати заявку %s жодному адміністратору", request_id)
        return

    # --- Будь-який інший текст від користувача ---
    await message.reply_text(
        "Чтобы подать заявку на вступление или предложить материал, нажмите /start."
    )


# ---------------------------------------------------------------------------
# Медіа (фото / відео / кружки)
# ---------------------------------------------------------------------------


async def _finalize_proposal(context: ContextTypes.DEFAULT_TYPE, user, draft: dict) -> None:
    content_type = draft.get("content_type") or (
        "text" if draft.get("text_parts") else "photo"
    )
    item = {
        "id": uuid.uuid4().hex[:12],
        "user_id": user.id,
        "username": user.username,
        "label": user_label(user.username, user.full_name),
        "category": draft.get("category", "media"),
        "format": draft.get("format", "anon"),
        "signature": draft.get("signature"),
        "content_type": content_type,
        "media_type": content_type,
        "file_id": draft.get("file_id"),
        "path": draft.get("path"),
        "text_parts": list(draft.get("text_parts") or []),
        "status": "pending",
    }

    async def send_content_preview(admin_id: int) -> None:
        if content_type == "text":
            full_text = "\n".join(item["text_parts"])
            for chunk in split_text(full_text):
                await context.bot.send_message(
                    chat_id=admin_id, text=chunk, disable_web_page_preview=True
                )
        else:
            local_path = item.get("path")
            file_input = (
                local_path
                if local_path and Path(local_path).is_file()
                else item.get("file_id")
            )
            if not file_input:
                raise TelegramError("Файл предложения не найден")
            await send_media(
                context.bot,
                admin_id,
                content_type,
                file_input,
                caption=None,
                reply_markup=None,
            )

    sent = 0
    for admin_id in sorted(ADMIN_IDS):
        try:
            await send_content_preview(admin_id)
            control_text = proposal_admin_text(item)
            control = await context.bot.send_message(
                chat_id=admin_id,
                text=control_text,
                parse_mode=ParseMode.HTML,
                reply_markup=proposal_admin_keyboard(item),
            )
            pending_media[f"{admin_id}:{control.message_id}"] = {
                **item,
                "admin_text": control_text,
                "admin_caption": control_text,
            }
            sent += 1
        except TelegramError as exc:
            logger.warning(
                "Не вдалося надіслати пропозицію адміністратору %s: %s", admin_id, exc
            )

    state.save()

    if sent == 0:
        remove_media_file(item.get("path"))
        await context.bot.send_message(
            chat_id=user.id,
            text="❌ Не удалось отправить предложение на проверку. Попробуйте позже.",
        )
        return

    try:
        await context.bot.send_message(
            chat_id=user.id,
            text=(
                "✅ Предложение отправлено на проверку. "
                "Сообщение о результате придёт сюда."
            ),
        )
    except TelegramError as exc:
        logger.warning("Не вдалося повідомити користувача %s: %s", user.id, exc)


async def handle_media_input(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user or message.chat.type != "private":
        return

    # --- Скарга: пересилання повідомлення від нарушителя ---
    complaint_draft = complaint_drafts.get(user.id)
    if complaint_draft is not None:
        stage = complaint_draft.get("stage")
        if stage == "offender":
            forwarded = extract_forwarded_user(message)
            if forwarded:
                off_id, off_username, off_name = forwarded
                complaint_draft.update(
                    {
                        "offender_id": off_id,
                        "offender_username": off_username,
                        "offender_name": off_name,
                        "stage": "text",
                    }
                )
                preview = {
                    "offender_id": off_id,
                    "offender_username": off_username,
                    "offender_name": off_name,
                }
                await message.reply_text(
                    "👤 Нарушитель: "
                    + complaint_offender_label(preview)
                    + "\n\n"
                    + _complaint_text_prompt(),
                    parse_mode=ParseMode.HTML,
                )
            else:
                await message.reply_text(
                    "❌ Не удалось определить пользователя из этого сообщения. "
                    "Перешлите сообщение от нарушителя или отправьте @username / ID текстом."
                )
            return
        if stage == "text":
            await message.reply_text("Опишите жалобу текстом одним сообщением.")
        else:
            await message.reply_text(
                "Пожалуйста, выберите вариант кнопками в сообщении выше или нажмите /cancel."
            )
        return

    draft = user_drafts.get(user.id)
    if draft is None or draft.get("stage") != "content":
        if draft is not None and draft.get("stage") == "text_parts":
            await message.reply_text(
                "Вы уже отправляете текст. Нажмите «Готово» или /cancel, "
                "затем создайте новое предложение."
            )
        elif draft is not None and draft.get("stage") == "signature":
            await message.reply_text(
                "Сейчас нужно отправить подпись текстом. Или нажмите /cancel."
            )
        else:
            await message.reply_text(
                "Чтобы предложить материал, нажмите /start → «📤 Предложить материал»."
            )
        return

    if message.photo:
        attachment = message.photo[-1]
        media_type = "photo"
    elif message.video:
        attachment = message.video
        media_type = "video"
    elif message.video_note:
        attachment = message.video_note
        media_type = "video_note"
    else:
        return

    if attachment.file_size and attachment.file_size > MAX_DOWNLOAD_SIZE:
        await message.reply_text(
            "❌ Файл слишком большой. Telegram позволяет боту загрузить файл до 20 МБ.\n"
            "Попробуйте отправить более короткое видео или сжатое фото."
        )
        return

    request_id = uuid.uuid4().hex[:12]
    suffix = {"photo": ".jpg", "video": ".mp4", "video_note": ".mp4"}[media_type]
    try:
        tg_file = await context.bot.get_file(attachment.file_id)
        if tg_file.file_path:
            candidate = Path(tg_file.file_path).suffix
            if candidate and len(candidate) <= 6:
                suffix = candidate
        MEDIA_DIR.mkdir(parents=True, exist_ok=True)
        path = MEDIA_DIR / f"{request_id}{suffix}"
        await tg_file.download_to_drive(custom_path=str(path))
    except (TelegramError, OSError) as exc:
        logger.error("Помилка завантаження медіа: %s", exc)
        await message.reply_text(
            "❌ Не удалось загрузить файл. Попробуйте ещё раз или отправьте "
            "файл меньшего размера (до 20 МБ)."
        )
        return

    draft.update(
        {
            "content_type": media_type,
            "media_type": media_type,
            "file_id": attachment.file_id,
            "path": str(path),
        }
    )

    if draft.get("format") == "signed":
        draft["stage"] = "signature"
        await message.reply_text("📎 Материал принят.")
        await _ask_signature(context, message.chat_id)
    else:
        user_drafts.pop(user.id, None)
        await _finalize_proposal(context, user, draft)


# ---------------------------------------------------------------------------
# Обробка inline-кнопок
# ---------------------------------------------------------------------------


async def handle_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not query or not query.data:
        return

    parts = query.data.split(":", 2)
    if len(parts) < 2:
        await query.answer()
        return
    category = parts[0]
    action = parts[1]
    payload = parts[2] if len(parts) > 2 else ""

    # Пользовательские кнопки (доступны всем, не только администраторам)
    if category == "menu":
        await handle_menu_callback(query, action, context)
        return

    if category == "prop":
        await handle_proposal_callback(query, action, payload, context)
        return

    if category == "report":
        await handle_report_callback(query, action, payload, context)
        return

    if category == "wait":
        await handle_patience_callback(query, action, payload, context)
        return

    # Дальше — только администраторы
    admin_id = query.from_user.id if query.from_user else None
    if not is_admin(admin_id):
        await query.answer("⛔ Недостаточно прав.", show_alert=True)
        return

    if category == "reject":
        if action == "cancel":
            pending_rejections.pop(admin_id, None)
            await query.answer("Отклонение отменено.")
            try:
                await query.edit_message_text("❌ Отклонение отменено.")
            except TelegramError:
                pass
            return
        await query.answer()
        return

    if category == "settings":
        await query.answer()
        await handle_settings_action(query, action, context)
        return

    if category == "admin":
        await handle_admin_callback(query, action, payload, context)
        return

    if category == "fallback":
        await handle_fallback_callback(query, action, payload, context)
        return

    if category == "stories":
        await handle_stories_callback(query, action, payload, context)
        return

    if category == "export":
        await handle_export_callback(query, action, payload, context)
        return

    if category == "complaint":
        await handle_complaint_action(query, action, payload, context)
        return

    if category == "join":
        await handle_join_action(query, action, payload, context)
        return

    if category == "media":
        await handle_media_action(query, action, payload, context)
        return

    await query.answer()


async def handle_menu_callback(query, action: str, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = query.from_user
    if not user:
        await query.answer()
        return

    if action == "join":
        await query.answer()
        user_drafts.pop(user.id, None)
        complaint_drafts.pop(user.id, None)
        awaiting_join_reply.add(user.id)
        chat_id = query.message.chat.id if query.message else user.id
        await send_welcome_text(context.bot, chat_id, state.welcome_message)
        return

    await query.answer()


async def handle_proposal_callback(
    query, action: str, payload: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    user = query.from_user
    if not user:
        await query.answer()
        return
    user_id = user.id

    if action == "start":
        if not (is_admin(user_id) or await is_chat_member(context, user_id)):
            await query.answer(
                "Предлагать материалы могут только участники чата.", show_alert=True
            )
            return
        await query.answer()
        complaint_drafts.pop(user_id, None)
        user_drafts[user_id] = {"stage": "choose_category"}
        text = (
            "📂 Выберите категорию предложения:\n\n"
            "📷 <b>Медиа</b> — фото, видео или кружок\n"
            "📖 <b>Истории</b> — текст"
        )
        keyboard = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("📷 Медиа", callback_data="prop:category:media"),
                    InlineKeyboardButton("📖 Истории", callback_data="prop:category:story"),
                ],
                [InlineKeyboardButton("❌ Отмена", callback_data="prop:cancel")],
            ]
        )
        try:
            await query.edit_message_text(
                text, parse_mode=ParseMode.HTML, reply_markup=keyboard
            )
        except TelegramError:
            await context.bot.send_message(
                chat_id=user_id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=keyboard,
            )
        return

    if action == "cancel":
        user_drafts.pop(user_id, None)
        await query.answer("Отменено.")
        try:
            await query.edit_message_text("❌ Действие отменено.")
        except TelegramError:
            pass
        return

    draft = user_drafts.get(user_id)
    if draft is None:
        await query.answer("Сессия устарела. Нажмите /start.", show_alert=True)
        return

    if action == "category":
        if payload not in ("media", "story") or draft.get("stage") != "choose_category":
            await query.answer("Вариант уже недоступен.", show_alert=True)
            return
        draft.update({"category": payload, "stage": "choose_format"})
        await query.answer()
        text = (
            f"Категория: <b>{CATEGORY_LABELS[payload]}</b>\n\n"
            "Выберите формат отправки предложения:"
        )
        keyboard = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton("🕶 Анонимно", callback_data="prop:format:anon"),
                    InlineKeyboardButton(
                        "✍️ С подписью", callback_data="prop:format:signed"
                    ),
                ],
                [InlineKeyboardButton("❌ Отмена", callback_data="prop:cancel")],
            ]
        )
        await query.edit_message_text(
            text, parse_mode=ParseMode.HTML, reply_markup=keyboard
        )
        return

    if action == "format":
        if payload not in ("anon", "signed") or draft.get("stage") != "choose_format":
            await query.answer("Вариант уже недоступен.", show_alert=True)
            return
        draft.update(
            {
                "format": payload,
                "stage": "content",
                "content_type": None,
                "text_parts": [],
            }
        )
        await query.answer()
        if draft.get("category") == "media":
            prompt = "📤 Отправьте фото, видео или кружок (до 20 МБ)."
        else:
            prompt = (
                "📝 Отправьте текст истории. Если текст длиннее 4096 символов — "
                "отправьте его несколькими сообщениями, затем нажмите «Готово»."
            )
        await query.edit_message_text(
            prompt,
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Отмена", callback_data="prop:cancel")]]
            ),
        )
        return

    if action == "done":
        if draft.get("stage") != "text_parts" or not draft.get("text_parts"):
            await query.answer("Сначала отправьте текст истории.", show_alert=True)
            return
        await query.answer()
        try:
            await query.edit_message_text("✅ Текст принят.")
        except TelegramError:
            pass
        if draft.get("format") == "signed":
            draft["stage"] = "signature"
            await _ask_signature(context, user_id)
        else:
            user_drafts.pop(user_id, None)
            await _finalize_proposal(context, user, draft)
        return

    await query.answer()


def complaint_offender_label(item: dict) -> str:
    parts: list[str] = []
    if item.get("offender_username"):
        parts.append("@" + html.escape(str(item["offender_username"])))
    if item.get("offender_name"):
        parts.append(html.escape(str(item["offender_name"])))
    if item.get("offender_id"):
        parts.append(f"ID <code>{item['offender_id']}</code>")
    return " / ".join(parts) if parts else "не указан"


COMPLAINT_ACTION_LABELS = {
    "ban": "🚫 Забанить в чате",
    "kick": "👢 Кикнуть из чата",
    "mute": "🔇 Замутить на 24 часа",
    "warn": "⚠️ Предупреждение в ЛС",
}


def complaint_admin_text(item: dict, status_suffix: str = "") -> str:
    if item.get("anonymous"):
        reporter = "Анонимно"
    else:
        reporter = user_label(item.get("reporter_username"), item.get("reporter_name"))
    text = (
        "🚩 <b>Новая жалоба на пользователя</b>\n\n"
        f"От: {reporter}\n"
        f"На: {complaint_offender_label(item)}\n\n"
        f"<b>Текст жалобы:</b>\n<i>{html.escape(str(item.get('text', '')))}</i>"
    )
    selected = [
        a for a in (item.get("selected_actions") or []) if a in COMPLAINT_ACTION_LABELS
    ]
    applied = [
        a for a in (item.get("applied_actions") or []) if a in COMPLAINT_ACTION_LABELS
    ]
    if selected:
        text += (
            "\n\n<b>Выбранные действия:</b> "
            + ", ".join(COMPLAINT_ACTION_LABELS[a] for a in selected)
        )
    if applied:
        text += (
            "\n<b>Применённые действия:</b> "
            + ", ".join(COMPLAINT_ACTION_LABELS[a] for a in applied)
        )
    if status_suffix:
        text += "\n\n" + status_suffix
    return text


def complaint_admin_keyboard(complaint_id: str, item: dict) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    if item.get("offender_id"):
        selected = set(item.get("selected_actions") or [])

        def toggle_button(action: str) -> InlineKeyboardButton:
            mark = "☑️" if action in selected else "⬜"
            return InlineKeyboardButton(
                f"{mark} {COMPLAINT_ACTION_LABELS[action]}",
                callback_data=f"complaint:toggle:{complaint_id}:{action}",
            )

        rows.append([toggle_button("ban"), toggle_button("kick")])
        rows.append([toggle_button("mute"), toggle_button("warn")])
        apply_label = "✅ Применить выбранное"
        if selected:
            apply_label += f" ({len(selected)})"
        rows.append(
            [
                InlineKeyboardButton(
                    apply_label, callback_data=f"complaint:apply:{complaint_id}"
                )
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                "✅ Принять без действий",
                callback_data=f"complaint:accept:{complaint_id}",
            ),
            InlineKeyboardButton(
                "❌ Отклонить", callback_data=f"complaint:reject:{complaint_id}"
            ),
        ]
    )
    return InlineKeyboardMarkup(rows)


def _register_complaint_message(item: dict, key: str | None) -> None:
    if not key or str(key).startswith("callback:"):
        return
    keys = item.setdefault("admin_message_keys", [])
    if key not in keys:
        keys.append(key)


async def _sync_complaint_messages(
    context: ContextTypes.DEFAULT_TYPE,
    complaint_id: str,
    item: dict,
    suffix: str = "",
    *,
    with_keyboard: bool = False,
    exclude_ids: set[tuple[int, int]] | None = None,
) -> None:
    """Оновити всі повідомлення-картки/оригінали однієї скарги."""
    exclude_ids = exclude_ids or set()
    text = complaint_admin_text(item)
    if suffix:
        text += "\n\n" + suffix
    for key in list(item.get("admin_message_keys") or []):
        ids = _parse_chat_message_key(str(key))
        if ids is None or ids in exclude_ids:
            continue
        chat_id, message_id = ids
        try:
            await context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=(
                    complaint_admin_keyboard(complaint_id, item)
                    if with_keyboard
                    else None
                ),
            )
        except TelegramError as exc:
            logger.warning(
                "Не вдалося оновити повідомлення жалоби %s:%s: %s",
                chat_id,
                message_id,
                exc,
            )


def extract_forwarded_user(message) -> tuple[int | None, str | None, str | None] | None:
    """Витягти користувача з пересланого повідомлення (forward_origin)."""
    if message is None:
        return None
    origin = getattr(message, "forward_origin", None)
    if origin is None:
        return None
    user = getattr(origin, "sender_user", None)
    if user is None:
        return None
    user_id = getattr(user, "id", None)
    if not isinstance(user_id, int):
        return None
    username = getattr(user, "username", None)
    full_name = getattr(user, "full_name", None) or getattr(user, "first_name", None)
    return user_id, username, full_name


def resolve_offender_text(text: str) -> tuple[int | None, str | None, str | None] | None:
    """Розпізнати @username або числовий ID нарушителя з тексту."""
    raw = text.strip()
    if re.fullmatch(r"\d{5,}", raw):
        return int(raw), None, None
    match = re.fullmatch(r"@?([A-Za-z][A-Za-z0-9_]{3,31})", raw)
    if match:
        return None, match.group(1), None


def find_known_user_by_username(username: str) -> tuple[int | None, str | None, str | None]:
    target = username.lower().lstrip("@")
    for request in join_requests.values():
        if str(request.get("username") or "").lower() == target:
            return (
                request.get("user_id"),
                request.get("username"),
                request.get("label") if not request.get("label") else None,
            )
    for item in pending_media.values():
        if str(item.get("username") or "").lower() == target:
            return item.get("user_id"), item.get("username"), None
    for item in complaints.values():
        if str(item.get("offender_username") or "").lower() == target:
            return item.get("offender_id"), item.get("offender_username"), item.get("offender_name")
    return None, username, None


async def _finalize_complaint(context: ContextTypes.DEFAULT_TYPE, user, draft: dict) -> None:
    complaint_id = uuid.uuid4().hex[:10]
    item = {
        "id": complaint_id,
        "reporter_id": user.id,
        "reporter_username": user.username,
        "reporter_name": user.full_name or getattr(user, "first_name", None),
        "anonymous": bool(draft.get("anonymous")),
        "offender_id": draft.get("offender_id"),
        "offender_username": draft.get("offender_username"),
        "offender_name": draft.get("offender_name"),
        "text": draft.get("text", ""),
        "status": "pending",
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    complaints[complaint_id] = item
    state.save()
    sent = 0
    admin_message_keys: list[str] = []
    for admin_id in sorted(ADMIN_IDS):
        try:
            sent_msg = await context.bot.send_message(
                chat_id=admin_id,
                text=complaint_admin_text(item),
                parse_mode=ParseMode.HTML,
                reply_markup=complaint_admin_keyboard(complaint_id, item),
            )
            admin_message_keys.append(f"{admin_id}:{sent_msg.message_id}")
            sent += 1
        except TelegramError as exc:
            logger.warning(
                "Не вдалося надіслати жалобу адміністратору %s: %s", admin_id, exc
            )
    item["admin_message_keys"] = admin_message_keys
    state.save()
    if sent == 0:
        complaints.pop(complaint_id, None)
        state.save()
        await context.bot.send_message(
            chat_id=user.id,
            text="❌ Не удалось отправить жалобу администрации. Попробуйте позже.",
        )
        return
    try:
        await context.bot.send_message(
            chat_id=user.id,
            text="✅ Жалоба отправлена администрации. Спасибо за обращение.",
        )
    except TelegramError as exc:
        logger.warning("Не вдалося повідомити користувача %s: %s", user.id, exc)


def _complaint_text_prompt() -> str:
    return (
        "📝 <b>Шаг 2 из 3.</b> Опишите жалобу одним сообщением "
        "(что произошло, когда, ссылки/детали)."
    )


async def handle_report_callback(
    query, action: str, payload: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    user = query.from_user
    if not user:
        await query.answer()
        return
    user_id = user.id

    if action == "start":
        if not await is_chat_member(context, user_id):
            await query.answer(
                "Жаловаться могут только участники чата.", show_alert=True
            )
            return
        await query.answer()
        user_drafts.pop(user_id, None)
        complaint_drafts[user_id] = {"stage": "offender"}
        text = (
            "🚩 <b>Пожаловаться на пользователя</b>\n\n"
            "<b>Шаг 1 из 3.</b> Укажите нарушителя:\n"
            "• отправьте @username или числовой ID;\n"
            "• или перешлите сюда сообщение от нарушителя."
        )
        keyboard = InlineKeyboardMarkup(
            [[InlineKeyboardButton("❌ Отмена", callback_data="report:cancel")]]
        )
        try:
            await query.edit_message_text(
                text, parse_mode=ParseMode.HTML, reply_markup=keyboard
            )
        except TelegramError:
            await context.bot.send_message(
                chat_id=user_id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=keyboard,
            )
        return

    if action == "cancel":
        complaint_drafts.pop(user_id, None)
        await query.answer("Отменено.")
        try:
            await query.edit_message_text("❌ Действие отменено.")
        except TelegramError:
            pass
        return

    draft = complaint_drafts.get(user_id)
    if draft is None:
        await query.answer("Сессия устарела. Нажмите /start.", show_alert=True)
        return

    if action in ("anon", "named"):
        if draft.get("stage") != "anonymity" or not draft.get("text"):
            await query.answer("Сначала опишите жалобу.", show_alert=True)
            return
        await query.answer()
        draft["anonymous"] = action == "anon"
        complaint_drafts.pop(user_id, None)
        try:
            await query.edit_message_text(
                "✅ Жалоба принята в обработку."
            )
        except TelegramError:
            pass
        await _finalize_complaint(context, user, draft)
        return

    await query.answer()


async def _apply_complaint_action(
    context: ContextTypes.DEFAULT_TYPE, item: dict, action: str
) -> tuple[bool, str]:
    offender_id = item.get("offender_id")
    if action == "warn":
        if not offender_id:
            return False, "ID нарушителя неизвестен"
        try:
            await context.bot.send_message(
                chat_id=int(offender_id),
                text=(
                    "⚠️ Предупреждение от администрации чата.\n\n"
                    "На вас поступила жалоба за нарушение правил. "
                    "Пожалуйста, соблюдайте правила чата."
                ),
            )
            return True, "предупреждение отправлено в ЛС"
        except TelegramError as exc:
            return False, f"не удалось отправить предупреждение: {exc}"

    if not CHAT_ID:
        return False, "CHAT_ID не настроен"
    if not offender_id:
        return False, "ID нарушителя неизвестен"

    if action == "ban":
        try:
            await context.bot.ban_chat_member(chat_id=CHAT_ID, user_id=int(offender_id))
            return True, "забанен в чате (добавлен в ЧС)"
        except TelegramError as exc:
            return False, str(exc)

    if action == "kick":
        try:
            await context.bot.ban_chat_member(chat_id=CHAT_ID, user_id=int(offender_id))
        except TelegramError as exc:
            return False, str(exc)
        try:
            await context.bot.unban_chat_member(
                chat_id=CHAT_ID, user_id=int(offender_id), only_if_banned=True
            )
            return True, "кикнут из чата"
        except TelegramError as exc:
            return False, f"забанен, но разбан не удался: {exc}"

    if action == "mute":
        permissions = ChatPermissions(
            can_send_messages=False,
            can_send_audios=False,
            can_send_documents=False,
            can_send_photos=False,
            can_send_videos=False,
            can_send_video_notes=False,
            can_send_voice_notes=False,
            can_send_polls=False,
            can_send_other_messages=False,
            can_add_web_page_previews=False,
        )
        until_date = datetime.now(timezone.utc) + timedelta(hours=24)
        try:
            await context.bot.restrict_chat_member(
                chat_id=CHAT_ID,
                user_id=int(offender_id),
                permissions=permissions,
                until_date=until_date,
            )
            return True, "замучен на 24 часа"
        except TelegramError as exc:
            return False, str(exc)

    return False, "неизвестное действие"


async def _finalize_complaint_application(
    context: ContextTypes.DEFAULT_TYPE,
    query,
    complaint_id: str,
    item: dict,
    results: list[tuple[str, bool, str]],
    admin_id: int,
) -> None:
    applied_now = [act for act, ok, _ in results if ok]
    failed = [act for act, ok, _ in results if not ok]
    applied_before = [
        a for a in (item.get("applied_actions") or []) if a in COMPLAINT_ACTION_LABELS
    ]
    item["applied_actions"] = list(dict.fromkeys(applied_before + applied_now))

    if failed:
        item["status"] = "pending"
        item["selected_actions"] = failed
        state.save()
        lines = ["⚠️ <b>Выполнено частично:</b>"]
        for act, ok, message in results:
            label = COMPLAINT_ACTION_LABELS.get(act, act)
            mark = "✅" if ok else "❌"
            lines.append(f"{mark} {label}: {html.escape(str(message))}")
        lines.append(
            "Повторите попытку для неудавшихся действий или снимите их."
        )
        await _sync_complaint_messages(
            context,
            complaint_id,
            item,
            "\n".join(lines),
            with_keyboard=True,
        )
        return

    item["status"] = "accepted"
    item["selected_actions"] = []
    item["action"] = ",".join(item["applied_actions"]) or "none"
    item["processed_by"] = admin_id
    item["processed_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    state.save()
    lines = ["✅ <b>Жалоба принята</b>"]
    for act, ok, message in results:
        label = COMPLAINT_ACTION_LABELS.get(act, act)
        lines.append(f"✅ {label}: {html.escape(str(message))}")
    await _sync_complaint_messages(
        context, complaint_id, item, "\n".join(lines), with_keyboard=False
    )
    applied_labels = ", ".join(
        COMPLAINT_ACTION_LABELS.get(a, a) for a in item["applied_actions"]
    )
    await _notify_reporter(
        context,
        item,
        "✅ Ваша жалоба принята. К нарушителю применены меры: "
        f"{applied_labels}.",
    )


async def handle_complaint_action(
    query, action: str, payload: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    if action not in ("toggle", "apply", "ban", "accept", "reject"):
        await query.answer()
        return

    # --- Мультивыбор действий (toggle) ---
    if action == "toggle":
        complaint_id, _, act = payload.partition(":")
        if act not in COMPLAINT_ACTION_LABELS:
            await query.answer("Неизвестное действие.", show_alert=True)
            return
        item = complaints.get(complaint_id)
        if item is None:
            await query.answer("Жалоба не найдена.", show_alert=True)
            return
        if item.get("status") != "pending" or complaint_id in complaint_in_progress:
            await query.answer("Жалоба уже обработана.", show_alert=True)
            return
        if not item.get("offender_id"):
            await query.answer(
                "ID нарушителя неизвестен — действия с ним недоступны.",
                show_alert=True,
            )
            return
        _register_complaint_message(item, _callback_message_key(query))
        selected = [
            a
            for a in (item.get("selected_actions") or [])
            if a in COMPLAINT_ACTION_LABELS
        ]
        if act in selected:
            selected.remove(act)
            toast = "Действие убрано"
        else:
            selected.append(act)
            toast = "Действие выбрано"
        item["selected_actions"] = selected
        state.save()
        await query.answer(toast)
        await _sync_complaint_messages(
            context, complaint_id, item, with_keyboard=True
        )
        return

    complaint_id = payload
    item = complaints.get(complaint_id)
    if item is None:
        await query.answer("Жалоба не найдена.", show_alert=True)
        return
    if item.get("status") != "pending" or complaint_id in complaint_in_progress:
        await query.answer("Жалоба уже обработана.", show_alert=True)
        return

    _register_complaint_message(item, _callback_message_key(query))
    admin_id = query.from_user.id
    if action == "reject":
        await query.answer()
        reporter_id = item.get("reporter_id")
        await _begin_rejection_prompt(
            query,
            context,
            {
                "kind": "complaint",
                "key": _callback_message_key(query),
                "complaint_id": complaint_id,
                "user_id": reporter_id if isinstance(reporter_id, int) else 0,
                "base_text": complaint_admin_text(item),
            },
        )
        return

    if action == "accept":
        await query.answer()
        item["status"] = "accepted"
        item["action"] = "none"
        item["selected_actions"] = []
        item["processed_by"] = admin_id
        item["processed_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        state.save()
        await _sync_complaint_messages(
            context,
            complaint_id,
            item,
            "✅ <b>Жалоба принята</b> (без действий с нарушителем)",
            with_keyboard=False,
        )
        await _notify_reporter(
            context, item, "✅ Ваша жалоба принята. Спасибо за обращение."
        )
        return

    if action == "apply":
        selected = [
            a
            for a in (item.get("selected_actions") or [])
            if a in COMPLAINT_ACTION_LABELS
        ]
        if not selected:
            await query.answer(
                "Сначала выберите хотя бы одно действие кнопками ниже.",
                show_alert=True,
            )
            return
        if not item.get("offender_id"):
            await query.answer(
                "ID нарушителя неизвестен — действия с ним недоступны.",
                show_alert=True,
            )
            return
        await query.answer()
        complaint_in_progress.add(complaint_id)
        try:
            results: list[tuple[str, bool, str]] = []
            for act in selected:
                ok, message = await _apply_complaint_action(context, item, act)
                results.append((act, ok, message))
        finally:
            complaint_in_progress.discard(complaint_id)
        await _finalize_complaint_application(
            context, query, complaint_id, item, results, admin_id
        )
        return

    # --- Сумісність зі старими кнопками «Забанить в чате» ---
    if action == "ban":
        if not item.get("offender_id"):
            await query.answer(
                "ID нарушителя неизвестен — заблокируйте вручную.", show_alert=True
            )
            return
        await query.answer()
        complaint_in_progress.add(complaint_id)
        try:
            ok, message = await _apply_complaint_action(context, item, "ban")
        finally:
            complaint_in_progress.discard(complaint_id)
        await _finalize_complaint_application(
            context, query, complaint_id, item, [("ban", ok, message)], admin_id
        )
        return


async def _notify_reporter(context: ContextTypes.DEFAULT_TYPE, item: dict, text: str) -> None:
    reporter_id = item.get("reporter_id")
    if not isinstance(reporter_id, int):
        return
    try:
        await context.bot.send_message(chat_id=reporter_id, text=text)
    except TelegramError as exc:
        logger.warning("Не вдалося повідомити заявника %s: %s", reporter_id, exc)


# ---------------------------------------------------------------------------
# «Потерпеть»: задания, сессии, достижения
# ---------------------------------------------------------------------------

ACHIEVEMENT_TYPE_LABELS = {
    "time": "Время терпения",
    "tasks": "Количество заданий",
    "streak": "Серия дней",
    "manual": "Вручную",
}


def get_user_stats(user_id: int) -> dict:
    return user_stats.setdefault(
        str(user_id),
        {
            "total_patience_seconds": 0,
            "sessions_count": 0,
            "completed_total": 0,
            "completed_by_level": {},
            "last_session_date": None,
            "streak_days": 0,
        },
    )


def format_duration(seconds: int | float) -> str:
    total = max(0, int(seconds))
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    parts: list[str] = []
    if hours:
        parts.append(f"{hours} ч")
    if minutes:
        parts.append(f"{minutes} мин")
    if secs or not parts:
        parts.append(f"{secs} сек")
    return " ".join(parts)


def achievement_condition_text(ach: dict) -> str:
    ctype = ach.get("condition_type", "manual")
    threshold = int(ach.get("threshold") or 0)
    if ctype == "time":
        return f"время терпения не менее {threshold} мин"
    if ctype == "tasks":
        return f"выполнить {threshold} заданий"
    if ctype == "streak":
        return f"серия из {threshold} дней подряд"
    return "выдаётся администратором"


def catalog_url() -> str | None:
    override = os.getenv("TASKS_CATALOG_URL", "").strip()
    if override:
        return override
    if CHAT_ID is None or TOPIC_ID_TASKS is None:
        return None
    if isinstance(CHAT_ID, int):
        raw = str(abs(CHAT_ID))
        internal = raw[3:] if raw.startswith("100") and len(raw) > 3 else raw
        return f"https://t.me/c/{internal}/{TOPIC_ID_TASKS}"
    if isinstance(CHAT_ID, str) and CHAT_ID.startswith("@"):
        return f"https://t.me/{CHAT_ID[1:]}/{TOPIC_ID_TASKS}"
    return None


def patience_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("📚 Каталог заданий", callback_data="wait:catalog")],
            [
                InlineKeyboardButton("🎯 Дай задание", callback_data="wait:give"),
                InlineKeyboardButton("🏆 Достижения", callback_data="wait:achievements"),
            ],
        ]
    )


def patience_menu_text() -> str:
    return "⏳ <b>Потерпеть</b>\n\nВыберите раздел:"


def patience_level_keyboard() -> InlineKeyboardMarkup:
    row = [
        InlineKeyboardButton(str(level), callback_data=f"wait:level:{level}")
        for level in range(MIN_TASK_LEVEL, MAX_TASK_LEVEL + 1)
    ]
    return InlineKeyboardMarkup(
        [row, [InlineKeyboardButton("⬅️ Назад", callback_data="wait:open")]]
    )


def sorted_tasks() -> list[dict]:
    return sorted(
        tasks.values(),
        key=lambda t: (
            int(t.get("level", 1)),
            str(t.get("created_at", "")),
            str(t.get("id", "")),
        ),
    )


def sorted_achievements() -> list[dict]:
    return sorted(
        achievements.values(),
        key=lambda a: (str(a.get("created_at", "")), str(a.get("id", ""))),
    )


def pick_task_for_session(session: dict) -> tuple[dict, int] | None:
    """Вибрати завдання для поточного рівня; іноді — із сусіднього рівня."""

    def candidates(level: int) -> list[dict]:
        return [
            t for t in tasks.values() if int(t.get("level", 1)) == int(level)
        ]

    level = int(session.get("level", 1))
    current = candidates(level)
    used_map: dict = session.setdefault("used", {})

    if not current:
        # Поточний рівень порожній — шукаємо сусідній, де є завдання.
        for neighbor in (level - 1, level + 1, level - 2, level + 2):
            if MIN_TASK_LEVEL <= neighbor <= MAX_TASK_LEVEL and candidates(neighbor):
                level = neighbor
                current = candidates(level)
                break
        if not current:
            return None

    used = list(used_map.get(str(level), []))
    unused = [t for t in current if t.get("id") not in used]

    if not unused:
        # Усі завдання рівня використані — починаємо коло заново.
        used_map[str(level)] = []
        used = []
        # Іноді беремо завдання із сусіднього рівня (25%).
        if random.random() < 0.25:
            neighbors = [
                lvl
                for lvl in (level - 1, level + 1)
                if MIN_TASK_LEVEL <= lvl <= MAX_TASK_LEVEL and candidates(lvl)
            ]
            if neighbors:
                neighbor = random.choice(neighbors)
                n_used = list(used_map.get(str(neighbor), []))
                n_candidates = candidates(neighbor)
                n_unused = [t for t in n_candidates if t.get("id") not in n_used]
                if not n_unused:
                    used_map[str(neighbor)] = []
                    n_unused = n_candidates
                task = random.choice(n_unused)
                used_map.setdefault(str(neighbor), []).append(task["id"])
                return task, neighbor
        unused = current

    task = random.choice(unused)
    used_map.setdefault(str(level), []).append(task["id"])
    return task, level


async def send_next_patience_task(context: ContextTypes.DEFAULT_TYPE, session: dict) -> None:
    picked = pick_task_for_session(session)
    if picked is None:
        # Завдань немає — завершуємо сесію з нульовим результатом.
        user_id = session.get("user_id")
        chat_id = session.get("chat_id")
        thread_id = session.get("thread_id")
        if isinstance(user_id, int):
            patience_sessions.pop(user_id, None)
            state.save()
        text = "😔 Задания закончились. Сессия завершена."
        await _send_patience_message(context, chat_id, thread_id, text)
        return

    task, task_level = picked
    session["last_task_id"] = task.get("id")
    session["last_task_level"] = task_level
    session["last_task_message_id"] = None
    text = (
        "🎯 <b>Задание</b>\n"
        f"Уровень: <b>{task_level}</b>\n\n"
        f"{html.escape(str(task.get('text', '')))}"
    )
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("⏭ Пропустить", callback_data="wait:skip"),
                InlineKeyboardButton("➡️ Следующее", callback_data="wait:next"),
            ],
            [InlineKeyboardButton("🏁 Завершить", callback_data="wait:finish")],
        ]
    )
    msg = await _send_patience_message(
        context,
        session.get("chat_id"),
        session.get("thread_id"),
        text,
        reply_markup=keyboard,
    )
    if msg is not None:
        session["last_task_message_id"] = getattr(msg, "message_id", None)
    state.save()


async def _send_patience_message(
    context: ContextTypes.DEFAULT_TYPE,
    chat_id,
    thread_id: int | None,
    text: str,
    *,
    parse_mode: str | None = ParseMode.HTML,
    reply_markup: InlineKeyboardMarkup | None = None,
):
    kwargs: dict = {"chat_id": chat_id, "text": text}
    if thread_id is not None:
        kwargs["message_thread_id"] = thread_id
    if parse_mode:
        kwargs["parse_mode"] = parse_mode
    if reply_markup is not None:
        kwargs["reply_markup"] = reply_markup
    return await context.bot.send_message(**kwargs)


def evaluate_achievements(user_id: int) -> list[dict]:
    stats = get_user_stats(user_id)
    earned = user_achievements.setdefault(str(user_id), {})
    new_achievements: list[dict] = []
    for ach in sorted_achievements():
        if ach.get("id") in earned:
            continue
        ctype = ach.get("condition_type", "manual")
        threshold = int(ach.get("threshold") or 0)
        ok = False
        if ctype == "time":
            ok = int(stats.get("total_patience_seconds", 0)) >= threshold * 60
        elif ctype == "tasks":
            ok = int(stats.get("completed_total", 0)) >= threshold
        elif ctype == "streak":
            ok = int(stats.get("streak_days", 0)) >= threshold
        if ok:
            earned[ach["id"]] = {
                "earned_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "source": "auto",
            }
            new_achievements.append(ach)
    return new_achievements


async def finish_patience_session(
    context: ContextTypes.DEFAULT_TYPE, user_id: int, session: dict
) -> None:
    elapsed = max(0, int(time.time() - float(session.get("started_at", time.time()))))
    completed: dict = session.get("completed_by_level") or {}
    total_completed = sum(int(v) for v in completed.values())

    stats = get_user_stats(user_id)
    stats["total_patience_seconds"] = int(stats.get("total_patience_seconds", 0)) + elapsed
    stats["sessions_count"] = int(stats.get("sessions_count", 0)) + 1
    stats["completed_total"] = int(stats.get("completed_total", 0)) + total_completed
    cbl = stats.setdefault("completed_by_level", {})
    for lvl, cnt in completed.items():
        cbl[str(lvl)] = int(cbl.get(str(lvl), 0)) + int(cnt)

    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    yesterday = (now.date() - timedelta(days=1)).isoformat()
    last_date = stats.get("last_session_date")
    if last_date == today:
        pass
    elif last_date == yesterday:
        stats["streak_days"] = int(stats.get("streak_days", 0)) + 1
    else:
        stats["streak_days"] = 1
    stats["last_session_date"] = today

    new_achievements = evaluate_achievements(user_id)
    state.save()

    lines = [
        "🏁 <b>Сессия завершена!</b>",
        "",
        f"⏱ Время: <b>{format_duration(elapsed)}</b>",
        f"✅ Выполнено заданий: <b>{total_completed}</b>",
    ]
    if completed:
        lines.append("По уровням:")
        for lvl in sorted(completed, key=lambda x: int(x)):
            if int(completed[lvl]) > 0:
                lines.append(f"• Уровень {lvl}: {int(completed[lvl])}")
    else:
        lines.append("По уровням: выполненных заданий нет")
    if int(session.get("skipped", 0)) > 0:
        lines.append(f"⏭ Пропущено: {int(session['skipped'])}")
    if new_achievements:
        lines.append("")
        lines.append("🏆 <b>Новые достижения:</b>")
        for ach in new_achievements:
            lines.append(
                f"• <b>{html.escape(str(ach.get('name', '')))}</b> — "
                f"{html.escape(str(ach.get('description', '')))}"
            )

    await _send_patience_message(
        context,
        session.get("chat_id"),
        session.get("thread_id"),
        "\n".join(lines),
    )


async def process_level_command(
    context: ContextTypes.DEFAULT_TYPE,
    user,
    message,
    delta: int,
    mode: str,
) -> None:
    session = patience_sessions.get(user.id)
    if session is None:
        if mode == "dm":
            await message.reply_text(
                "Сначала начните сессию: «🎯 Дай задание» (кнопка «Терпеть» в /start)."
            )
        return

    if session.get("mode") != mode:
        if mode == "dm":
            await message.reply_text(
                "Ваша сессия начата в чате — изменить уровень можно там, в теме «потерпеть»."
            )
        return

    chat_id = getattr(getattr(message, "chat", None), "id", None)
    thread_id = getattr(message, "message_thread_id", None)
    if mode == "chat":
        if session.get("chat_id") != chat_id:
            return
        if session.get("thread_id") is not None and thread_id != session.get("thread_id"):
            return

    old_level = int(session.get("level", MIN_TASK_LEVEL))
    new_level = max(MIN_TASK_LEVEL, min(MAX_TASK_LEVEL, old_level + delta))
    session["level"] = new_level
    state.save()
    text = f"🎚 Уровень изменён: <b>{new_level}</b>. Следующие задания будут этого уровня."
    if mode == "dm":
        await message.reply_text(text, parse_mode=ParseMode.HTML)
    else:
        await context.bot.send_message(
            chat_id=chat_id,
            message_thread_id=thread_id,
            text=text,
            parse_mode=ParseMode.HTML,
        )


def _session_for_query(query) -> dict | None:
    user_id = query.from_user.id if query.from_user else None
    if user_id is None:
        return None
    session = patience_sessions.get(user_id)
    if not session:
        return None
    msg = query.message
    chat_id = getattr(getattr(msg, "chat", None), "id", None)
    if session.get("chat_id") != chat_id:
        return None
    if session.get("mode") == "chat":
        thread_id = getattr(msg, "message_thread_id", None)
        if session.get("thread_id") is not None and thread_id != session.get("thread_id"):
            return None
    return session


async def handle_patience_callback(
    query, action: str, payload: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    user = query.from_user
    if not user:
        await query.answer()
        return
    user_id = user.id

    if action in ("open", "menu"):
        is_private = getattr(getattr(query.message, "chat", None), "type", None) == "private"
        if is_private and not await is_chat_member(context, user_id):
            await query.answer(
                "Раздел «Терпеть» доступен только участникам чата.", show_alert=True
            )
            return
        await query.answer()
        text = patience_menu_text()
        keyboard = patience_menu_keyboard()
        try:
            await query.edit_message_text(
                text, parse_mode=ParseMode.HTML, reply_markup=keyboard
            )
        except TelegramError:
            await query.message.reply_text(
                text, parse_mode=ParseMode.HTML, reply_markup=keyboard
            )
        return

    if action == "catalog":
        await query.answer()
        url = catalog_url()
        if not url:
            await query.message.reply_text(
                "📚 Каталог заданий пока не настроен. Администратору нужно указать "
                "TOPIC_ID_TASKS (или TASKS_CATALOG_URL)."
            )
            return
        await query.message.reply_text(f"📚 Каталог заданий: {url}")
        return

    if action == "achievements":
        await query.answer()
        stats = get_user_stats(user_id)
        earned = user_achievements.get(str(user_id), {})
        lines = [
            "🏆 <b>Достижения</b>",
            "",
            f"⏱ Всего времени терпения: <b>{format_duration(stats.get('total_patience_seconds', 0))}</b>",
            f"✅ Выполнено заданий: <b>{int(stats.get('completed_total', 0))}</b>",
            f"🔥 Серия дней: <b>{int(stats.get('streak_days', 0))}</b>",
            "",
            "<b>Полученные:</b>",
        ]
        earned_lines: list[str] = []
        available_lines: list[str] = []
        for ach in sorted_achievements():
            name = html.escape(str(ach.get("name", "")))
            desc = html.escape(str(ach.get("description", "")))
            if ach.get("id") in earned:
                date = str(earned[ach["id"]].get("earned_at", ""))[:10]
                earned_lines.append(
                    f"✅ <b>{name}</b> — {desc}" + (f" <i>({date})</i>" if date else "")
                )
            else:
                available_lines.append(
                    f"🔒 <b>{name}</b> — {desc} <i>({html.escape(achievement_condition_text(ach))})</i>"
                )
        lines += earned_lines or ["— пока нет"]
        lines += ["", "<b>Доступные:</b>"]
        lines += available_lines or ["— нет"]
        await query.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)
        return

    if action == "give":
        is_private = getattr(getattr(query.message, "chat", None), "type", None) == "private"
        if is_private and not await is_chat_member(context, user_id):
            await query.answer(
                "Раздел «Терпеть» доступен только участникам чата.", show_alert=True
            )
            return
        if user_id in patience_sessions:
            await query.answer(
                "У вас уже есть активная сессия. Завершите её кнопкой «🏁 Завершить».",
                show_alert=True,
            )
            return
        if not tasks:
            await query.answer(
                "Заданий пока нет — администратор ещё не добавил задания.", show_alert=True
            )
            return
        await query.answer()
        text = "🎯 Выберите уровень сложности для сессии:"
        keyboard = patience_level_keyboard()
        try:
            await query.edit_message_text(text, reply_markup=keyboard)
        except TelegramError:
            await query.message.reply_text(text, reply_markup=keyboard)
        return

    if action == "level":
        try:
            level = int(payload)
        except (TypeError, ValueError):
            await query.answer("Некорректный уровень.", show_alert=True)
            return
        if level < MIN_TASK_LEVEL or level > MAX_TASK_LEVEL:
            await query.answer("Некорректный уровень.", show_alert=True)
            return
        if user_id in patience_sessions:
            await query.answer("У вас уже есть активная сессия.", show_alert=True)
            return
        if not tasks:
            await query.answer("Заданий пока нет.", show_alert=True)
            return
        await query.answer()
        msg = query.message
        chat = getattr(msg, "chat", None)
        mode = "dm" if getattr(chat, "type", None) == "private" else "chat"
        thread_id = None
        if mode == "chat":
            thread_id = getattr(msg, "message_thread_id", None)
            if thread_id is None:
                thread_id = TOPIC_ID_PATIENCE
        session = {
            "user_id": user_id,
            "mode": mode,
            "chat_id": getattr(chat, "id", user_id),
            "thread_id": thread_id,
            "level": level,
            "started_at": time.time(),
            "used": {},
            "completed_by_level": {},
            "skipped": 0,
            "last_task_id": None,
            "last_task_level": None,
            "last_task_message_id": None,
        }
        patience_sessions[user_id] = session
        state.save()
        try:
            await query.edit_message_text(
                f"🎯 Уровень <b>{level}</b>. Сессия начата!", parse_mode=ParseMode.HTML
            )
        except TelegramError:
            pass
        await send_next_patience_task(context, session)
        return

    if action in ("next", "skip", "finish"):
        session = _session_for_query(query)
        if session is None:
            await query.answer(
                "У вас нет активной сессии в этом чате (или она уже завершена).",
                show_alert=True,
            )
            return
        await query.answer()
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except TelegramError:
            pass

        if action == "finish":
            patience_sessions.pop(user_id, None)
            state.save()
            await finish_patience_session(context, user_id, session)
            return

        if action == "next":
            lvl_key = str(session.get("last_task_level") or session.get("level", 1))
            completed = session.setdefault("completed_by_level", {})
            completed[lvl_key] = int(completed.get(lvl_key, 0)) + 1
        else:
            session["skipped"] = int(session.get("skipped", 0)) + 1
        state.save()
        await send_next_patience_task(context, session)
        return

    await query.answer()


async def handle_group_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Реакція в чаті: лише в темі TOPIC_ID_PATIENCE на «потерпеть» та +уровень/-уровень."""
    message = update.effective_message
    user = update.effective_user
    if not message or not user or not message.text:
        return
    chat = message.chat
    if getattr(chat, "type", None) == "private":
        return
    if TOPIC_ID_PATIENCE is None:
        return
    thread_id = getattr(message, "message_thread_id", None)
    if thread_id != TOPIC_ID_PATIENCE:
        return

    text = message.text.strip().lower()
    bot_username = (context.bot.username or "").lower()
    is_wait = bool(re.fullmatch(r"потерпеть[!?.]*", text))
    if bot_username:
        is_wait = is_wait or bool(
            re.fullmatch(rf"@{re.escape(bot_username)}\s+потерпеть[!?.]*", text)
        )
    if is_wait:
        await context.bot.send_message(
            chat_id=chat.id,
            message_thread_id=thread_id,
            text=patience_menu_text(),
            parse_mode=ParseMode.HTML,
            reply_markup=patience_menu_keyboard(),
        )
        return

    if text in ("+уровень", "-уровень"):
        await process_level_command(
            context, user, message, 1 if text == "+уровень" else -1, "chat"
        )


def admin_tasks_menu_text() -> str:
    return (
        "🎯 <b>Задания для «Потерпеть»</b>\n\n"
        f"Всего заданий: <b>{len(tasks)}</b>\n"
        f"Уровни сложности: <b>{MIN_TASK_LEVEL}–{MAX_TASK_LEVEL}</b>\n"
        "Каталог: «📚 Каталог заданий» в теме "
        f"<code>TOPIC_ID_TASKS</code> = <code>{TOPIC_ID_TASKS}</code>."
    )


def admin_tasks_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("➕ Добавить задание", callback_data="admin:task_add")],
            [InlineKeyboardButton("📋 Список заданий", callback_data="admin:task_list")],
            [InlineKeyboardButton("🗑 Удалить задание", callback_data="admin:task_delete")],
        ]
    )


def admin_achievements_menu_text() -> str:
    return (
        "🏆 <b>Достижения</b>\n\n"
        f"Всего достижений: <b>{len(achievements)}</b>\n"
        "Автоматические условия: время терпения, количество заданий, серия дней. "
        "Также можно выдавать достижения вручную."
    )


def admin_achievements_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("➕ Добавить достижение", callback_data="admin:ach_add")],
            [InlineKeyboardButton("📋 Список достижений", callback_data="admin:ach_list")],
            [InlineKeyboardButton("🎁 Выдать достижение", callback_data="admin:ach_grant")],
            [InlineKeyboardButton("🗑 Удалить достижение", callback_data="admin:ach_delete")],
        ]
    )


def tasks_list_text() -> str:
    items = sorted_tasks()
    if not items:
        return "🎯 Заданий пока нет."
    lines = [f"🎯 <b>Задания</b> (всего {len(items)}):", ""]
    for idx, task in enumerate(items, start=1):
        text = " ".join(str(task.get("text", "")).split())
        if len(text) > 100:
            text = text[:100] + "…"
        cat = "✅" if task.get("catalog_message_id") else "—"
        lines.append(
            f"{idx}. <b>[Уровень {int(task.get('level', 1))}]</b> {html.escape(text)} "
            f"<i>(каталог: {cat})</i>"
        )
    return "\n".join(lines)


def achievements_list_text() -> str:
    items = sorted_achievements()
    if not items:
        return "🏆 Достижений пока нет."
    lines = [f"🏆 <b>Достижения</b> (всего {len(items)}):", ""]
    for idx, ach in enumerate(items, start=1):
        lines.append(
            f"{idx}. <b>{html.escape(str(ach.get('name', '')))}</b> — "
            f"{html.escape(str(ach.get('description', '')))} "
            f"<i>({html.escape(achievement_condition_text(ach))})</i>"
        )
    return "\n".join(lines)


async def publish_task_to_catalog(
    context: ContextTypes.DEFAULT_TYPE, task: dict
) -> tuple[bool, str | None]:
    if CHAT_ID is None or TOPIC_ID_TASKS is None:
        return False, "не настроены CHAT_ID и/или TOPIC_ID_TASKS"
    try:
        msg = await context.bot.send_message(
            chat_id=CHAT_ID,
            message_thread_id=TOPIC_ID_TASKS,
            text=f"{int(task.get('level', 1))}. {task.get('text', '')}",
            disable_web_page_preview=True,
        )
    except TelegramError as exc:
        logger.warning("Не вдалося опублікувати завдання в каталог: %s", exc)
        return False, str(exc)
    task["catalog_message_id"] = getattr(msg, "message_id", None)
    return True, None


async def remove_task_catalog_message(
    context: ContextTypes.DEFAULT_TYPE, task: dict
) -> None:
    message_id = task.get("catalog_message_id")
    if not message_id or CHAT_ID is None or TOPIC_ID_TASKS is None:
        return
    try:
        await context.bot.delete_message(chat_id=CHAT_ID, message_id=int(message_id))
    except TelegramError as exc:
        logger.warning("Не вдалося видалити повідомлення каталогу: %s", exc)


def save_new_achievement(flow: dict) -> dict:
    achievement_id = uuid.uuid4().hex[:10]
    ach = {
        "id": achievement_id,
        "name": flow.get("name", "").strip(),
        "description": flow.get("description", "").strip(),
        "condition_type": flow.get("condition_type", "manual"),
        "threshold": int(flow.get("threshold") or 0),
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    achievements[achievement_id] = ach
    state.save()
    return ach


def resolve_grant_user(raw: str) -> int | None:
    raw = raw.strip()
    if re.fullmatch(r"\d{5,}", raw):
        return int(raw)
    match = re.fullmatch(r"@?([A-Za-z][A-Za-z0-9_]{3,31})", raw)
    if match:
        uid, _, _ = find_known_user_by_username(match.group(1))
        return uid
    return None


async def handle_admin_callback(
    query, action: str, payload: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    admin_id = query.from_user.id
    msg = query.message

    async def reply(text: str, **kwargs):
        if parse := kwargs.pop("parse_mode", None):
            kwargs["parse_mode"] = parse
        return await msg.reply_text(text, **kwargs)

    if action == "flow_cancel":
        admin_flows.pop(admin_id, None)
        await query.answer("Отменено.")
        try:
            await query.edit_message_text("❌ Действие отменено.")
        except TelegramError:
            pass
        return

    if action == "tasks_menu":
        await query.answer()
        await reply(
            admin_tasks_menu_text(),
            parse_mode=ParseMode.HTML,
            reply_markup=admin_tasks_menu_keyboard(),
        )
        return

    if action == "ach_menu":
        await query.answer()
        await reply(
            admin_achievements_menu_text(),
            parse_mode=ParseMode.HTML,
            reply_markup=admin_achievements_menu_keyboard(),
        )
        return

    if action == "task_list":
        await query.answer()
        await reply(tasks_list_text(), parse_mode=ParseMode.HTML)
        return

    if action == "task_add":
        await query.answer()
        admin_flows[admin_id] = {"type": "task_add", "step": "text"}
        await reply(
            "✏️ Отправьте текст нового задания одним сообщением (до 3000 символов).\n"
            "Чтобы отменить — /cancel.",
        )
        return

    if action == "task_delete":
        if not tasks:
            await query.answer("Заданий нет.", show_alert=True)
            return
        await query.answer()
        admin_flows[admin_id] = {"type": "task_delete", "step": "index"}
        await reply(
            tasks_list_text() + "\n\nОтправьте номер задания для удаления (или /cancel).",
            parse_mode=ParseMode.HTML,
        )
        return

    if action == "task_level":
        flow = admin_flows.get(admin_id)
        if not flow or flow.get("type") != "task_add" or flow.get("step") != "level":
            await query.answer("Сессия добавления устарела. Начните заново.", show_alert=True)
            return
        try:
            level = int(payload)
        except (TypeError, ValueError):
            level = 0
        if level < MIN_TASK_LEVEL or level > MAX_TASK_LEVEL:
            await query.answer("Некорректный уровень.", show_alert=True)
            return
        task_id = uuid.uuid4().hex[:10]
        task = {
            "id": task_id,
            "text": flow.get("text", "").strip(),
            "level": level,
            "catalog_message_id": None,
            "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        tasks[task_id] = task
        state.save()
        admin_flows.pop(admin_id, None)
        await query.answer("Задание сохранено.")
        try:
            await query.edit_message_text(f"✅ Уровень выбран: {level}. Задание сохранено.")
        except TelegramError:
            pass
        ok, error = await publish_task_to_catalog(context, task)
        if ok:
            state.save()
            await reply(
                f"✅ Задание добавлено (уровень {level}) и опубликовано в каталоге."
            )
        else:
            await reply(
                "⚠️ Задание сохранено, но не опубликовано в каталоге: "
                f"<code>{html.escape(str(error))}</code>.\n"
                "Проверьте CHAT_ID и TOPIC_ID_TASKS.",
                parse_mode=ParseMode.HTML,
            )
        return

    if action == "ach_list":
        await query.answer()
        await reply(achievements_list_text(), parse_mode=ParseMode.HTML)
        return

    if action == "ach_add":
        await query.answer()
        admin_flows[admin_id] = {"type": "ach_add", "step": "name"}
        await reply(
            "🏆 Введите название достижения одним сообщением (до 100 символов).\n"
            "Чтобы отменить — /cancel."
        )
        return

    if action == "ach_type":
        flow = admin_flows.get(admin_id)
        if not flow or flow.get("type") != "ach_add" or flow.get("step") != "type":
            await query.answer("Сессия добавления устарела. Начните заново.", show_alert=True)
            return
        if payload not in ACHIEVEMENT_TYPE_LABELS:
            await query.answer("Некорректный тип.", show_alert=True)
            return
        flow["condition_type"] = payload
        if payload == "manual":
            ach = save_new_achievement(flow)
            admin_flows.pop(admin_id, None)
            await query.answer("Достижение сохранено.")
            try:
                await query.edit_message_text(
                    f"✅ Достижение «{ach['name']}» сохранено (выдаётся вручную)."
                )
            except TelegramError:
                pass
            await reply("✅ Достижение добавлено.")
            return
        flow["step"] = "threshold"
        await query.answer()
        unit = {
            "time": "минутах (например, 60)",
            "tasks": "количестве выполненных заданий (например, 10)",
            "streak": "днях подряд (например, 3)",
        }[payload]
        try:
            await query.edit_message_text(
                f"Введите порог в {unit}. Отправьте одно число."
            )
        except TelegramError:
            await reply(f"Введите порог в {unit}. Отправьте одно число.")
        return

    if action == "ach_delete":
        if not achievements:
            await query.answer("Достижений нет.", show_alert=True)
            return
        await query.answer()
        admin_flows[admin_id] = {"type": "ach_delete", "step": "index"}
        await reply(
            achievements_list_text()
            + "\n\nОтправьте номер достижения для удаления (или /cancel).",
            parse_mode=ParseMode.HTML,
        )
        return

    if action == "ach_grant":
        if not achievements:
            await query.answer("Достижений нет.", show_alert=True)
            return
        await query.answer()
        admin_flows[admin_id] = {"type": "ach_grant", "step": "user"}
        await reply(
            "🎁 Отправьте ID или @username пользователя, которому нужно выдать достижение.\n"
            "Чтобы отменить — /cancel."
        )
        return

    await query.answer()


async def handle_admin_flow_text(
    update: Update, context: ContextTypes.DEFAULT_TYPE, text: str
) -> bool:
    """Обробка текстових кроків адмін-флоу. Повертає True, якщо текст поглинуто."""
    message = update.effective_message
    user = update.effective_user
    flow = admin_flows.get(user.id)
    if not flow:
        return False
    typ = flow.get("type")
    step = flow.get("step")
    raw = text.strip()

    if typ == "story_edit":
        if not raw:
            await message.reply_text("❌ Текст истории не может быть пустым.")
            return True
        parts = flow.setdefault("parts", [])
        if len(parts) >= MAX_STORY_PARTS:
            await message.reply_text(
                f"❌ Достигнут лимит частей ({MAX_STORY_PARTS}). Нажмите «Готово»."
            )
            return True
        parts.append(text)
        await message.reply_text(
            f"📝 Часть {len(parts)} принята. Отправьте следующую часть или нажмите «Готово».",
            reply_markup=InlineKeyboardMarkup(
                [
                    [InlineKeyboardButton("✅ Готово", callback_data="stories:edit_done")],
                    [InlineKeyboardButton("❌ Отмена", callback_data="admin:flow_cancel")],
                ]
            ),
        )
        return True

    if typ == "task_add" and step == "text":
        if not raw:
            await message.reply_text("❌ Текст задания не может быть пустым.")
            return True
        if len(raw) > 3000:
            await message.reply_text("❌ Текст задания слишком длинный (максимум 3000 символов).")
            return True
        flow["text"] = raw
        flow["step"] = "level"
        await message.reply_text(
            "Выберите уровень сложности задания:",
            reply_markup=InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            str(lvl), callback_data=f"admin:task_level:{lvl}"
                        )
                        for lvl in range(MIN_TASK_LEVEL, MAX_TASK_LEVEL + 1)
                    ],
                    [InlineKeyboardButton("❌ Отмена", callback_data="admin:flow_cancel")],
                ]
            ),
        )
        return True

    if typ == "task_delete" and step == "index":
        items = sorted_tasks()
        try:
            idx = int(raw)
            if idx < 1 or idx > len(items):
                raise ValueError
        except ValueError:
            await message.reply_text(
                f"❌ Введите номер задания от 1 до {len(items)} или /cancel."
            )
            return True
        task = items[idx - 1]
        await remove_task_catalog_message(context, task)
        tasks.pop(task.get("id"), None)
        admin_flows.pop(user.id, None)
        state.save()
        await message.reply_text(
            f"✅ Задание №{idx} удалено (вместе с сообщением каталога, если оно было)."
        )
        return True

    if typ == "ach_add":
        if step == "name":
            if not raw or len(raw) > 100:
                await message.reply_text("❌ Название должно быть от 1 до 100 символов.")
                return True
            flow["name"] = raw
            flow["step"] = "description"
            await message.reply_text(
                "Теперь отправьте описание достижения (до 500 символов)."
            )
            return True
        if step == "description":
            if not raw or len(raw) > 500:
                await message.reply_text("❌ Описание должно быть от 1 до 500 символов.")
                return True
            flow["description"] = raw
            flow["step"] = "type"
            await message.reply_text(
                "Выберите условие получения достижения:",
                reply_markup=InlineKeyboardMarkup(
                    [
                        [
                            InlineKeyboardButton(
                                "⏱ Время терпения", callback_data="admin:ach_type:time"
                            )
                        ],
                        [
                            InlineKeyboardButton(
                                "✅ Кол-во заданий", callback_data="admin:ach_type:tasks"
                            ),
                            InlineKeyboardButton(
                                "🔥 Серия дней", callback_data="admin:ach_type:streak"
                            ),
                        ],
                        [
                            InlineKeyboardButton(
                                "🎁 Вручную", callback_data="admin:ach_type:manual"
                            )
                        ],
                        [InlineKeyboardButton("❌ Отмена", callback_data="admin:flow_cancel")],
                    ]
                ),
            )
            return True
        if step == "threshold":
            try:
                threshold = int(raw)
                if threshold <= 0:
                    raise ValueError
            except ValueError:
                await message.reply_text("❌ Введите положительное целое число или /cancel.")
                return True
            flow["threshold"] = threshold
            ach = save_new_achievement(flow)
            admin_flows.pop(user.id, None)
            await message.reply_text(
                f"✅ Достижение «{ach['name']}» добавлено "
                f"({achievement_condition_text(ach)})."
            )
            return True

    if typ == "ach_delete" and step == "index":
        items = sorted_achievements()
        try:
            idx = int(raw)
            if idx < 1 or idx > len(items):
                raise ValueError
        except ValueError:
            await message.reply_text(
                f"❌ Введите номер достижения от 1 до {len(items)} или /cancel."
            )
            return True
        ach = items[idx - 1]
        aid = ach.get("id")
        achievements.pop(aid, None)
        for earned in user_achievements.values():
            if isinstance(earned, dict):
                earned.pop(aid, None)
        admin_flows.pop(user.id, None)
        state.save()
        await message.reply_text(f"✅ Достижение №{idx} удалено.")
        return True

    if typ == "ach_grant":
        if step == "user":
            target = resolve_grant_user(raw)
            if target is None:
                await message.reply_text(
                    "❌ Не удалось определить пользователя. Отправьте числовой ID "
                    "или @username (пользователь должен быть известен боту) либо /cancel."
                )
                return True
            flow["target_user_id"] = int(target)
            flow["step"] = "ach"
            await message.reply_text(
                achievements_list_text()
                + "\n\nОтправьте номер достижения для выдачи (или /cancel).",
                parse_mode=ParseMode.HTML,
            )
            return True
        if step == "ach":
            items = sorted_achievements()
            try:
                idx = int(raw)
                if idx < 1 or idx > len(items):
                    raise ValueError
            except ValueError:
                await message.reply_text(
                    f"❌ Введите номер достижения от 1 до {len(items)} или /cancel."
                )
                return True
            ach = items[idx - 1]
            target = int(flow.get("target_user_id", 0))
            earned = user_achievements.setdefault(str(target), {})
            if ach.get("id") in earned:
                admin_flows.pop(user.id, None)
                await message.reply_text(
                    f"ℹ️ У пользователя уже есть достижение «{ach['name']}»."
                )
                return True
            earned[ach["id"]] = {
                "earned_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "source": "manual",
            }
            admin_flows.pop(user.id, None)
            state.save()
            await message.reply_text(
                f"✅ Достижение «{ach['name']}» выдано пользователю {target}."
            )
            try:
                await context.bot.send_message(
                    chat_id=target,
                    text=(
                        "🏆 Вам выдано достижение: "
                        f"<b>{html.escape(str(ach['name']))}</b> — "
                        f"{html.escape(str(ach.get('description', '')))}"
                    ),
                    parse_mode=ParseMode.HTML,
                )
            except TelegramError:
                pass
            return True

    await message.reply_text(
        "Пожалуйста, завершите текущее действие кнопками выше или нажмите /cancel."
    )
    return True


def story_full_text(record: dict) -> str:
    text = str(record.get("text", ""))
    if record.get("format") == "signed" and record.get("signature"):
        text += "\n\n" + SIGNATURE_PREFIX + str(record["signature"])
    return text


def story_targets_text(record: dict) -> str:
    targets = []
    if record.get("chat_message_ids"):
        targets.append("чат (тема историй)")
    if record.get("channel_message_ids"):
        targets.append("канал")
    return ", ".join(targets) if targets else "—"


def story_admin_card_text(record: dict, suffix: str = "") -> str:
    text = str(record.get("text", ""))
    if len(text) > 700:
        text = text[:700] + "…"
    signed = (
        f"да — {html.escape(str(record.get('signature')))}"
        if record.get("format") == "signed" and record.get("signature")
        else "нет (анонимно)"
    )
    lines = [
        "📖 <b>История</b>",
        "",
        f"Автор: {record.get('label') or '—'}",
        f"Подпись: {signed}",
        f"Опубликовано: {str(record.get('published_at', ''))[:16].replace('T', ' ')}",
    ]
    if record.get("edited_at"):
        lines.append(
            f"Изменено: {str(record.get('edited_at', ''))[:16].replace('T', ' ')}"
        )
    lines += [
        f"Где опубликовано: {story_targets_text(record)}",
        "",
        "<b>Текст:</b>",
        f"<i>{html.escape(text)}</i>",
    ]
    if suffix:
        lines += ["", suffix]
    return "\n".join(lines)


def story_admin_keyboard(story_id: str, record: dict) -> InlineKeyboardMarkup | None:
    if record.get("status") != "published":
        return None
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    "✏️ Редактировать", callback_data=f"stories:edit:{story_id}"
                ),
                InlineKeyboardButton(
                    "🗑 Удалить", callback_data=f"stories:delete:{story_id}"
                ),
            ]
        ]
    )


def _register_story_card(record: dict, key: str | None) -> None:
    if not key or str(key).startswith("callback:"):
        return
    keys = record.setdefault("admin_message_keys", [])
    if key not in keys:
        keys.append(key)


async def _sync_story_cards(
    context: ContextTypes.DEFAULT_TYPE,
    record: dict,
    suffix: str = "",
) -> None:
    story_id = str(record.get("id", ""))
    text = story_admin_card_text(record, suffix)
    keyboard = story_admin_keyboard(story_id, record)
    for key in list(record.get("admin_message_keys") or []):
        ids = _parse_chat_message_key(str(key))
        if ids is None:
            continue
        chat_id, message_id = ids
        try:
            await context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=keyboard,
            )
        except TelegramError as exc:
            logger.warning(
                "Не вдалося оновити картку історії %s:%s: %s",
                chat_id,
                message_id,
                exc,
            )


async def _delete_story_messages(
    context: ContextTypes.DEFAULT_TYPE,
    record: dict,
    chat_message_ids: list[int] | None = None,
    channel_message_ids: list[int] | None = None,
) -> tuple[int, int, list[str]]:
    errors: list[str] = []
    deleted_chat = 0
    deleted_channel = 0
    chat_id = record.get("chat_id") or CHAT_ID
    channel_id = record.get("channel_id") or CROSSPOST_CHANNEL_ID
    chat_ids = (
        chat_message_ids
        if chat_message_ids is not None
        else (record.get("chat_message_ids") or [])
    )
    channel_ids = (
        channel_message_ids
        if channel_message_ids is not None
        else (record.get("channel_message_ids") or [])
    )
    for message_id in chat_ids:
        if chat_id is None:
            errors.append("CHAT_ID не настроен — сообщения чата не удалены")
            break
        try:
            await context.bot.delete_message(chat_id=chat_id, message_id=int(message_id))
            deleted_chat += 1
        except TelegramError as exc:
            errors.append(f"чат, сообщение {message_id}: {exc}")
    for message_id in channel_ids:
        if channel_id is None:
            errors.append("CROSSPOST_CHANNEL_ID не настроен — сообщения канала не удалены")
            break
        try:
            await context.bot.delete_message(
                chat_id=channel_id, message_id=int(message_id)
            )
            deleted_channel += 1
        except TelegramError as exc:
            errors.append(f"канал, сообщение {message_id}: {exc}")
    return deleted_chat, deleted_channel, errors


async def _publish_edited_story(
    context: ContextTypes.DEFAULT_TYPE, record: dict, new_text: str
) -> tuple[list[int], list[int]]:
    full_text = new_text
    if record.get("format") == "signed" and record.get("signature"):
        full_text += "\n\n" + SIGNATURE_PREFIX + str(record["signature"])

    new_chat: list[int] = []
    new_channel: list[int] = []
    published: list[tuple[int | str, int]] = []
    try:
        if record.get("chat_message_ids"):
            chat_id = record.get("chat_id") or CHAT_ID
            if chat_id is None or TOPIC_ID_STORIES is None:
                raise TelegramError("не настроены CHAT_ID/TOPIC_ID_STORIES для чата")
            msgs = await _send_proposal_to_target(
                context, chat_id, TOPIC_ID_STORIES, "text", full_text, None, None, None
            )
            published.extend(msgs)
            new_chat = [int(mid) for _, mid in msgs]
        if record.get("channel_message_ids"):
            channel_id = record.get("channel_id") or CROSSPOST_CHANNEL_ID
            if channel_id is None:
                raise TelegramError("не настроен CROSSPOST_CHANNEL_ID для канала")
            msgs = await _send_proposal_to_target(
                context, channel_id, None, "text", full_text, None, None, None
            )
            published.extend(msgs)
            new_channel = [int(mid) for _, mid in msgs]
    except TelegramError:
        await _rollback_published(context, published)
        raise
    if not new_chat and not new_channel:
        raise TelegramError("история не привязана ни к чату, ни к каналу")
    return new_chat, new_channel


async def _apply_story_edit(
    context: ContextTypes.DEFAULT_TYPE,
    query,
    story_id: str,
    new_text: str,
) -> None:
    record = published_stories.get(story_id)
    if record is None or record.get("status") != "published":
        await _edit_admin_text(query, "❌ История не найдена или уже удалена.")
        return
    new_text = new_text.strip()
    if not new_text:
        await _edit_admin_text(query, "❌ Текст истории не может быть пустым.")
        return
    try:
        new_chat, new_channel = await _publish_edited_story(context, record, new_text)
    except TelegramError as exc:
        await _edit_admin_text(
            query,
            "❌ <b>Не удалось обновить историю.</b>\n"
            f"<code>{html.escape(str(exc))}</code>\n\n"
            "Старые сообщения не тронуты. Попробуйте ещё раз.",
        )
        return

    old_chat = list(record.get("chat_message_ids") or [])
    old_channel = list(record.get("channel_message_ids") or [])
    _, _, errors = await _delete_story_messages(
        context, record, old_chat, old_channel
    )
    record["chat_message_ids"] = new_chat
    record["channel_message_ids"] = new_channel
    record["text"] = new_text
    record["edited_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    record["status"] = "published"
    state.save()
    suffix = "✅ <b>История обновлена</b>"
    if errors:
        suffix += "\n⚠️ Не всё удалилось: " + "; ".join(html.escape(e) for e in errors)
    await _sync_story_cards(context, record, suffix)
    await _edit_admin_text(
        query,
        "✅ История обновлена и переопубликована.\n"
        f"Направления: {html.escape(story_targets_text(record))}",
    )


async def handle_stories_callback(
    query, action: str, payload: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    admin_id = query.from_user.id

    if action == "menu":
        await query.answer()
        stories = sorted(
            (r for r in published_stories.values() if r.get("status") == "published"),
            key=lambda r: str(r.get("published_at", "")),
            reverse=True,
        )
        overview = "📖 <b>Опубликованные истории</b>"
        if not stories:
            overview += "\n\nОпубликованных историй пока нет."
            await query.message.reply_text(overview, parse_mode=ParseMode.HTML)
            return
        overview += (
            f"\n\nВсего: <b>{len(stories)}</b>\n"
            "Ниже — карточки с кнопками «Редактировать» и «Удалить»."
        )
        await query.message.reply_text(overview, parse_mode=ParseMode.HTML)
        chat_id = query.message.chat.id
        for record in stories[:20]:
            card = await context.bot.send_message(
                chat_id=chat_id,
                text=story_admin_card_text(record),
                parse_mode=ParseMode.HTML,
                reply_markup=story_admin_keyboard(str(record.get("id")), record),
            )
            _register_story_card(record, f"{chat_id}:{card.message_id}")
        if len(stories) > 20:
            await context.bot.send_message(
                chat_id=chat_id,
                text=f"…и ещё {len(stories) - 20} историй.",
            )
        state.save()
        return

    if action == "edit":
        record = published_stories.get(payload)
        if record is None or record.get("status") != "published":
            await query.answer("История не найдена или уже удалена.", show_alert=True)
            return
        await query.answer()
        awaiting_welcome.discard(admin_id)
        awaiting_chat.discard(admin_id)
        pending_rejections.pop(admin_id, None)
        admin_flows[admin_id] = {
            "type": "story_edit",
            "story_id": payload,
            "parts": [],
        }
        await query.message.reply_text(
            "✏️ Отправьте новый текст истории одним или несколькими сообщениями. "
            "Когда закончите — нажмите «✅ Готово».\n"
            "Подпись и направления публикации сохранятся. Чтобы отменить — /cancel.",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Отмена", callback_data="admin:flow_cancel")]]
            ),
        )
        return

    if action == "edit_done":
        flow = admin_flows.get(admin_id)
        if not flow or flow.get("type") != "story_edit" or not flow.get("parts"):
            await query.answer("Сначала отправьте новый текст истории.", show_alert=True)
            return
        await query.answer()
        admin_flows.pop(admin_id, None)
        await _apply_story_edit(
            context, query, str(flow.get("story_id")), "\n".join(flow["parts"])
        )
        return

    if action == "delete":
        record = published_stories.get(payload)
        if record is None or record.get("status") != "published":
            await query.answer("История не найдена или уже удалена.", show_alert=True)
            return
        await query.answer()
        await query.message.reply_text(
            "🗑 <b>Удалить историю?</b>\n\n"
            + story_admin_card_text(record)
            + "\n\nСообщения будут удалены из чата и канала (где они есть).",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            "✅ Да, удалить",
                            callback_data=f"stories:delete_confirm:{payload}",
                        ),
                        InlineKeyboardButton(
                            "❌ Отмена",
                            callback_data=f"stories:delete_cancel:{payload}",
                        ),
                    ]
                ]
            ),
        )
        return

    if action == "delete_cancel":
        await query.answer("Отменено.")
        try:
            await query.edit_message_text("❌ Удаление отменено.")
        except TelegramError:
            pass
        return

    if action == "delete_confirm":
        record = published_stories.get(payload)
        if record is None or record.get("status") != "published":
            await query.answer("История не найдена или уже удалена.", show_alert=True)
            return
        await query.answer()
        deleted_chat, deleted_channel, errors = await _delete_story_messages(
            context, record
        )
        record["status"] = "deleted"
        record["deleted_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        state.save()
        suffix = (
            "🗑 <b>История удалена</b>\n"
            f"Удалено сообщений: чат — {deleted_chat}, канал — {deleted_channel}."
        )
        if errors:
            suffix += "\n⚠️ " + "; ".join(html.escape(e) for e in errors)
        await _sync_story_cards(context, record, suffix)
        await _edit_admin_text(query, suffix)
        return

    await query.answer()


# ---------------------------------------------------------------------------
# Перенос сообщений из JSON-манифеста (copyMessage / copyMessages)
# ---------------------------------------------------------------------------

export_running: bool = False
_export_task: asyncio.Task | None = None

_EXPORT_FATAL_MARKERS = (
    "chat not found",
    "chat_not_found",
    "peer_id_invalid",
    "chat_admin_required",
    "not enough rights",
    "have no rights",
    "chat_write_forbidden",
    "bot was kicked",
    "bot is not a member",
    "bot was blocked",
    "user is deactivated",
    "message thread not found",
    "message_thread_invalid",
    "topic_deleted",
    "topic_closed",
    "thread not found",
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _to_export_chat_ref(value) -> int | str | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    return parse_chat_ref(str(value))


def _to_export_int(value) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    raw = str(value).strip()
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def load_export_manifest(path: Path | None = None) -> dict:
    """Прочитати й нормалізувати export_for_bot.json.

    Очікувана структура:
    {
      "source_chat_id": -100...,
      "target_chat_id": -100...,
      "target_topic_id": 123 | null,
      "items": [{"unit_id": "...", "message_ids": [1, 2, ...]}, ...]
    }
    """
    path = path or EXPORT_MANIFEST_FILE
    if not path.exists():
        raise ValueError(
            f"Файл манифеста не найден: {path.name}. "
            "Положите export_for_bot.json в папку проекта рядом с bot.py."
        )
    try:
        raw = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"Не удалось прочитать JSON ({path.name}): {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError(
            "JSON-манифест должен быть объектом с полями source_chat_id, "
            "target_chat_id, target_topic_id и items."
        )

    source = _to_export_chat_ref(raw.get("source_chat_id"))
    target = _to_export_chat_ref(raw.get("target_chat_id"))
    if source is None or target is None:
        raise ValueError(
            "В манифесте не указаны или некорректны source_chat_id и/или target_chat_id."
        )

    topic_raw = raw.get("target_topic_id")
    topic: int | None = None
    if topic_raw not in (None, ""):
        topic = _to_export_int(topic_raw)
        if topic is None:
            raise ValueError("target_topic_id должен быть числом или null.")

    items_raw = raw.get("items")
    if not isinstance(items_raw, list):
        raise ValueError("Поле items в манифесте должно быть списком.")

    items: list[dict] = []
    seen_units: set[str] = set()
    for index, entry in enumerate(items_raw):
        if not isinstance(entry, dict):
            logger.warning("export: элемент #%s пропущен — это не объект", index)
            continue

        unit_raw = entry.get("unit_id")
        unit_id = str(unit_raw).strip() if unit_raw is not None else ""

        ids_raw = entry.get("message_ids")
        if ids_raw is None and entry.get("message_id") is not None:
            ids_raw = [entry.get("message_id")]
        if not isinstance(ids_raw, list):
            ids_raw = [ids_raw] if ids_raw is not None else []
        message_ids: list[int] = []
        for value in ids_raw:
            message_id = _to_export_int(value)
            if message_id is not None and message_id not in message_ids:
                message_ids.append(message_id)

        if not unit_id:
            if message_ids:
                unit_id = "auto:" + ",".join(str(x) for x in message_ids)
            else:
                unit_id = f"auto:index:{index}"
        if unit_id in seen_units:
            logger.warning(
                "export: повторный unit_id=%s в манифесте (#%s) пропущен",
                unit_id,
                index,
            )
            continue
        seen_units.add(unit_id)
        items.append(
            {
                "unit_id": unit_id,
                "message_ids": message_ids,
                "index": index,
            }
        )

    return {
        "source_chat_id": source,
        "target_chat_id": target,
        "target_topic_id": topic,
        "items": items,
        "path": str(path),
    }


def _load_export_journal_file() -> None:
    """Підхопити локальний файл-журнал (якщо він є), не перетираючи свіжіші дані стану."""
    try:
        if not EXPORT_JOURNAL_FILE.exists():
            return
        data = json.loads(EXPORT_JOURNAL_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning(
            "export: не удалось прочитать журнал %s: %s", EXPORT_JOURNAL_FILE, exc
        )
        return
    if not isinstance(data, dict):
        return
    merged = 0
    for unit_id, entry in data.items():
        if not isinstance(unit_id, str) or not isinstance(entry, dict):
            continue
        existing = export_journal.get(unit_id)
        if isinstance(existing, dict) and existing.get("status") == "copied":
            continue
        if entry.get("status") == "copied" or existing is None:
            export_journal[unit_id] = entry
            merged += 1
    if merged:
        logger.info("export: из журнала подхвачено записей: %s", merged)


def _save_export_journal_file() -> None:
    try:
        EXPORT_JOURNAL_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = EXPORT_JOURNAL_FILE.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(export_journal, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        tmp.replace(EXPORT_JOURNAL_FILE)
    except (OSError, ValueError, TypeError) as exc:
        logger.error(
            "export: не удалось записать журнал %s: %s", EXPORT_JOURNAL_FILE, exc
        )


def _unique_export_items(manifest: dict) -> list[dict]:
    seen: set[str] = set()
    result: list[dict] = []
    for item in manifest.get("items", []):
        unit_id = str(item.get("unit_id"))
        if unit_id in seen:
            continue
        seen.add(unit_id)
        result.append(item)
    return result


def _export_counts(manifest: dict) -> dict:
    copied = failed = pending = 0
    for item in _unique_export_items(manifest):
        entry = export_journal.get(item.get("unit_id"))
        if isinstance(entry, dict) and entry.get("status") == "copied":
            copied += 1
        elif isinstance(entry, dict) and entry.get("status") == "failed":
            failed += 1
        else:
            pending += 1
    return {
        "copied": copied,
        "failed": failed,
        "pending": pending,
        "total": len(_unique_export_items(manifest)),
    }


def _export_target_text(manifest: dict) -> str:
    text = f"<code>{html.escape(str(manifest['target_chat_id']))}</code>"
    topic = manifest.get("target_topic_id")
    if topic is not None:
        text += f", тема <code>{topic}</code>"
    else:
        text += " (без темы)"
    return text


def _retry_after_seconds(exc: RetryAfter) -> float:
    value = exc.retry_after
    if isinstance(value, timedelta):
        return max(0.0, value.total_seconds())
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        return 1.0


def _is_fatal_export_error(exc: Exception) -> bool:
    text = str(exc).lower()
    # Помилки окремого повідомлення/юніта не зупиняють увесь перенос.
    if (
        "message to copy not found" in text
        or "message not found" in text
        or "message_id_invalid" in text
    ):
        return False
    return any(marker in text for marker in _EXPORT_FATAL_MARKERS)


async def _copy_export_unit(
    context: ContextTypes.DEFAULT_TYPE,
    manifest: dict,
    message_ids: list[int],
    unit_id: str,
    on_wait=None,
) -> list[int]:
    """Серверно скопіювати один unit. FloodWait (RetryAfter) — чекаємо й повторюємо."""
    bot = context.bot
    kwargs: dict = {
        "chat_id": manifest["target_chat_id"],
        "from_chat_id": manifest["source_chat_id"],
        "message_thread_id": manifest["target_topic_id"],
    }
    attempts = 0
    while True:
        try:
            if len(message_ids) == 1:
                result = await bot.copy_message(
                    message_id=message_ids[0], **kwargs
                )
                return [int(result.message_id)]
            result = await bot.copy_messages(
                message_ids=list(message_ids), **kwargs
            )
            return [int(item.message_id) for item in result]
        except RetryAfter as exc:
            attempts += 1
            if attempts > MAX_EXPORT_FLOOD_RETRIES:
                raise
            seconds = _retry_after_seconds(exc)
            logger.warning(
                "export: FloodWait %.0f с (unit_id=%s, попытка %s/%s)",
                seconds,
                unit_id,
                attempts,
                MAX_EXPORT_FLOOD_RETRIES,
            )
            if on_wait is not None:
                await on_wait(
                    f"⏳ FloodWait: ждём {seconds:.0f} с… "
                    f"(unit <code>{html.escape(unit_id)}</code>, "
                    f"попытка {attempts}/{MAX_EXPORT_FLOOD_RETRIES})"
                )
            await asyncio.sleep(seconds)


async def _run_export_import(
    context: ContextTypes.DEFAULT_TYPE,
    status_chat_id: int,
    status_message_id: int,
    manifest: dict,
) -> None:
    global export_running, _export_task
    started = time.monotonic()
    last_edit = 0.0
    stats: dict = {
        "copied": 0,
        "skipped": 0,
        "failed": 0,
        "failed_units": [],
        "fatal": None,
    }
    items: list[dict] = manifest["items"]
    total = len(items)
    source = manifest["source_chat_id"]
    target = manifest["target_chat_id"]
    topic = manifest["target_topic_id"]

    header_lines = [
        "⏳ <b>Перенос сообщений</b>",
        f"Источник: <code>{html.escape(str(source))}</code>",
        f"Куда: {_export_target_text(manifest)}",
        f"Всего unit'ов: {total}",
    ]

    async def render(detail: str = "", force: bool = False) -> None:
        nonlocal last_edit
        now = time.monotonic()
        if not force and (now - last_edit) < 2.0:
            return
        last_edit = now
        done = stats["copied"] + stats["skipped"] + stats["failed"]
        lines = header_lines + [
            f"Обработано: <b>{done}/{total}</b>",
            f"✅ перенесено: <b>{stats['copied']}</b>",
            f"⏭ пропущено (уже были в журнале): <b>{stats['skipped']}</b>",
            f"❌ ошибок: <b>{stats['failed']}</b>",
        ]
        if detail:
            lines += ["", detail]
        try:
            await context.bot.edit_message_text(
                chat_id=status_chat_id,
                message_id=status_message_id,
                text="\n".join(lines),
                parse_mode=ParseMode.HTML,
            )
        except RetryAfter:
            pass
        except TelegramError as exc:
            logger.warning("export: не удалось обновить статус: %s", exc)

    async def notify_wait(detail: str) -> None:
        await render(detail, force=True)

    try:
        await render(force=True)
        for item in items:
            unit_id = str(item.get("unit_id"))
            existing = export_journal.get(unit_id)
            if isinstance(existing, dict) and existing.get("status") == "copied":
                stats["skipped"] += 1
                await render()
                continue

            message_ids = item.get("message_ids") or []
            if not message_ids:
                stats["failed"] += 1
                stats["failed_units"].append(unit_id)
                export_journal[unit_id] = {
                    "status": "failed",
                    "unit_id": unit_id,
                    "error": "пустой message_ids",
                    "failed_at": _utc_now_iso(),
                }
                _save_export_journal_file()
                state.save()
                logger.error(
                    "export: unit_id=%s пропущен — пустой message_ids", unit_id
                )
                await render()
                continue

            try:
                copied_ids = await _copy_export_unit(
                    context,
                    manifest,
                    message_ids,
                    unit_id,
                    on_wait=notify_wait,
                )
            except TelegramError as exc:
                error_text = str(exc)
                stats["failed"] += 1
                stats["failed_units"].append(unit_id)
                export_journal[unit_id] = {
                    "status": "failed",
                    "unit_id": unit_id,
                    "message_ids": list(message_ids),
                    "error": error_text[:500],
                    "failed_at": _utc_now_iso(),
                }
                _save_export_journal_file()
                state.save()
                logger.error(
                    "export: unit_id=%s (message_ids=%s) не перенесён: %s",
                    unit_id,
                    message_ids,
                    exc,
                )
                if _is_fatal_export_error(exc):
                    stats["fatal"] = f"unit_id={unit_id}: {error_text[:300]}"
                    break
                await render(
                    "⚠️ Последняя ошибка "
                    f"(<code>{html.escape(unit_id)}</code>): "
                    f"{html.escape(error_text[:200])}",
                    force=True,
                )
                continue

            export_journal[unit_id] = {
                "status": "copied",
                "unit_id": unit_id,
                "source_chat_id": source,
                "target_chat_id": target,
                "target_topic_id": topic,
                "message_ids": list(message_ids),
                "copied_message_ids": copied_ids,
                "copied_at": _utc_now_iso(),
                "error": None,
            }
            stats["copied"] += 1
            _save_export_journal_file()
            state.save()
            logger.info(
                "export: unit_id=%s перенесён (%s сообщений)",
                unit_id,
                len(copied_ids),
            )
            await render(f"Последний: <code>{html.escape(unit_id)}</code>")

        elapsed = int(time.monotonic() - started)
        title = (
            "⚠️ <b>Перенос остановлен</b>"
            if stats["fatal"]
            else "✅ <b>Перенос завершён</b>"
        )
        lines = [title, ""]
        lines.append(f"✅ перенесено: <b>{stats['copied']}</b>")
        lines.append(f"⏭ пропущено (уже были в журнале): <b>{stats['skipped']}</b>")
        lines.append(f"❌ ошибок: <b>{stats['failed']}</b>")
        lines.append(f"Всего unit'ов в манифесте: {total}")
        lines.append(f"Время: {elapsed} с")
        if stats["fatal"]:
            lines += [
                "",
                "⛔ <b>Причина остановки:</b>",
                f"<code>{html.escape(stats['fatal'])}</code>",
                "Остальные unit'ы не обработаны и остаются в ожидании.",
            ]
        failed_units = stats["failed_units"]
        if failed_units:
            shown = failed_units[:30]
            lines += [
                "",
                "❌ <b>Не перенесены unit_id:</b>",
                "<code>" + html.escape(", ".join(shown)) + "</code>",
            ]
            if len(failed_units) > 30:
                lines.append(f"…и ещё {len(failed_units) - 30}.")

        lines += [
            "",
            "Удачные unit_id записаны в журнал и будут пропущены при повторном запуске.",
        ]
        if stats["failed"] or stats["fatal"]:
            keyboard = InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            "🔁 Повторить неудачные", callback_data="export:run"
                        )
                    ],
                    [InlineKeyboardButton("🔄 Обновить", callback_data="export:menu")],
                ]
            )
        else:
            keyboard = InlineKeyboardMarkup(
                [[InlineKeyboardButton("🔄 Обновить", callback_data="export:menu")]]
            )
        try:
            await context.bot.edit_message_text(
                chat_id=status_chat_id,
                message_id=status_message_id,
                text="\n".join(lines),
                parse_mode=ParseMode.HTML,
                reply_markup=keyboard,
            )
        except TelegramError as exc:
            logger.warning("export: не удалось отправить итог: %s", exc)
    except Exception as exc:  # noqa: BLE001
        logger.error("export: критическая ошибка переноса: %s", exc, exc_info=True)
        try:
            await context.bot.edit_message_text(
                chat_id=status_chat_id,
                message_id=status_message_id,
                text=(
                    "❌ <b>Перенос прерван из-за внутренней ошибки</b>\n"
                    f"<code>{html.escape(str(exc))}</code>"
                ),
                parse_mode=ParseMode.HTML,
            )
        except TelegramError:
            pass
    finally:
        export_running = False
        _export_task = None


def _export_menu_view() -> tuple[str, InlineKeyboardMarkup]:
    lines = ["📦 <b>Перенос сообщений</b>", ""]
    try:
        manifest = load_export_manifest()
    except ValueError as exc:
        lines += [
            "❌ <code>" + html.escape(str(exc)) + "</code>",
            "",
            "Положите <code>export_for_bot.json</code> в папку проекта рядом с "
            "<code>bot.py</code> (при деплое на Render файл должен быть в "
            "репозитории) и нажмите «Обновить».",
        ]
        return "\n".join(lines), InlineKeyboardMarkup(
            [[InlineKeyboardButton("🔄 Обновить", callback_data="export:menu")]]
        )

    counts = _export_counts(manifest)
    lines += [
        f"Файл: <code>{html.escape(EXPORT_MANIFEST_FILE.name)}</code> ✅ найден",
        f"Источник: <code>{html.escape(str(manifest['source_chat_id']))}</code>",
        f"Куда: {_export_target_text(manifest)}",
        f"Всего unit'ов: <b>{counts['total']}</b>",
        f"✅ уже перенесено: <b>{counts['copied']}</b>",
        f"❌ с ошибками: <b>{counts['failed']}</b>",
        f"⏳ ожидают: <b>{counts['pending']}</b>",
    ]
    if export_running:
        lines += ["", "⏳ Перенос выполняется…"]
    lines += [
        "",
        "Перенос копирует сообщения серверно (copyMessage / copyMessages) "
        "от имени бота в указанный чат и тему. Уже перенесённые unit_id "
        "повторно не копируются.",
        "Бот должен иметь доступ к чату-источнику и право публикации "
        "в целевом чате/теме.",
    ]
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    "▶️ Запустить / повторить перенос", callback_data="export:run"
                )
            ],
            [InlineKeyboardButton("🔄 Обновить", callback_data="export:menu")],
        ]
    )
    return "\n".join(lines), keyboard


async def handle_export_callback(
    query, action: str, payload: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    global export_running, _export_task

    if action == "menu":
        await query.answer()
        text, keyboard = _export_menu_view()
        await query.message.reply_text(
            text, parse_mode=ParseMode.HTML, reply_markup=keyboard
        )
        return

    if action == "run":
        if export_running:
            await query.answer("Перенос уже выполняется.", show_alert=True)
            return
        try:
            manifest = load_export_manifest()
        except ValueError as exc:
            await query.answer("Ошибка манифеста.", show_alert=True)
            await query.message.reply_text(
                "❌ <b>Не удалось запустить перенос</b>\n\n"
                f"<code>{html.escape(str(exc))}</code>",
                parse_mode=ParseMode.HTML,
            )
            return
        await query.answer("Перенос запущен.")
        chat_id = query.message.chat.id
        status = await query.message.reply_text(
            "⏳ <b>Перенос сообщений запущен…</b>",
            parse_mode=ParseMode.HTML,
        )
        export_running = True
        _export_task = asyncio.create_task(
            _run_export_import(context, chat_id, status.message_id, manifest)
        )
        return

    await query.answer()


_load_export_journal_file()


async def handle_settings_action(query, action: str, context) -> None:
    admin_id = query.from_user.id

    if action == "menu":
        try:
            await query.edit_message_text(
                settings_text(),
                parse_mode=ParseMode.HTML,
                reply_markup=settings_keyboard(),
            )
        except TelegramError:
            pass
        return

    if action == "edit_welcome":
        awaiting_welcome.add(admin_id)
        await query.message.reply_text(
            "✏️ Отправьте новый текст приветственного сообщения одним сообщением "
            f"(до {MAX_WELCOME_LENGTH} символов).\n"
            "Можно использовать HTML-разметку Telegram: <b>жирный</b>, "
            "<i>курсив</i>, <a href=\"https://example.com\">ссылка</a>.\n\n"
            "Чтобы отменить — /cancel.",
            parse_mode=ParseMode.HTML,
        )
        return

    if action == "show_welcome":
        await query.message.reply_text(
            "👁 Текущее приветственное сообщение:\n\n" + state.welcome_message
        )
        return

    if action == "reset_welcome":
        state.set_welcome(DEFAULT_WELCOME)
        awaiting_welcome.discard(admin_id)
        await query.message.reply_text("♻️ Приветственное сообщение сброшено на стандартное.")
        return

    if action == "chat_info":
        lines = ["🎯 <b>Чат для публикаций</b>", ""]
        if CHAT_ID is None:
            lines.append("Текущее значение: <b>не задано</b>")
        else:
            lines.append(f"Текущее значение: <code>{html.escape(str(CHAT_ID))}</code>")
            try:
                chat = await context.bot.get_chat(CHAT_ID)
                lines.append(f"Доступ: ✅ {format_chat(chat)}")
            except TelegramError as exc:
                lines.append(
                    "Доступ: ❌ <code>" + html.escape(str(exc)) + "</code>"
                )
        lines += [
            "",
            "Нажмите «Изменить чат», чтобы указать числовой ID или @username.",
            "Бот должен быть администратором этого чата с правом публикации.",
        ]
        await query.message.reply_text(
            "\n".join(lines),
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            "✏️ Изменить чат", callback_data="settings:edit_chat"
                        )
                    ]
                ]
            ),
        )
        return

    if action == "edit_chat":
        awaiting_chat.add(admin_id)
        awaiting_welcome.discard(admin_id)
        await query.message.reply_text(
            "✏️ Отправьте ID чата для публикаций (например, <code>-1001234567890</code>) "
            "или @username канала/чата.\n"
            "Бот должен быть администратором этого чата.\n\n"
            "Чтобы отменить — /cancel.",
            parse_mode=ParseMode.HTML,
        )
        return

    if action == "complaints":
        pending = [c for c in complaints.values() if c.get("status") == "pending"]
        lines = ["🚩 <b>Текущие жалобы на пользователей</b>", ""]
        if not pending:
            lines.append("Жалоб нет.")
        else:
            lines.append(f"Всего жалоб: <b>{len(pending)}</b>\n")
            for index, item in enumerate(pending[:20], start=1):
                reporter = (
                    "Анонимно"
                    if item.get("anonymous")
                    else user_label(
                        item.get("reporter_username"), item.get("reporter_name")
                    )
                )
                text = " ".join(str(item.get("text", "")).split())
                if len(text) > 120:
                    text = text[:120] + "…"
                lines.append(
                    f"{index}. От: {reporter}\n"
                    f"   На: {complaint_offender_label(item)}\n"
                    f"   Текст: <i>{html.escape(text)}</i>"
                )
            if len(pending) > 20:
                lines.append(f"\n…и ещё {len(pending) - 20} жалоб.")
        lines += [
            "",
            "Решение по жалобе принимается кнопками «Забанить в чате / "
            "Принять без действий / Отклонить» в сообщении с жалобой.",
        ]
        await query.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)
        return

    if action == "pending":
        chat_id = query.message.chat.id
        pending_joins = [
            (rid, r)
            for rid, r in join_requests.items()
            if r.get("status") == "pending"
        ]
        proposals = pending_proposals_unique()
        pending_complaints = [
            (cid, c) for cid, c in complaints.items() if c.get("status") == "pending"
        ]
        total = len(pending_joins) + len(proposals) + len(pending_complaints)
        overview = (
            "📋 <b>Текущие заявки</b>\n\n"
            f"Заявок на вступление: <b>{len(pending_joins)}</b>\n"
            f"Предложений на модерации: <b>{len(proposals)}</b>\n"
            f"Жалоб на рассмотрении: <b>{len(pending_complaints)}</b>\n\n"
        )
        if total == 0:
            overview += "Активных заявок, предложений и жалоб нет."
            await query.message.reply_text(overview, parse_mode=ParseMode.HTML)
            return
        overview += (
            "Ниже — отдельные карточки с кнопками действий. "
            "Можно нажимать кнопки прямо под карточкой, не разыскивая старые сообщения."
        )
        await query.message.reply_text(overview, parse_mode=ParseMode.HTML)

        # --- Заявки на вступление ---
        for request_id, request in pending_joins[:30]:
            user_id = request.get("user_id", "?")
            text = (
                "🔐 <b>Новая заявка на вступление</b>\n\n"
                f"Пользователь: {request.get('label', '—')}\n"
                f"ID: <code>{user_id}</code>"
            )
            reply_text = (request.get("reply_text") or "").strip()
            if reply_text:
                text += (
                    "\n\nОтвет на приветственное сообщение:\n"
                    f"<i>{html.escape(reply_text[:1500])}</i>"
                )
            keyboard = InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            "✅ Одобрить",
                            callback_data=f"join:approve:{request_id}",
                        ),
                        InlineKeyboardButton(
                            "❌ Отклонить",
                            callback_data=f"join:reject:{request_id}",
                        ),
                    ]
                ]
            )
            card = await context.bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=keyboard,
            )
            request.setdefault("admin_message_keys", []).append(
                f"{chat_id}:{card.message_id}"
            )
        if len(pending_joins) > 30:
            await context.bot.send_message(
                chat_id=chat_id,
                text=f"…и ещё {len(pending_joins) - 30} заявок на вступление.",
            )

        # --- Предложения (медиа/истории) ---
        for _, item in proposals[:25]:
            _prepare_proposal_for_view(item)
            await _send_proposal_card(context, chat_id, item)
        if len(proposals) > 25:
            await context.bot.send_message(
                chat_id=chat_id,
                text=f"…и ещё {len(proposals) - 25} предложений на модерации.",
            )

        # --- Жалобы ---
        for complaint_id, item in pending_complaints[:25]:
            card = await context.bot.send_message(
                chat_id=chat_id,
                text=complaint_admin_text(item),
                parse_mode=ParseMode.HTML,
                reply_markup=complaint_admin_keyboard(complaint_id, item),
            )
            _register_complaint_message(item, f"{chat_id}:{card.message_id}")
        if len(pending_complaints) > 25:
            await context.bot.send_message(
                chat_id=chat_id,
                text=f"…и ещё {len(pending_complaints) - 25} жалоб.",
            )
        state.save()
        return

    if action == "status":
        pending_joins = sum(1 for r in join_requests.values() if r["status"] == "pending")
        pending_media_count = len(pending_proposals_unique())
        pending_complaints_count = sum(
            1 for c in complaints.values() if c.get("status") == "pending"
        )
        if CHAT_ID is None:
            chat_line = "❌ не настроен (CHAT_ID)"
        else:
            try:
                chat = await context.bot.get_chat(CHAT_ID)
                chat_line = f"✅ {format_chat(chat)}"
            except TelegramError as exc:
                chat_line = (
                    f"❌ <code>{html.escape(str(CHAT_ID))}</code> — "
                    f"<code>{html.escape(str(exc))}</code>"
                )
        topic_media = (
            f"✅ <code>{TOPIC_ID_MEDIA}</code>"
            if TOPIC_ID_MEDIA is not None
            else "❌ не настроена (TOPIC_ID_MEDIA)"
        )
        topic_stories = (
            f"✅ <code>{TOPIC_ID_STORIES}</code>"
            if TOPIC_ID_STORIES is not None
            else "❌ не настроена (TOPIC_ID_STORIES)"
        )
        crosspost_line = (
            f"✅ <code>{html.escape(str(CROSSPOST_CHANNEL_ID))}</code>"
            if CROSSPOST_CHANNEL_ID
            else "❌ не настроен (CROSSPOST_CHANNEL_ID)"
        )
        topic_tasks = (
            f"✅ <code>{TOPIC_ID_TASKS}</code>"
            if TOPIC_ID_TASKS is not None
            else "❌ не настроена (TOPIC_ID_TASKS)"
        )
        topic_patience = (
            f"✅ <code>{TOPIC_ID_PATIENCE}</code>"
            if TOPIC_ID_PATIENCE is not None
            else "❌ не настроена (TOPIC_ID_PATIENCE)"
        )
        await query.message.reply_text(
            "📊 <b>Статус бота</b>\n\n"
            f"Чат для публикаций: {chat_line}\n"
            f"Канал для дублирования: {crosspost_line}\n"
            f"Тема медиа: {topic_media}\n"
            f"Тема историй: {topic_stories}\n"
            f"Тема каталога заданий: {topic_tasks}\n"
            f"Тема «потерпеть»: {topic_patience}\n"
            f"Заявок на вступление в очереди: {pending_joins}\n"
            f"Предложений на модерации: {pending_media_count}\n"
            f"Жалоб в очереди: {pending_complaints_count}\n"
            f"Заданий: {len(tasks)} | достижений: {len(achievements)} | "
            f"активных сессий «Терпеть»: {len(patience_sessions)}\n"
            f"Администраторов: {len(ADMIN_IDS)}",
            parse_mode=ParseMode.HTML,
        )
        return


def _callback_message_key(query) -> str:
    """Унікальний ключ повідомлення з кнопками (для захисту від подвійного натискання)."""
    msg = getattr(query, "message", None)
    if msg is not None:
        chat = getattr(msg, "chat", None)
        chat_id = getattr(chat, "id", None) if chat is not None else None
        if chat_id is None:
            chat_id = getattr(msg, "chat_id", None)
        message_id = getattr(msg, "message_id", None)
        if isinstance(chat_id, int) and isinstance(message_id, int):
            return f"{chat_id}:{message_id}"
    return f"callback:{getattr(query, 'id', 'unknown')}"


def _message_html_text(message) -> str:
    if message is None:
        return ""
    try:
        text_html = message.text_html
        if isinstance(text_html, str) and text_html:
            return text_html
    except (AttributeError, TypeError, ValueError):
        pass
    text = getattr(message, "text", None)
    return html.escape(text, quote=False) if isinstance(text, str) else ""


def _message_html_caption(message) -> str:
    if message is None:
        return ""
    try:
        caption_html = message.caption_html
        if isinstance(caption_html, str) and caption_html:
            return caption_html
    except (AttributeError, TypeError, ValueError):
        pass
    caption = getattr(message, "caption", None)
    return html.escape(caption, quote=False) if isinstance(caption, str) else ""


def _resolve_user_id(payload: str, message, fallback: int | None = None) -> int | None:
    """Визначити ID користувача з callback_data або з тексту/підпису повідомлення.

    Потрібно для сумісності зі старими кнопками, де в callback_data був request_id,
    а також для роботи після перезапуску процесу, коли оперативна пам'ять очистилась.
    """
    try:
        uid = int(payload)
        if uid > 0:
            return uid
    except (TypeError, ValueError):
        pass
    if fallback and fallback > 0:
        return int(fallback)

    chunks: list[str] = []
    if message is not None:
        for value in (
            getattr(message, "text", None),
            getattr(message, "caption", None),
            _message_html_text(message),
            _message_html_caption(message),
        ):
            if isinstance(value, str) and value:
                chunks.append(value)
    for chunk in chunks:
        match = re.search(r"ID:\s*(?:<code>)?(-?\d+)", chunk)
        if match:
            uid = int(match.group(1))
            if uid > 0:
                return uid
    return None


def _active_join_request_by_payload(payload: str) -> tuple[str | None, dict | None]:
    request = join_requests.get(payload)
    if request and request.get("status") in ("pending", "processing"):
        return payload, request
    return None, None


def _active_join_request(user_id: int) -> tuple[str | None, dict | None]:
    request_id = user_join_request.get(user_id)
    request = join_requests.get(request_id) if request_id else None
    if request and request.get("status") in ("pending", "processing"):
        return request_id, request
    for rid, candidate in join_requests.items():
        if candidate.get("user_id") == user_id and candidate.get("status") in (
            "pending",
            "processing",
        ):
            return rid, candidate
    return None, None


async def handle_join_action(
    query, action: str, payload: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    if action not in ("approve", "reject"):
        await query.answer()
        return

    key = _callback_message_key(query)
    if key in join_processed or key in join_in_progress:
        await query.answer("Заявка уже обработана.", show_alert=True)
        return

    request_id, request = _active_join_request_by_payload(payload)

    # Кнопка старого формату (payload = user_id) або нова (payload = request_id).
    if request is None and join_requests.get(payload) is not None:
        # Це конкретна заявка, яка вже не в статусі очікування.
        await query.answer("Заявка уже обработана.", show_alert=True)
        return

    user_id = _resolve_user_id(
        payload, query.message, request.get("user_id") if request else None
    )
    if user_id is None:
        await query.answer("Некорректные данные заявки.", show_alert=True)
        return

    if request is None:
        # Старий формат payload=user_id: шукаємо активну заявку саме цього користувача.
        request_id, request = _active_join_request(user_id)
        if request is None and any(
            r.get("user_id") == user_id
            and r.get("status") in ("approved", "rejected")
            for r in join_requests.values()
        ):
            await query.answer("Заявка уже обработана.", show_alert=True)
            return

    await query.answer()
    if action == "approve":
        pending_rejections.pop(query.from_user.id, None)
    join_in_progress.add(key)
    try:
        if request is not None:
            request["status"] = "processing"

        label = request.get("label") if request else None
        if not label:
            # Після перезапуску процесу дані заявки могли зникнути з пам'яті —
            # отримуємо ім'я користувача напряму з Telegram.
            try:
                chat = await context.bot.get_chat(user_id)
                label = user_label(
                    getattr(chat, "username", None),
                    getattr(chat, "full_name", None)
                    or getattr(chat, "first_name", None),
                )
            except TelegramError:
                label = f"ID <code>{user_id}</code>"

        base_text = request.get("admin_text") if request else _message_html_text(query.message)
        if not base_text:
            base_text = (
                "🔐 <b>Новая заявка на вступление</b>\n\n"
                f"Пользователь: {label}\n"
                f"ID: <code>{user_id}</code>"
            )

        if action == "reject":
            if request is not None:
                request["status"] = "pending"
            await _begin_rejection_prompt(
                query,
                context,
                {
                    "kind": "join",
                    "key": key,
                    "user_id": user_id,
                    "request_id": request_id,
                    "base_text": base_text,
                },
            )
            return

        # --- Одобрение заявки ---
        if not CHAT_ID:
            if request is not None:
                request["status"] = "pending"
            await notify_admins(
                context,
                "❌ <b>CHAT_ID не настроен.</b> Добавьте переменную среды "
                "<code>CHAT_ID</code> (или <code>CHANNEL_ID</code>) с числовым ID чата/канала.",
            )
            return

        # 1. Проверяем, находится ли пользователь в чёрном списке чата.
        was_banned = False
        try:
            member = await context.bot.get_chat_member(chat_id=CHAT_ID, user_id=user_id)
            was_banned = member.status == ChatMemberStatus.BANNED
        except TelegramError as exc:
            logger.warning("get_chat_member для %s: %s", user_id, exc)

        # 2. Если в ЧС — пытаемся удалить из чёрного списка.
        if was_banned:
            try:
                await context.bot.unban_chat_member(
                    chat_id=CHAT_ID, user_id=user_id, only_if_banned=True
                )
            except TelegramError as exc:
                logger.error("unban_chat_member для %s: %s", user_id, exc)
                if request is not None:
                    request["status"] = "pending"
                await notify_admins(
                    context,
                    "⚠️ <b>Пользователь в чёрном списке!</b>\n\n"
                    f"Пользователь: {label}\n"
                    f"ID: <code>{user_id}</code>\n\n"
                    "Автоматически удалить его из ЧС не удалось "
                    f"(<code>{html.escape(str(exc))}</code>).\n"
                    "Удалите пользователя из чёрного списка вручную в настройках чата "
                    "и нажмите «Одобрить» ещё раз (кнопки в предыдущем сообщении).",
                )
                return

        # 3. Создаём одноразовую ссылку (только для одного входа, 24 часа).
        try:
            invite = await context.bot.create_chat_invite_link(
                chat_id=CHAT_ID,
                member_limit=1,
                expire_date=datetime.now(timezone.utc) + timedelta(hours=INVITE_TTL_HOURS),
                name=f"join-{user_id}"[:32],
            )
        except TelegramError as exc:
            logger.error("create_chat_invite_link: %s", exc)
            if request is not None:
                request["status"] = "pending"
            await notify_admins(
                context,
                "❌ Не удалось создать приглашение для "
                f"{label} (ID <code>{user_id}</code>):\n"
                f"<code>{html.escape(str(exc))}</code>\n\n"
                "Проверьте, что бот — администратор чата с правом «Приглашать пользователей», "
                "и нажмите «Одобрить» ещё раз.",
            )
            return

        # 4. Помечаем заявку одобренной и отправляем ссылку пользователю.
        join_processed.add(key)
        if request is not None:
            request["status"] = "approved"
        user_join_request.pop(user_id, None)

        user_notified = True
        try:
            await context.bot.send_message(
                chat_id=user_id,
                text=(
                    "✅ Ваша заявка одобрена!\n\n"
                    "Вот ваша одноразовая ссылка для входа "
                    f"(действительна {INVITE_TTL_HOURS} ч, только для одного входа):\n"
                    f"{invite.invite_link}"
                ),
            )
        except TelegramError as exc:
            user_notified = False
            logger.warning("Не вдалося надіслати запрошення користувачу %s: %s", user_id, exc)
            await notify_admins(
                context,
                f"⚠️ Заявка {label} одобрена, но бот не смог написать пользователю "
                "(возможно, он заблокировал бота).\n\n"
                f"Одноразовая ссылка: {invite.invite_link}",
            )

        status = "✅ <b>Одобрено</b>"
        if was_banned:
            status += " (пользователь удалён из чёрного списка)"
        if not user_notified:
            status += " — ссылка пользователю не доставлена"
        final_text = base_text + "\n\n" + status
        await _edit_admin_text(query, final_text)
        await _sync_join_admin_messages(
            context, request, final_text, exclude_ids=_query_ids_set(query)
        )
    finally:
        join_in_progress.discard(key)
        state.save()


def _query_message_ids(query) -> tuple[int | None, int | None]:
    msg = getattr(query, "message", None)
    if msg is None:
        return None, None
    chat = getattr(msg, "chat", None)
    chat_id = getattr(chat, "id", None) if chat is not None else None
    if not isinstance(chat_id, int):
        chat_id = getattr(msg, "chat_id", None)
    message_id = getattr(msg, "message_id", None)
    return (
        chat_id if isinstance(chat_id, int) else None,
        message_id if isinstance(message_id, int) else None,
    )


async def _edit_text_by_ids(context: ContextTypes.DEFAULT_TYPE, chat_id: int, message_id: int, text: str) -> None:
    try:
        await context.bot.edit_message_text(
            chat_id=chat_id, message_id=message_id, text=text,
            parse_mode=ParseMode.HTML, reply_markup=None,
        )
    except TelegramError as exc:
        logger.warning("Не вдалося оновити повідомлення %s:%s: %s", chat_id, message_id, exc)
        try:
            await context.bot.edit_message_reply_markup(
                chat_id=chat_id, message_id=message_id, reply_markup=None
            )
        except TelegramError:
            pass


async def _edit_caption_by_ids(context: ContextTypes.DEFAULT_TYPE, chat_id: int, message_id: int, caption: str) -> None:
    try:
        await context.bot.edit_message_caption(
            chat_id=chat_id, message_id=message_id, caption=caption,
            parse_mode=ParseMode.HTML, reply_markup=None,
        )
    except TelegramError as exc:
        logger.warning("Не вдалося оновити підпис %s:%s: %s", chat_id, message_id, exc)
        try:
            await context.bot.edit_message_reply_markup(
                chat_id=chat_id, message_id=message_id, reply_markup=None
            )
        except TelegramError:
            pass


async def _begin_rejection_prompt(query, context: ContextTypes.DEFAULT_TYPE, pending: dict) -> None:
    admin_id = query.from_user.id
    chat_id, message_id = _query_message_ids(query)
    pending["chat_id"] = chat_id
    pending["message_id"] = message_id
    awaiting_welcome.discard(admin_id)
    awaiting_chat.discard(admin_id)
    awaiting_join_reply.discard(admin_id)
    pending_rejections[admin_id] = pending
    try:
        prompt = await context.bot.send_message(
            chat_id=admin_id,
            text=(
                "✍️ Отправьте причину отклонения одним сообщением "
                f"(до {MAX_REJECT_REASON_LENGTH} символов).\n"
                "Она будет отправлена заявителю. Чтобы отменить — /cancel."
            ),
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Отмена", callback_data="reject:cancel")]]
            ),
        )
        pending["prompt_message_id"] = getattr(prompt, "message_id", None)
    except TelegramError as exc:
        logger.warning("Не вдалося надіслати запит причини адміністратору %s: %s", admin_id, exc)


async def _complete_rejection(context: ContextTypes.DEFAULT_TYPE, admin_id: int, reason: str) -> None:
    pending = pending_rejections.pop(admin_id, None)
    if not pending:
        return
    kind = pending.get("kind")
    key = pending.get("key")
    user_id = int(pending["user_id"])
    chat_id = pending.get("chat_id")
    message_id = pending.get("message_id")
    safe_reason = html.escape(reason)
    suffix = f"❌ <b>Отклонено</b>\nПричина: <i>{safe_reason}</i>"

    prompt_message_id = pending.get("prompt_message_id")
    if isinstance(prompt_message_id, int):
        try:
            await context.bot.edit_message_text(
                chat_id=admin_id, message_id=prompt_message_id,
                text="✅ Причина принята и отправлена заявителю.",
            )
        except TelegramError:
            pass

    if kind == "media":
        if key in media_processed or key in media_in_progress:
            await context.bot.send_message(chat_id=admin_id, text="Предложение уже обработано.")
            return
        item = pending_media.get(key) or pending_media.get(pending.get("payload", ""))
        if item is not None and _proposal_group_status(item) != "pending":
            await context.bot.send_message(chat_id=admin_id, text="Предложение уже обработано.")
            return
        media_processed.add(key)
        if item is not None:
            _mark_proposal_group(item, "rejected", reason)
            remove_media_file(item.get("path"))
        if chat_id is not None and message_id is not None:
            if item is not None and item.get("admin_text"):
                text = proposal_admin_text(item) + "\n\n" + suffix
                await _edit_text_by_ids(context, chat_id, message_id, text)
            else:
                base = (
                    (item.get("admin_caption") if item else None)
                    or pending.get("base_caption")
                    or "📥 <b>Материал на модерацию</b>"
                )
                await _edit_caption_by_ids(context, chat_id, message_id, base + "\n\n" + suffix)
        if item is not None:
            exclude_ids = set()
            if chat_id is not None and message_id is not None:
                exclude_ids.add((chat_id, message_id))
            await _sync_proposal_group(context, item, suffix, exclude_ids=exclude_ids)
        state.save()
        user_text = (
            "❌ К сожалению, ваше предложение отклонено модератором.\n\n"
            f"Причина: {reason}"
        )
    elif kind == "join":
        if key in join_processed or key in join_in_progress:
            await context.bot.send_message(chat_id=admin_id, text="Заявка уже обработана.")
            return
        request = join_requests.get(pending.get("request_id") or "")
        if request is None:
            rid = user_join_request.get(user_id)
            request = join_requests.get(rid) if rid else None
        if request is not None and request.get("status") not in ("approved", "rejected"):
            join_processed.add(key)
            request["status"] = "rejected"
            request["reject_reason"] = reason
            user_join_request.pop(user_id, None)
        elif request is not None:
            await context.bot.send_message(chat_id=admin_id, text="Заявка уже обработана.")
            return
        else:
            join_processed.add(key)
            user_join_request.pop(user_id, None)
        base_text = (
            (request.get("admin_text") if request else None)
            or pending.get("base_text")
            or "🔐 <b>Новая заявка на вступление</b>"
        )
        final_text = base_text + "\n\n" + suffix
        if chat_id is not None and message_id is not None:
            await _edit_text_by_ids(context, chat_id, message_id, final_text)
        exclude_ids = set()
        if chat_id is not None and message_id is not None:
            exclude_ids.add((chat_id, message_id))
        await _sync_join_admin_messages(context, request, final_text, exclude_ids=exclude_ids)
        state.save()
        user_text = (
            "❌ К сожалению, ваша заявка на вступление отклонена.\n\n"
            f"Причина: {reason}"
        )
    elif kind == "complaint":
        complaint_id = pending.get("complaint_id") or pending.get("key")
        item = complaints.get(str(complaint_id))
        if item is None:
            await context.bot.send_message(chat_id=admin_id, text="Жалоба не найдена.")
            return
        if item.get("status") != "pending":
            await context.bot.send_message(chat_id=admin_id, text="Жалоба уже обработана.")
            return
        item["status"] = "rejected"
        item["action"] = "none"
        item["selected_actions"] = []
        item["reject_reason"] = reason
        item["processed_by"] = admin_id
        item["processed_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        state.save()
        await _sync_complaint_messages(
            context, str(complaint_id), item, suffix, with_keyboard=False
        )
        await _notify_reporter(
            context,
            item,
            f"❌ Ваша жалоба отклонена.\n\nПричина: {reason}",
        )
        return
    else:
        return

    try:
        await context.bot.send_message(chat_id=user_id, text=user_text)
    except TelegramError as exc:
        logger.warning("Не вдалося повідомити користувача %s: %s", user_id, exc)


def _proposal_signature(item: dict) -> tuple:
    return (
        int(item.get("user_id") or 0),
        str(item.get("category") or ""),
        str(item.get("format") or ""),
        str(item.get("signature") or ""),
        str(item.get("content_type") or item.get("media_type") or ""),
        str(item.get("file_id") or ""),
        tuple(item.get("text_parts") or []),
        str(item.get("admin_text") or item.get("admin_caption") or ""),
    )


def _proposal_group_key(item: dict) -> tuple:
    pid = item.get("id")
    if pid:
        return ("id", str(pid))
    return ("legacy", _proposal_signature(item))


def _proposal_group_entries(item: dict) -> list[tuple[str, dict]]:
    gk = _proposal_group_key(item)
    return [(k, v) for k, v in list(pending_media.items()) if _proposal_group_key(v) == gk]


def _proposal_group_status(item: dict) -> str:
    statuses = [v.get("status", "pending") for _, v in _proposal_group_entries(item)]
    for status in ("approved", "rejected"):
        if status in statuses:
            return status
    if "processing" in statuses:
        return "processing"
    if "pending" in statuses:
        return "pending"
    return statuses[0] if statuses else "missing"


def pending_proposals_unique() -> list[tuple[str, dict]]:
    """Унікальні пропозиції, що реально очікують модерації (без дублікатів копій)."""
    seen: set[tuple] = set()
    result: list[tuple[str, dict]] = []
    for key, item in list(pending_media.items()):
        gk = _proposal_group_key(item)
        if gk in seen:
            continue
        seen.add(gk)
        if _proposal_group_status(item) != "pending":
            continue
        result.append((key, item))
    return result


def _prepare_proposal_for_view(item: dict) -> None:
    """Мігрувати старі (legacy) записи в новий формат, щоб картки працювали."""
    if item.get("id"):
        return
    entries = _proposal_group_entries(item)
    new_id = uuid.uuid4().hex[:12]
    for _, v in entries:
        if not v.get("id"):
            v["id"] = new_id
            v.setdefault("category", "media")
            v.setdefault("format", "anon")
            v.setdefault("signature", None)
            v.setdefault("content_type", v.get("media_type") or "photo")
            v.setdefault("text_parts", [])
            v["admin_caption"] = (
                v.get("admin_caption") or "📥 <b>Материал на модерацию</b>"
            )
            v["admin_text"] = proposal_admin_text(v)


def _mark_proposal_group(item: dict, status: str, reason: str | None = None) -> None:
    for _, v in _proposal_group_entries(item):
        v["status"] = status
        if reason is not None:
            v["reject_reason"] = reason


def _parse_chat_message_key(key: str) -> tuple[int, int] | None:
    parts = str(key).split(":", 1)
    if len(parts) != 2:
        return None
    try:
        return int(parts[0]), int(parts[1])
    except ValueError:
        return None


def _query_ids_set(query) -> set[tuple[int, int]]:
    ids = _query_message_ids(query)
    if ids[0] is None or ids[1] is None:
        return set()
    return {(ids[0], ids[1])}


async def _sync_proposal_group(
    context: ContextTypes.DEFAULT_TYPE,
    item: dict,
    suffix: str,
    *,
    exclude_ids: set[tuple[int, int]] | None = None,
) -> None:
    """Оновити всі повідомлення-картки/превʼю цієї пропозиції (прибрати кнопки, додати статус)."""
    exclude_ids = exclude_ids or set()
    for key, v in _proposal_group_entries(item):
        ids = _parse_chat_message_key(key)
        if ids is None or ids in exclude_ids:
            continue
        chat_id, message_id = ids
        base_text = proposal_admin_text(v)
        v["admin_text"] = base_text
        text = base_text + ("\n\n" + suffix if suffix else "")
        try:
            await context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=None,
            )
            continue
        except TelegramError:
            pass
        # Старе повідомлення-превʼю з медіа: оновлюємо caption.
        cap = v.get("admin_caption") or "📥 <b>Материал на модерацию</b>"
        try:
            await context.bot.edit_message_caption(
                chat_id=chat_id,
                message_id=message_id,
                caption=cap + ("\n\n" + suffix if suffix else ""),
                parse_mode=ParseMode.HTML,
                reply_markup=None,
            )
        except TelegramError:
            try:
                await context.bot.edit_message_reply_markup(
                    chat_id=chat_id, message_id=message_id, reply_markup=None
                )
            except TelegramError:
                pass


async def _sync_proposal_category(context: ContextTypes.DEFAULT_TYPE, item: dict) -> None:
    """Синхронізувати категорію та кнопки в усіх картках пропозиції."""
    category = item.get("category", "media")
    for key, v in _proposal_group_entries(item):
        v["category"] = category
        ids = _parse_chat_message_key(key)
        if ids is None:
            continue
        chat_id, message_id = ids
        base_text = proposal_admin_text(v)
        v["admin_text"] = base_text
        try:
            await context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=base_text,
                parse_mode=ParseMode.HTML,
                reply_markup=proposal_admin_keyboard(v),
            )
        except TelegramError:
            # старі медіа-превʼю з caption — категорію там не оновити, але кнопки лишаємо
            pass


async def _send_proposal_card(
    context: ContextTypes.DEFAULT_TYPE, chat_id: int, item: dict
) -> None:
    """Надіслати адміністратору контент пропозиції та керуючу картку з кнопками."""
    content_type = item.get("content_type") or item.get("media_type") or (
        "text" if item.get("text_parts") else "photo"
    )
    try:
        if content_type == "text":
            full_text = "\n".join(item.get("text_parts") or [])
            if full_text.strip():
                for chunk in split_text(full_text):
                    await context.bot.send_message(
                        chat_id=chat_id, text=chunk, disable_web_page_preview=True
                    )
        else:
            local_path = item.get("path")
            file_input = (
                local_path
                if local_path and Path(local_path).is_file()
                else item.get("file_id")
            )
            if file_input:
                await send_media(
                    context.bot,
                    chat_id,
                    content_type,
                    file_input,
                    caption=None,
                    reply_markup=None,
                )
            else:
                await context.bot.send_message(
                    chat_id=chat_id,
                    text="⚠️ Не удалось повторно показать файл (нет file_id).",
                )
    except TelegramError as exc:
        logger.warning("Не вдалося показати контент пропозиції: %s", exc)

    text = proposal_admin_text(item)
    if content_type != "text":
        local_path = item.get("path")
        has_file = bool(item.get("file_id")) or bool(
            local_path and Path(local_path).is_file()
        )
        if not has_file:
            text += (
                "\n\n⚠️ <b>Это старое предложение без file_id.</b> "
                "Опубликовать его можно кнопкой под оригинальным сообщением с медиа; "
                "здесь доступны отклонение и смена категории."
            )
    card = await context.bot.send_message(
        chat_id=chat_id,
        text=text,
        parse_mode=ParseMode.HTML,
        reply_markup=proposal_admin_keyboard(item),
    )
    item["admin_text"] = text
    pending_media[f"{chat_id}:{card.message_id}"] = item


async def _sync_join_admin_messages(
    context: ContextTypes.DEFAULT_TYPE,
    request: dict | None,
    final_text: str,
    exclude_ids: set[tuple[int, int]] | None = None,
) -> None:
    """Оновити всі старі повідомлення-заявки (прибрати кнопки, додати статус)."""
    if not request:
        return
    exclude_ids = exclude_ids or set()
    for key in request.get("admin_message_keys") or []:
        ids = _parse_chat_message_key(key)
        if ids is None or ids in exclude_ids:
            continue
        chat_id, message_id = ids
        try:
            await context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=final_text,
                parse_mode=ParseMode.HTML,
                reply_markup=None,
            )
        except TelegramError:
            pass


def _admin_message_is_media(message) -> bool:
    return bool(
        message is not None
        and (
            getattr(message, "photo", None)
            or getattr(message, "video", None)
            or getattr(message, "video_note", None)
        )
    )


async def _finish_admin_item(query, item: dict | None, message, suffix: str) -> None:
    if item is not None and item.get("admin_text"):
        base_text = proposal_admin_text(item)
        item["admin_text"] = base_text
        try:
            await query.edit_message_text(
                text=base_text + "\n\n" + suffix,
                parse_mode=ParseMode.HTML,
                reply_markup=None,
            )
            return
        except TelegramError:
            # Старе медіа-повідомлення: текст не редагується — оновлюємо caption.
            base_caption = (
                item.get("admin_caption")
                or "📥 <b>Материал на модерацию</b>"
            )
            await _edit_admin_caption(query, base_caption + "\n\n" + suffix)
            return
    base_caption = (
        item.get("admin_caption") if item else _message_html_caption(message)
    ) or (
        "📥 <b>Материал на модерацию</b>\n\n"
        f"ID пользователя: <code>{item.get('user_id', '?') if item else '?'}</code>"
    )
    await _edit_admin_caption(query, base_caption + "\n\n" + suffix)


async def _send_proposal_to_target(
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int | str,
    thread_id: int | None,
    content_type: str,
    full_text: str,
    file_input: str | None,
    sig_line: str | None,
    sig_caption: str | None,
) -> list[tuple[int | str, int]]:
    """Надіслати контент в одну ціль (канал або чат/тему). Повертає список (chat_id, message_id)."""
    published: list[tuple[int | str, int]] = []
    if content_type == "text":
        for chunk in split_text(full_text):
            msg = await context.bot.send_message(
                chat_id=chat_id,
                message_thread_id=thread_id,
                text=chunk,
                disable_web_page_preview=True,
            )
            published.append((chat_id, msg.message_id))
        return published

    if not file_input:
        raise TelegramError("Файл предложения не найден")

    if content_type == "video_note":
        # Bot API не підтримує has_spoiler для video_note, тому для спойлера
        # публікуємо кружок як звичайне відео (формат змінюється, спойлер працює).
        msg = await send_media(
            context.bot,
            chat_id,
            "video",
            file_input,
            caption=None,
            reply_markup=None,
            message_thread_id=thread_id,
            has_spoiler=True,
        )
        published.append((chat_id, msg.message_id))
        if sig_line:
            msg2 = await context.bot.send_message(
                chat_id=chat_id,
                message_thread_id=thread_id,
                text=sig_line,
                reply_to_message_id=msg.message_id,
                allow_sending_without_reply=True,
            )
            published.append((chat_id, msg2.message_id))
        return published

    msg = await send_media(
        context.bot,
        chat_id,
        content_type,
        file_input,
        caption=sig_caption,
        reply_markup=None,
        message_thread_id=thread_id,
        has_spoiler=True,
    )
    published.append((chat_id, msg.message_id))
    return published


async def _rollback_published(
    context: ContextTypes.DEFAULT_TYPE, published: list[tuple[int | str, int]]
) -> None:
    for chat_id, message_id in reversed(published):
        try:
            await context.bot.delete_message(chat_id=chat_id, message_id=message_id)
        except TelegramError as exc:
            logger.warning(
                "Не вдалося відкотити повідомлення %s:%s: %s", chat_id, message_id, exc
            )


FALLBACK_TARGET_LABELS = {
    "channel": "📢 Канал",
    "chat_media": "💬 Чат: Медиа",
    "chat_stories": "💬 Чат: Истории",
}
FALLBACK_TARGET_ORDER = ("channel", "chat_media", "chat_stories")


def fallback_target_info(target: str) -> tuple[int | str, int | None] | None:
    """Повертає (chat_id, thread_id) для напрямку або None, якщо напрямок не налаштований."""
    if target == "channel":
        if not CROSSPOST_CHANNEL_ID:
            return None
        return CROSSPOST_CHANNEL_ID, None
    if target == "chat_media":
        if not CHAT_ID or TOPIC_ID_MEDIA is None:
            return None
        return CHAT_ID, TOPIC_ID_MEDIA
    if target == "chat_stories":
        if not CHAT_ID or TOPIC_ID_STORIES is None:
            return None
        return CHAT_ID, TOPIC_ID_STORIES
    return None


def _fallback_configured_targets() -> list[str]:
    return [t for t in FALLBACK_TARGET_ORDER if fallback_target_info(t) is not None]


def _fallback_default_selection(item: dict) -> list[str]:
    configured = _fallback_configured_targets()
    selected: list[str] = []
    if "channel" in configured:
        selected.append("channel")
    category_target = (
        "chat_media" if item.get("category", "media") == "media" else "chat_stories"
    )
    if category_target in configured and category_target not in selected:
        selected.append(category_target)
    if not selected and configured:
        selected.append(configured[0])
    return selected


def _fallback_prompt_text(item: dict, error: str | None = None) -> str:
    error_text = str(error or item.get("fallback_error") or "неизвестная ошибка")
    selected = [
        t
        for t in (item.get("fallback_selected") or [])
        if t in FALLBACK_TARGET_LABELS
    ]
    lines = [
        "⚠️ <b>Не удалось опубликовать предложение автоматически.</b>",
        "",
        f"Ошибка: <code>{html.escape(error_text)}</code>",
        "",
        "<b>Доступные направления:</b>",
    ]
    for target in FALLBACK_TARGET_ORDER:
        label = FALLBACK_TARGET_LABELS[target]
        if fallback_target_info(target) is None:
            lines.append(f"• {label} — ❌ не настроен")
        elif target in selected:
            lines.append(f"• {label} — ✅ выбран")
        else:
            lines.append(f"• {label} — ⬜ не выбран")
    if not _fallback_configured_targets():
        lines += [
            "",
            "Ни одно направление не настроено. Проверьте <code>CROSSPOST_CHANNEL_ID</code>, "
            "<code>CHAT_ID</code>, <code>TOPIC_ID_MEDIA</code>/<code>TOPIC_ID_STORIES</code>.",
        ]
    else:
        lines += [
            "",
            "Выберите одно или несколько направлений кнопками ниже и нажмите "
            "«Опубликовать выбранное».",
        ]
    return "\n".join(lines)


def _fallback_prompt_keyboard(item: dict) -> InlineKeyboardMarkup | None:
    proposal_id = item.get("id")
    if not proposal_id:
        return None
    selected = set(item.get("fallback_selected") or [])
    configured = _fallback_configured_targets()
    if not configured:
        return None
    rows: list[list[InlineKeyboardButton]] = []
    toggle_buttons = []
    for target in configured:
        mark = "☑️" if target in selected else "⬜"
        toggle_buttons.append(
            InlineKeyboardButton(
                f"{mark} {FALLBACK_TARGET_LABELS[target]}",
                callback_data=f"fallback:toggle:{proposal_id}:{target}",
            )
        )
    # По дві кнопки в рядку для зручності.
    for i in range(0, len(toggle_buttons), 2):
        rows.append(toggle_buttons[i : i + 2])
    count = len([t for t in selected if t in configured])
    apply_label = "✅ Опубликовать выбранное"
    if count:
        apply_label += f" ({count})"
    rows.append(
        [
            InlineKeyboardButton(
                apply_label, callback_data=f"fallback:publish:{proposal_id}"
            )
        ]
    )
    return InlineKeyboardMarkup(rows)


async def _sync_fallback_messages(
    context: ContextTypes.DEFAULT_TYPE,
    item: dict,
    text: str,
    reply_markup: InlineKeyboardMarkup | None,
    exclude_ids: set[tuple[int, int]] | None = None,
) -> None:
    exclude_ids = exclude_ids or set()
    for key in list(item.get("fallback_message_keys") or []):
        ids = _parse_chat_message_key(str(key))
        if ids is None or ids in exclude_ids:
            continue
        chat_id, message_id = ids
        try:
            await context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=reply_markup,
            )
        except TelegramError as exc:
            logger.warning(
                "Не вдалося оновити fallback-повідомлення %s:%s: %s",
                chat_id,
                message_id,
                exc,
            )


async def _send_or_update_fallback_prompt(
    context: ContextTypes.DEFAULT_TYPE, item: dict, error: str
) -> None:
    text = _fallback_prompt_text(item, error)
    keyboard = _fallback_prompt_keyboard(item)
    if item.get("fallback_message_keys"):
        await _sync_fallback_messages(context, item, text, keyboard)
        state.save()
        return
    for admin_id in sorted(ADMIN_IDS):
        try:
            msg = await context.bot.send_message(
                chat_id=admin_id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=keyboard,
            )
            item.setdefault("fallback_message_keys", []).append(
                f"{admin_id}:{msg.message_id}"
            )
        except TelegramError as exc:
            logger.warning(
                "Не вдалося надіслати fallback-підказку адміністратору %s: %s",
                admin_id,
                exc,
            )
    state.save()


async def _handle_publish_failure(
    context: ContextTypes.DEFAULT_TYPE, item: dict | None, error: str
) -> None:
    if item is None:
        await notify_admins(
            context,
            "❌ <b>Не удалось опубликовать предложение.</b>\n\n"
            f"Ошибка: <code>{html.escape(str(error))}</code>",
        )
        return
    _prepare_proposal_for_view(item)
    item["status"] = "pending"
    item["fallback_error"] = str(error)
    if not item.get("fallback_selected"):
        item["fallback_selected"] = _fallback_default_selection(item)
    state.save()
    await _send_or_update_fallback_prompt(context, item, str(error))


def _prepare_proposal_payload(item: dict) -> tuple[str, str, str | None, str | None, str | None]:
    """Підготувати (content_type, full_text, file_input, sig_line, sig_caption)."""
    content_type = item.get("content_type") or item.get("media_type")
    text_parts = list(item.get("text_parts") or [])
    if text_parts:
        content_type = "text"
    fmt = item.get("format", "anon")
    sig = item.get("signature") if fmt == "signed" else None
    sig_line = signature_line(sig)
    sig_caption = html.escape(sig_line) if sig_line else None
    full_text = ""
    file_input: str | None = None
    if content_type == "text":
        full_text = "\n".join(text_parts)
        if sig_line:
            full_text = full_text + "\n\n" + sig_line
        if not full_text.strip():
            raise TelegramError("Текст предложения пуст")
    else:
        local_path = item.get("path")
        if local_path and Path(local_path).is_file():
            file_input = local_path
        elif item.get("file_id"):
            file_input = item.get("file_id")
        if not content_type or not file_input:
            raise TelegramError("Файл предложения не найден")
    return content_type, full_text, file_input, sig_line, sig_caption


def _find_proposal_by_id(proposal_id: str) -> dict | None:
    for item in pending_media.values():
        if str(item.get("id") or "") == str(proposal_id):
            return item
    return None


async def handle_fallback_callback(
    query, action: str, payload: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    if action not in ("toggle", "publish"):
        await query.answer()
        return

    if action == "toggle":
        proposal_id, _, target = payload.partition(":")
        if target not in FALLBACK_TARGET_LABELS:
            await query.answer("Неизвестное направление.", show_alert=True)
            return
        item = _find_proposal_by_id(proposal_id)
        if item is None or _proposal_group_status(item) != "pending":
            await query.answer("Предложение уже обработано.", show_alert=True)
            return
        if fallback_target_info(target) is None:
            await query.answer("Это направление не настроено.", show_alert=True)
            return
        selected = [
            t
            for t in (item.get("fallback_selected") or [])
            if t in FALLBACK_TARGET_LABELS
        ]
        if target in selected:
            selected.remove(target)
            toast = "Направление убрано"
        else:
            selected.append(target)
            toast = "Направление выбрано"
        item["fallback_selected"] = selected
        state.save()
        await query.answer(toast)
        await _sync_fallback_messages(
            context,
            item,
            _fallback_prompt_text(item),
            _fallback_prompt_keyboard(item),
        )
        return

    # publish
    proposal_id = payload
    item = _find_proposal_by_id(proposal_id)
    if item is None or _proposal_group_status(item) != "pending":
        await query.answer("Предложение уже обработано.", show_alert=True)
        return
    configured = _fallback_configured_targets()
    selected = [
        t
        for t in (item.get("fallback_selected") or [])
        if t in FALLBACK_TARGET_LABELS and t in configured
    ]
    if not selected:
        await query.answer(
            "Выберите хотя бы одно доступное направление.", show_alert=True
        )
        return
    lock_key = f"fallback:{proposal_id}"
    if lock_key in media_in_progress:
        await query.answer("Публикация уже выполняется.", show_alert=True)
        return
    await query.answer()
    media_in_progress.add(lock_key)
    try:
        try:
            content_type, full_text, file_input, sig_line, sig_caption = (
                _prepare_proposal_payload(item)
            )
            payload_error = None
        except TelegramError as exc:
            content_type = ""
            full_text = ""
            file_input = None
            sig_line = None
            sig_caption = None
            payload_error = str(exc)

        results: list[tuple[str, bool, str]] = []
        successes: list[str] = []
        chat_story_ids: list[int] = []
        channel_story_ids: list[int] = []
        if payload_error:
            results = [(t, False, payload_error) for t in selected]
        else:
            for target in selected:
                info = fallback_target_info(target)
                label = FALLBACK_TARGET_LABELS.get(target, target)
                if info is None:
                    results.append((target, False, "направление не настроено"))
                    continue
                chat_id, thread_id = info
                try:
                    sent_messages = await _send_proposal_to_target(
                        context,
                        chat_id,
                        thread_id,
                        content_type,
                        full_text,
                        file_input,
                        sig_line,
                        sig_caption,
                    )
                    results.append((target, True, "опубликовано"))
                    successes.append(target)
                    sent_ids = [int(mid) for _, mid in sent_messages]
                    if target == "channel":
                        channel_story_ids.extend(sent_ids)
                    elif target == "chat_stories":
                        chat_story_ids.extend(sent_ids)
                except TelegramError as exc:
                    results.append((target, False, str(exc)))

        lines = ["📦 <b>Результат публикации:</b>"]
        for target, ok, message in results:
            label = FALLBACK_TARGET_LABELS.get(target, target)
            if ok:
                lines.append(f"✅ {label}: опубликовано")
            else:
                lines.append(f"❌ {label}: {html.escape(str(message))}")
        result_text = "\n".join(lines)

        if successes:
            item["status"] = "approved"
            item["published_targets"] = successes
            item["fallback_selected"] = []
            item["fallback_error"] = ""
            _mark_proposal_group(item, "approved")
            remove_media_file(item.get("path"))
            if content_type == "text" and chat_story_ids:
                _record_published_story(
                    item, chat_story_ids, channel_story_ids
                )
            state.save()
            await _sync_proposal_group(context, item, result_text)
            await _sync_fallback_messages(context, item, result_text, None)

            channel_ok = "channel" in successes
            chat_ok = any(t.startswith("chat_") for t in successes)
            if channel_ok and chat_ok:
                where = " в канале и чате"
            elif channel_ok:
                where = " в канале"
            else:
                where = " в чате"
            if content_type == "text":
                user_text = f"✅ Ваше предложение опубликовано{where}"
            else:
                user_text = f"✅ Ваш материал опубликован{where}"
            user_text += " с подписью." if sig_line else " анонимно, от имени бота."
            recipient_id = item.get("user_id")
            if isinstance(recipient_id, int):
                try:
                    await context.bot.send_message(chat_id=recipient_id, text=user_text)
                except TelegramError as exc:
                    logger.warning(
                        "Не вдалося повідомити користувача %s: %s", recipient_id, exc
                    )
        else:
            # Нічого не опубліковано — залишаємо кнопки для повтору/іншого вибору.
            item["status"] = "pending"
            item["fallback_selected"] = selected
            item["fallback_error"] = "; ".join(
                f"{FALLBACK_TARGET_LABELS.get(t, t)}: {m}" for t, _, m in results
            )
            state.save()
            text = _fallback_prompt_text(item) + "\n\n" + result_text
            await _sync_fallback_messages(
                context, item, text, _fallback_prompt_keyboard(item)
            )
    finally:
        media_in_progress.discard(lock_key)
        state.save()


def _record_published_story(
    item: dict,
    chat_message_ids: list[int],
    channel_message_ids: list[int] | None = None,
) -> dict | None:
    ctype = item.get("content_type") or item.get("media_type")
    text_parts = list(item.get("text_parts") or [])
    if text_parts:
        ctype = "text"
    if ctype != "text" or not chat_message_ids:
        return None
    story_id = "story_" + str(item.get("id") or uuid.uuid4().hex[:10])
    record = {
        "id": story_id,
        "proposal_id": item.get("id"),
        "user_id": item.get("user_id"),
        "label": item.get("label"),
        "format": item.get("format", "anon"),
        "signature": item.get("signature"),
        "text": "\n".join(text_parts),
        "chat_message_ids": [int(x) for x in chat_message_ids],
        "channel_message_ids": [int(x) for x in (channel_message_ids or [])],
        "chat_id": CHAT_ID,
        "channel_id": CROSSPOST_CHANNEL_ID,
        "published_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "edited_at": None,
        "status": "published",
        "admin_message_keys": [],
    }
    previous = published_stories.get(story_id)
    if previous and previous.get("admin_message_keys"):
        record["admin_message_keys"] = list(previous["admin_message_keys"])
    published_stories[story_id] = record
    state.save()
    return record


async def handle_media_action(
    query, action: str, payload: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    if action not in ("approve", "reject", "category"):
        await query.answer()
        return

    key = _callback_message_key(query)
    message = query.message
    item = pending_media.get(key) or pending_media.get(payload)

    if item is not None and _proposal_group_status(item) != "pending":
        await query.answer("Предложение уже обработано.", show_alert=True)
        return

    # ----- Смена категории (только для новых предложений) -----
    if action == "category":
        if item is None or not item.get("admin_text"):
            await query.answer(
                "Смена категории доступна только для новых предложений.",
                show_alert=True,
            )
            return
        if item.get("status") != "pending":
            await query.answer("Предложение уже обработано.", show_alert=True)
            return
        await query.answer()
        item["category"] = (
            "story" if item.get("category", "media") == "media" else "media"
        )
        await _sync_proposal_category(context, item)
        state.save()
        return

    # ----- Схвалення / відхилення -----
    if key in media_processed or key in media_in_progress:
        await query.answer("Предложение уже обработано.", show_alert=True)
        return

    user_id = _resolve_user_id(
        payload, message, item.get("user_id") if item else None
    )
    if user_id is None:
        await query.answer("Некорректные данные предложения.", show_alert=True)
        return

    await query.answer()
    if action == "approve":
        pending_rejections.pop(query.from_user.id, None)
    media_in_progress.add(key)
    try:
        if action == "reject":
            await _begin_rejection_prompt(
                query,
                context,
                {
                    "kind": "media",
                    "key": key,
                    "payload": payload,
                    "user_id": user_id,
                    "base_caption": (
                        (item.get("admin_caption") if item else None)
                        or _message_html_caption(message)
                    ),
                },
            )
            return

        # ----- Публикация -----
        category = item.get("category", "media") if item else "media"
        if not CHAT_ID:
            await _handle_publish_failure(
                context, item, "CHAT_ID не настроен (нужен для публикации в чат)"
            )
            return

        if not CROSSPOST_CHANNEL_ID:
            await _handle_publish_failure(
                context, item, "CROSSPOST_CHANNEL_ID не настроен (канал недоступен)"
            )
            return

        topic_id = target_topic_id(category)
        if topic_id is None:
            env_name = "TOPIC_ID_MEDIA" if category == "media" else "TOPIC_ID_STORIES"
            await _handle_publish_failure(
                context, item, f"{env_name} не настроена (тема чата недоступна)"
            )
            return

        fmt = item.get("format", "anon") if item else "anon"
        sig = item.get("signature") if item and fmt == "signed" else None
        sig_line = signature_line(sig)
        # Для caption (parse_mode=HTML) підпис потрібно екранувати.
        sig_caption = html.escape(sig_line) if sig_line else None

        content_type = None
        text_parts: list[str] = []
        if item is not None:
            content_type = item.get("content_type") or item.get("media_type")
            text_parts = list(item.get("text_parts") or [])
            if text_parts:
                content_type = "text"

        # Старі (legacy) повідомлення-прев'ю з фото/відео в підписі
        photo_sizes = getattr(message, "photo", None) if message is not None else None
        video = getattr(message, "video", None) if message is not None else None
        video_note_obj = (
            getattr(message, "video_note", None) if message is not None else None
        )
        if not content_type:
            if photo_sizes:
                content_type = "photo"
            elif video is not None:
                content_type = "video"
            elif video_note_obj is not None:
                content_type = "video_note"

        if item is not None:
            item["status"] = "processing"

        # Готуємо контент (текст або файл) один раз для обох цілей.
        file_input: str | None = None
        full_text = ""
        if content_type == "text":
            full_text = "\n".join(text_parts)
            if sig_line:
                full_text = full_text + "\n\n" + sig_line
        else:
            local_path = item.get("path") if item else None
            if local_path and Path(local_path).is_file():
                file_input = local_path
            elif item and item.get("file_id"):
                file_input = item.get("file_id")
            elif content_type == "photo" and photo_sizes:
                file_input = photo_sizes[-1].file_id
            elif content_type == "video" and video is not None:
                file_input = video.file_id
            elif content_type == "video_note" and video_note_obj is not None:
                file_input = video_note_obj.file_id

        published: list[tuple[int | str, int]] = []
        channel_messages: list[tuple[int | str, int]] = []
        chat_messages: list[tuple[int | str, int]] = []
        try:
            if content_type == "text" and not full_text.strip():
                raise TelegramError("Текст предложения пуст")
            if content_type != "text" and (not content_type or not file_input):
                raise TelegramError("Файл предложения не найден")

            # Спочатку канал (без тем), потім чат/тему. Спойлер — лише для медіа.
            # Якщо будь-який крок не вдався — видаляємо все вже опубліковане,
            # щоб не було дублювання і часткової публікації.
            channel_messages = await _send_proposal_to_target(
                context,
                CROSSPOST_CHANNEL_ID,
                None,
                content_type,
                full_text,
                file_input,
                sig_line,
                sig_caption,
            )
            published.extend(channel_messages)
            chat_messages = await _send_proposal_to_target(
                context,
                CHAT_ID,
                topic_id,
                content_type,
                full_text,
                file_input,
                sig_line,
                sig_caption,
            )
            published.extend(chat_messages)
        except TelegramError as exc:
            logger.error("Не вдалося опублікувати пропозицію %s: %s", key, exc)
            await _rollback_published(context, published)
            if item is not None:
                item["status"] = "pending"
            await _handle_publish_failure(context, item, str(exc))
            return

        if content_type == "text":
            user_text = "✅ Ваше предложение опубликовано в чате и канале"
        else:
            user_text = "✅ Ваш материал опубликован в чате и канале"
        user_text += " с подписью." if sig_line else " анонимно, от имени бота."

        media_processed.add(key)
        if item is not None:
            _mark_proposal_group(item, "approved")
            remove_media_file(item.get("path"))
            if (
                content_type == "text"
                and item.get("category") == "story"
                and chat_messages
            ):
                _record_published_story(
                    item,
                    [int(mid) for _, mid in chat_messages],
                    [int(mid) for _, mid in channel_messages],
                )
        result_suffix = (
            "✅ <b>Опубликовано (с подписью)</b>"
            if sig_line
            else "✅ <b>Опубликовано анонимно</b>"
        )
        await _finish_admin_item(query, item, message, result_suffix)
        if item is not None:
            await _sync_proposal_group(
                context, item, result_suffix, exclude_ids=_query_ids_set(query)
            )
        try:
            await context.bot.send_message(chat_id=user_id, text=user_text)
        except TelegramError as exc:
            logger.warning("Не вдалося повідомити користувача %s: %s", user_id, exc)
    finally:
        media_in_progress.discard(key)
        state.save()


async def _edit_admin_text(query, text: str) -> None:
    try:
        await query.edit_message_text(
            text=text, parse_mode=ParseMode.HTML, reply_markup=None
        )
    except TelegramError as exc:
        logger.warning("Не вдалося оновити повідомлення адміністратора: %s", exc)
        await _drop_keyboard(query)


async def _edit_admin_caption(query, caption: str) -> None:
    try:
        await query.edit_message_caption(
            caption=caption, parse_mode=ParseMode.HTML, reply_markup=None
        )
    except TelegramError as exc:
        logger.warning("Не вдалося оновити підпис медіа: %s", exc)
        await _drop_keyboard(query)


async def _drop_keyboard(query) -> None:
    """Прибрати inline-кнопки, навіть якщо текст/підпис оновити не вдалося."""
    try:
        await query.edit_message_reply_markup(reply_markup=None)
    except TelegramError as exc:
        logger.warning("Не вдалося прибрати кнопки: %s", exc)


# ---------------------------------------------------------------------------
# Помилки
# ---------------------------------------------------------------------------


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    logger.error("Помилка під час обробки оновлення: %s", context.error, exc_info=context.error)


# ---------------------------------------------------------------------------
# Webhook-сервер для Render.com
# ---------------------------------------------------------------------------


async def setup_bot_profile(application: Application) -> None:
    """Опис бота, команди та підказки."""
    bot = application.bot
    try:
        me = await bot.get_me()
    except TelegramError as exc:
        logger.warning("Не вдалося отримати дані бота: %s", exc)
        return

    description = (
        "📸 Отправляйте сюда фото и видео — после одобрения они публикуются "
        "в канале анонимно, от имени бота.\n"
        "🔐 Также здесь можно подать заявку на вступление в чат.\n"
        f"🤖 Бот: @{me.username}"
    )
    try:
        await bot.set_my_description(description=description)
        await bot.set_my_short_description(
            short_description=(
                "Анонимная публикация фото/видео и заявки на вступление в чат."
            )
        )
    except TelegramError as exc:
        logger.warning("Не вдалося оновити опис бота: %s", exc)

    # Команди для звичайних користувачів.
    try:
        await bot.set_my_commands(
            [BotCommand("start", "Запустить бота")],
            scope=BotCommandScopeDefault(),
        )
    except TelegramError as exc:
        logger.warning("Не вдалося встановити команди: %s", exc)

    # Команди для адміністраторів (видно лише в їхніх чатах з ботом).
    admin_commands = [
        BotCommand("start", "Запустить бота"),
        BotCommand("settings", "Настройки бота"),
    ]
    for admin_id in sorted(ADMIN_IDS):
        try:
            await bot.set_my_commands(
                admin_commands, scope=BotCommandScopeChat(chat_id=admin_id)
            )
        except TelegramError as exc:
            logger.warning("Не вдалося встановити команди для %s: %s", admin_id, exc)

    await _diagnose_chat_target(bot)


async def _diagnose_chat_target(bot) -> None:
    """При старте проверяем, что бот действительно видит чат для публикаций."""
    if CHAT_ID is None:
        text = (
            "⚠️ <b>Чат для публикаций не настроен.</b>\n\n"
            "Откройте /settings → «🎯 Чат для публикаций» → «✏️ Изменить чат» "
            "и укажите ID чата (например, <code>-1001234567890</code>) или @username."
        )
    else:
        try:
            chat = await bot.get_chat(CHAT_ID)
            logger.info(
                "Чат для публикаций доступен: %s (ID %s)",
                getattr(chat, "title", None),
                chat.id,
            )
            warnings: list[str] = []
            missing_topics = []
            if TOPIC_ID_MEDIA is None:
                missing_topics.append("TOPIC_ID_MEDIA (тема «Медиа»)")
            if TOPIC_ID_STORIES is None:
                missing_topics.append("TOPIC_ID_STORIES (тема «Истории»)")
            if TOPIC_ID_TASKS is None:
                missing_topics.append("TOPIC_ID_TASKS (тема «Каталог заданий»)")
            if TOPIC_ID_PATIENCE is None:
                missing_topics.append("TOPIC_ID_PATIENCE (тема для слова «потерпеть»)")
            if missing_topics:
                warnings.append(
                    "⚠️ <b>Не настроены темы форума.</b>\n\n"
                    + "\n".join(
                        f"• <code>{html.escape(x.split(' ')[0])}</code> — {html.escape(x.split(' ', 1)[1])}"
                        for x in missing_topics
                    )
                    + "\n\nДобавьте ID тем (thread) в переменные среды Render и перезапустите бота."
                )
            if not CROSSPOST_CHANNEL_ID:
                warnings.append(
                    "⚠️ <b>CROSSPOST_CHANNEL_ID не настроен.</b>\n\n"
                    "Добавьте ID канала/группы для дублирования публикаций. "
                    "Без него кнопка «Опубликовать» не будет публиковать предложения."
                )
            else:
                try:
                    channel = await bot.get_chat(CROSSPOST_CHANNEL_ID)
                    logger.info(
                        "Канал для дублирования доступен: %s (ID %s)",
                        getattr(channel, "title", None),
                        channel.id,
                    )
                except TelegramError as exc:
                    logger.error("Канал для дублирования %r недоступен: %s", CROSSPOST_CHANNEL_ID, exc)
                    warnings.append(
                        "⚠️ <b>Канал для дублирования недоступен.</b>\n\n"
                        f"Значение: <code>{html.escape(str(CROSSPOST_CHANNEL_ID))}</code>\n"
                        f"Ошибка: <code>{html.escape(str(exc))}</code>\n\n"
                        "Проверьте <code>CROSSPOST_CHANNEL_ID</code> и права бота в канале."
                    )
            for warning in warnings:
                for admin_id in sorted(ADMIN_IDS):
                    try:
                        await bot.send_message(
                            chat_id=admin_id, text=warning, parse_mode=ParseMode.HTML
                        )
                    except TelegramError as exc:
                        logger.warning(
                            "Не вдалося попередити адміністратора %s: %s", admin_id, exc
                        )
            return
        except TelegramError as exc:
            logger.error("Чат для публикаций %r недоступен: %s", CHAT_ID, exc)
            text = (
                "⚠️ <b>Чат для публикаций недоступен.</b>\n\n"
                f"Текущее значение: <code>{html.escape(str(CHAT_ID))}</code>\n"
                f"Ошибка Telegram: <code>{html.escape(str(exc))}</code>\n\n"
                "Откройте /settings → «🎯 Чат для публикаций» → «✏️ Изменить чат» "
                "и укажите правильный ID или @username.\n"
                "Проверьте, что бот добавлен в этот чат и является администратором."
            )
    for admin_id in sorted(ADMIN_IDS):
        try:
            await bot.send_message(chat_id=admin_id, text=text, parse_mode=ParseMode.HTML)
        except TelegramError as exc:
            logger.warning("Не вдалося попередити адміністратора %s: %s", admin_id, exc)


async def webhook_handler(request: web.Request) -> web.Response:
    if request.headers.get("X-Telegram-Bot-Api-Secret-Token") != WEBHOOK_SECRET:
        return web.Response(status=403, text="forbidden")

    try:
        data = await request.json()
    except Exception:
        return web.Response(status=400, text="bad request")

    application: Application = request.app["ptb_app"]
    try:
        update = Update.de_json(data, application.bot)
        if update is not None:
            await application.process_update(update)
    except Exception:
        logger.exception("Помилка обробки webhook-оновлення")
    return web.Response(text="ok")


async def health_handler(_: web.Request) -> web.Response:
    return web.Response(text="ok")


async def on_startup(app: web.Application) -> None:
    global CHAT_ID
    application: Application = app["ptb_app"]

    # Сначала подтягиваем актуальное состояние из внешней БД (Upstash Redis),
    # чтобы переживать деплой/перезапуск Render.
    await state.load_remote()
    CHAT_ID = state.chat_id if state.chat_id is not None else ENV_CHAT_ID

    await application.initialize()
    await application.start()

    public_url = os.getenv("WEBHOOK_URL", "").strip()
    if not public_url:
        host = os.getenv("RENDER_EXTERNAL_HOSTNAME", "").strip()
        if not host:
            raise RuntimeError(
                "Не задано RENDER_EXTERNAL_HOSTNAME або WEBHOOK_URL. "
                "На Render.com змінна RENDER_EXTERNAL_HOSTNAME додається автоматично."
            )
        public_url = f"https://{host}/webhook"

    await application.bot.set_webhook(
        url=public_url,
        secret_token=WEBHOOK_SECRET,
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=False,
    )
    await setup_bot_profile(application)
    logger.info("Webhook встановлено: %s", public_url)


async def on_cleanup(app: web.Application) -> None:
    application: Application = app["ptb_app"]
    try:
        await state.flush_remote()
    except Exception:
        logger.exception("Не вдалося дочекатися збереження стану")
    try:
        await application.stop()
        await application.shutdown()
    except Exception:
        logger.exception("Помилка під час зупинки застосунку")


def create_web_app(application: Application) -> web.Application:
    web_app = web.Application()
    web_app["ptb_app"] = application
    web_app.router.add_get("/", health_handler)
    web_app.router.add_get("/health", health_handler)
    web_app.router.add_post("/webhook", webhook_handler)
    web_app.on_startup.append(on_startup)
    web_app.on_cleanup.append(on_cleanup)
    return web_app


def main() -> None:
    if not BOT_TOKEN:
        raise SystemExit(
            "Не задано токен бота. Додайте BOT_TOKEN (або TG_TOKEN) у змінні середовища."
        )

    cleanup_media_dir()

    application = ApplicationBuilder().token(BOT_TOKEN).updater(None).build()
    application.add_handler(CommandHandler("start", cmd_start))
    application.add_handler(CommandHandler("settings", cmd_settings))
    application.add_handler(CommandHandler("setwelcome", cmd_setwelcome))
    application.add_handler(CommandHandler("setchat", cmd_setchat))
    application.add_handler(CommandHandler("cancel", cmd_cancel))
    application.add_handler(
        MessageHandler(
            filters.PHOTO | filters.VIDEO | filters.VIDEO_NOTE, handle_media_input
        )
    )
    application.add_handler(
        MessageHandler(filters.TEXT & filters.ChatType.GROUPS, handle_group_text)
    )
    application.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text)
    )
    application.add_handler(CallbackQueryHandler(handle_callback))
    application.add_error_handler(error_handler)

    web_app = create_web_app(application)
    port = int(os.getenv("PORT", "10000"))
    logger.info("Запуск сервера на 0.0.0.0:%s", port)
    web.run_app(web_app, host="0.0.0.0", port=port)


if __name__ == "__main__":
    main()
