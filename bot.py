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
import re
import tempfile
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
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Update,
)
from telegram.constants import ChatMemberStatus, ParseMode
from telegram.error import BadRequest, TelegramError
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
):
    """Надіслати фото/відео/кружок як НОВЕ повідомлення (без forward і даних відправника)."""
    kwargs: dict = {"chat_id": chat_id, "reply_markup": reply_markup}
    if message_thread_id is not None:
        kwargs["message_thread_id"] = message_thread_id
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
            [InlineKeyboardButton("📊 Статус", callback_data="settings:status")],
        ]
    )


def settings_text() -> str:
    return (
        "⚙️ <b>Настройки бота</b>\n\n"
        "Выберите действие кнопкой ниже.\n"
        "Команды: <code>/setwelcome текст</code>, <code>/setchat ID_или_@username</code>."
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

    if is_admin(user.id):
        await message.reply_text(
            "🔐 Вы в режиме администратора.\n\n"
            "Нажмите кнопку ниже, чтобы открыть настройки.",
            reply_markup=InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            "⚙️ Настройки", callback_data="settings:menu"
                        )
                    ]
                ]
            ),
        )
        return

    member = await is_chat_member(context, user.id)
    text = "👋 Выберите действие:"
    if member:
        text += (
            "\n\n📤 «Предложить материал» — фото, видео, кружок или текстовая история.\n"
            "🚩 «Пожаловаться на пользователя» — сообщить администрации о нарушителе."
        )
    else:
        text += "\n\nℹ️ Предлагать материалы и жаловаться могут только участники чата."
    await message.reply_text(text, reply_markup=main_menu_keyboard(member))


def main_menu_keyboard(member: bool) -> InlineKeyboardMarkup:
    rows = []
    if member:
        rows.append(
            [InlineKeyboardButton("📤 Предложить материал", callback_data="prop:start")]
        )
        rows.append(
            [
                InlineKeyboardButton(
                    "🚩 Пожаловаться на пользователя", callback_data="report:start"
                )
            ]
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
                        "✅ Одобрить", callback_data=f"join:approve:{user.id}"
                    ),
                    InlineKeyboardButton(
                        "❌ Отклонить", callback_data=f"join:reject:{user.id}"
                    ),
                ]
            ]
        )
        sent = await notify_admins(context, admin_text, reply_markup=keyboard)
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
    if (
        not message
        or not user
        or message.chat.type != "private"
        or is_admin(user.id)
    ):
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
        if not await is_chat_member(context, user_id):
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
    if status_suffix:
        text += "\n\n" + status_suffix
    return text


def complaint_admin_keyboard(complaint_id: str, item: dict) -> InlineKeyboardMarkup:
    rows = []
    if item.get("offender_id"):
        rows.append(
            [
                InlineKeyboardButton(
                    "🚫 Забанить в чате",
                    callback_data=f"complaint:ban:{complaint_id}",
                ),
                InlineKeyboardButton(
                    "✅ Принять без действий",
                    callback_data=f"complaint:accept:{complaint_id}",
                ),
            ]
        )
    else:
        rows.append(
            [
                InlineKeyboardButton(
                    "✅ Принять без действий",
                    callback_data=f"complaint:accept:{complaint_id}",
                )
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                "❌ Отклонить", callback_data=f"complaint:reject:{complaint_id}"
            )
        ]
    )
    return InlineKeyboardMarkup(rows)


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
    sent = await notify_admins(
        context,
        complaint_admin_text(item),
        reply_markup=complaint_admin_keyboard(complaint_id, item),
    )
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


async def handle_complaint_action(
    query, action: str, complaint_id: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    if action not in ("ban", "accept", "reject"):
        await query.answer()
        return

    item = complaints.get(complaint_id)
    if item is None:
        await query.answer("Жалоба не найдена.", show_alert=True)
        return
    if item.get("status") != "pending" or complaint_id in complaint_in_progress:
        await query.answer("Жалоба уже обработана.", show_alert=True)
        return

    admin_id = query.from_user.id
    offender_label = complaint_offender_label(item)

    if action == "ban":
        if not CHAT_ID:
            await query.answer("CHAT_ID не настроен.", show_alert=True)
            return
        offender_id = item.get("offender_id")
        if not offender_id:
            await query.answer(
                "ID нарушителя неизвестен — заблокируйте вручную.", show_alert=True
            )
            return
        await query.answer()
        complaint_in_progress.add(complaint_id)
        try:
            await context.bot.ban_chat_member(chat_id=CHAT_ID, user_id=offender_id)
        except TelegramError as exc:
            logger.error("Не вдалося забанити %s за скаргою %s: %s", offender_id, complaint_id, exc)
            try:
                await context.bot.send_message(
                    chat_id=admin_id,
                    text=(
                        "❌ Не удалось забанить пользователя "
                        f"{offender_label} в чате:\n<code>{html.escape(str(exc))}</code>\n\n"
                        "Проверьте, что бот — администратор с правом блокировки, "
                        "и попробуйте ещё раз."
                    ),
                    parse_mode=ParseMode.HTML,
                )
            except TelegramError:
                pass
            return
        finally:
            complaint_in_progress.discard(complaint_id)

        item["status"] = "accepted"
        item["action"] = "ban"
        item["processed_by"] = admin_id
        item["processed_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        state.save()
        await _edit_admin_text(
            query,
            complaint_admin_text(item)
            + "\n\n✅ <b>Жалоба принята</b>\n"
            + f"Нарушитель {offender_label} забанен в чате.",
        )
        await _notify_reporter(
            context,
            item,
            "✅ Ваша жалоба принята. Нарушитель заблокирован в чате.",
        )
        return

    await query.answer()
    item["status"] = "accepted" if action == "accept" else "rejected"
    item["action"] = "none"
    item["processed_by"] = admin_id
    item["processed_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    state.save()
    if action == "accept":
        await _edit_admin_text(
            query, complaint_admin_text(item) + "\n\n✅ <b>Жалоба принята</b> (без блокировки)"
        )
        await _notify_reporter(
            context, item, "✅ Ваша жалоба принята. Спасибо за обращение."
        )
    else:
        await _edit_admin_text(
            query, complaint_admin_text(item) + "\n\n❌ <b>Отклонено</b>"
        )
        await _notify_reporter(context, item, "❌ Ваша жалоба отклонена.")


async def _notify_reporter(context: ContextTypes.DEFAULT_TYPE, item: dict, text: str) -> None:
    reporter_id = item.get("reporter_id")
    if not isinstance(reporter_id, int):
        return
    try:
        await context.bot.send_message(chat_id=reporter_id, text=text)
    except TelegramError as exc:
        logger.warning("Не вдалося повідомити заявника %s: %s", reporter_id, exc)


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
        pending = [r for r in join_requests.values() if r.get("status") == "pending"]
        lines = ["📋 <b>Текущие заявки на вступление</b>", ""]
        if not pending:
            lines.append("Заявок на вступление нет.")
        else:
            lines.append(f"Всего заявок: <b>{len(pending)}</b>\n")
            for index, request in enumerate(pending[:30], start=1):
                label = request.get("label") or f"ID <code>{request.get('user_id', '?')}</code>"
                reply_text = (request.get("reply_text") or "").strip().replace("\n", " ")
                if len(reply_text) > 150:
                    reply_text = reply_text[:150] + "…"
                lines.append(
                    f"{index}. {label} — ID <code>{request.get('user_id', '?')}</code>\n"
                    f"   Ответ: <i>{html.escape(reply_text)}</i>"
                )
            if len(pending) > 30:
                lines.append(f"\n…и ещё {len(pending) - 30} заявок.")
        pending_media_count = sum(
            1 for m in pending_media.values() if m.get("status") == "pending"
        )
        pending_complaints_count = sum(
            1 for c in complaints.values() if c.get("status") == "pending"
        )
        lines += [
            "",
            f"Предложений на модерации: <b>{pending_media_count}</b>",
            f"Жалоб на рассмотрении: <b>{pending_complaints_count}</b>",
            "Решение по заявке принимается кнопками «Одобрить / Отклонить» "
            "в сообщении с заявкой.",
        ]
        await query.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)
        return

    if action == "status":
        pending_joins = sum(1 for r in join_requests.values() if r["status"] == "pending")
        pending_media_count = sum(
            1 for m in pending_media.values() if m["status"] == "pending"
        )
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
        await query.message.reply_text(
            "📊 <b>Статус бота</b>\n\n"
            f"Чат для публикаций: {chat_line}\n"
            f"Тема медиа: {topic_media}\n"
            f"Тема историй: {topic_stories}\n"
            f"Заявок на вступление в очереди: {pending_joins}\n"
            f"Предложений на модерации: {pending_media_count}\n"
            f"Жалоб в очереди: {pending_complaints_count}\n"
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
    user_id = _resolve_user_id(
        payload, query.message, request.get("user_id") if request else None
    )
    if user_id is None:
        await query.answer("Некорректные данные заявки.", show_alert=True)
        return

    await query.answer()
    if action == "approve":
        pending_rejections.pop(query.from_user.id, None)
    join_in_progress.add(key)
    try:
        request_id, request = _active_join_request(user_id)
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
        await _edit_admin_text(query, base_text + "\n\n" + status)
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
                f"(до {MAX_REJECT_REASON_LENGTH} символов).\\n"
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
    suffix = f"❌ <b>Отклонено</b>\\nПричина: <i>{safe_reason}</i>"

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
        media_processed.add(key)
        item = pending_media.get(key) or pending_media.get(pending.get("payload", ""))
        if item is not None:
            item["status"] = "rejected"
            item["reject_reason"] = reason
            remove_media_file(item.get("path"))
        if chat_id is not None and message_id is not None:
            if item is not None and item.get("admin_text"):
                text = proposal_admin_text(item) + "\\n\\n" + suffix
                await _edit_text_by_ids(context, chat_id, message_id, text)
            else:
                base = (
                    (item.get("admin_caption") if item else None)
                    or pending.get("base_caption")
                    or "📥 <b>Материал на модерацию</b>"
                )
                await _edit_caption_by_ids(context, chat_id, message_id, base + "\\n\\n" + suffix)
        state.save()
        user_text = (
            "❌ К сожалению, ваше предложение отклонено модератором.\\n\\n"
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
        if chat_id is not None and message_id is not None:
            await _edit_text_by_ids(context, chat_id, message_id, base_text + "\\n\\n" + suffix)
        state.save()
        user_text = (
            "❌ К сожалению, ваша заявка на вступление отклонена.\\n\\n"
            f"Причина: {reason}"
        )
    else:
        return

    try:
        await context.bot.send_message(chat_id=user_id, text=user_text)
    except TelegramError as exc:
        logger.warning("Не вдалося повідомити користувача %s: %s", user_id, exc)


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
        item["admin_text"] = proposal_admin_text(item)
        await _edit_admin_text(query, item["admin_text"] + "\n\n" + suffix)
        return
    base_caption = (
        item.get("admin_caption") if item else _message_html_caption(message)
    ) or (
        "📥 <b>Материал на модерацию</b>\n\n"
        f"ID пользователя: <code>{item.get('user_id', '?') if item else '?'}</code>"
    )
    await _edit_admin_caption(query, base_caption + "\n\n" + suffix)


async def handle_media_action(
    query, action: str, payload: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    if action not in ("approve", "reject", "category"):
        await query.answer()
        return

    key = _callback_message_key(query)
    message = query.message
    item = pending_media.get(key) or pending_media.get(payload)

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
        item["admin_text"] = proposal_admin_text(item)
        try:
            await query.edit_message_text(
                text=item["admin_text"],
                parse_mode=ParseMode.HTML,
                reply_markup=proposal_admin_keyboard(item),
            )
        except TelegramError as exc:
            logger.warning("Не вдалося змінити категорію в повідомленні: %s", exc)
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
        if not CHAT_ID:
            await notify_admins(
                context,
                "❌ <b>CHAT_ID не настроен.</b> Добавьте переменную среды "
                "<code>CHAT_ID</code> (или <code>CHANNEL_ID</code>) с числовым ID чата/канала.",
            )
            return

        category = item.get("category", "media") if item else "media"
        topic_id = target_topic_id(category)
        if topic_id is None:
            await notify_admins(context, missing_topic_message(category))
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

        try:
            if content_type == "text":
                full_text = "\n".join(text_parts)
                if not full_text.strip():
                    raise TelegramError("Текст предложения пуст")
                if sig_line:
                    full_text = full_text + "\n\n" + sig_line
                for chunk in split_text(full_text):
                    await context.bot.send_message(
                        chat_id=CHAT_ID,
                        message_thread_id=topic_id,
                        text=chunk,
                        disable_web_page_preview=True,
                    )
                user_text = "✅ Ваше предложение опубликовано в чате"
                user_text += " с подписью." if sig_line else " анонимно, от имени бота."
            else:
                file_input: str | None = None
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

                if content_type == "photo" and not photo_sizes and item is None:
                    file_input = None

                if not content_type or not file_input:
                    raise TelegramError("Файл предложения не найден")

                if content_type == "video_note":
                    published = await send_media(
                        context.bot,
                        CHAT_ID,
                        "video_note",
                        file_input,
                        caption=None,
                        reply_markup=None,
                        message_thread_id=topic_id,
                    )
                    if sig_line:
                        # Подпись к кружку — отдельным сообщением-ответом на кружок.
                        await context.bot.send_message(
                            chat_id=CHAT_ID,
                            message_thread_id=topic_id,
                            text=sig_line,
                            reply_to_message_id=published.message_id,
                            allow_sending_without_reply=True,
                        )
                else:
                    await send_media(
                        context.bot,
                        CHAT_ID,
                        content_type,
                        file_input,
                        caption=sig_caption,
                        reply_markup=None,
                        message_thread_id=topic_id,
                    )
                user_text = "✅ Ваш материал опубликован в чате"
                user_text += " с подписью." if sig_line else " анонимно, от имени бота."
        except TelegramError as exc:
            logger.error("Не вдалося опублікувати пропозицію %s: %s", key, exc)
            if item is not None:
                item["status"] = "pending"
            await notify_admins(
                context,
                "❌ Не удалось опубликовать предложение в чате:\n"
                f"<code>{html.escape(str(exc))}</code>\n\n"
                "Проверьте, что бот является администратором чата с правом публикации, "
                "а также что темы <code>TOPIC_ID_MEDIA</code>/<code>TOPIC_ID_STORIES</code> "
                "указаны верно. Затем нажмите «Опубликовать» ещё раз.",
            )
            return

        media_processed.add(key)
        if item is not None:
            item["status"] = "approved"
            remove_media_file(item.get("path"))
        result_suffix = (
            "✅ <b>Опубликовано (с подписью)</b>"
            if sig_line
            else "✅ <b>Опубликовано анонимно</b>"
        )
        await _finish_admin_item(query, item, message, result_suffix)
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
            [BotCommand("start", "Подать заявку на вступление")],
            scope=BotCommandScopeDefault(),
        )
    except TelegramError as exc:
        logger.warning("Не вдалося встановити команди: %s", exc)

    # Команди для адміністраторів (видно лише в їхніх чатах з ботом).
    admin_commands = [
        BotCommand("start", "Панель администратора"),
        BotCommand("settings", "Настройки бота"),
        BotCommand("setwelcome", "Изменить приветственное сообщение"),
        BotCommand("setchat", "Установить чат для публикаций"),
        BotCommand("cancel", "Отменить ввод"),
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
            missing_topics = []
            if TOPIC_ID_MEDIA is None:
                missing_topics.append("TOPIC_ID_MEDIA (тема «Медиа»)")
            if TOPIC_ID_STORIES is None:
                missing_topics.append("TOPIC_ID_STORIES (тема «Истории»)")
            if missing_topics:
                warning = (
                    "⚠️ <b>Не настроены темы для публикаций.</b>\n\n"
                    + "\n".join(f"• <code>{html.escape(x.split(' ')[0])}</code> — {html.escape(x.split(' ', 1)[1])}" for x in missing_topics)
                    + "\n\nДобавьте ID тем (thread) форума в переменные среды Render "
                    "и перезапустите бота. Без них кнопка «Опубликовать» для соответствующей "
                    "категории не сработает."
                )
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
