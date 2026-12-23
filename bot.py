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

# Заявки та медіа зберігаються у state.json і відновлюються після перезапуску.
join_requests: dict[str, dict] = state.join_requests
pending_media: dict[str, dict] = state.pending_media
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
    chat_id: int,
    media_type: str,
    path: str,
    caption: str | None = None,
    reply_markup: InlineKeyboardMarkup | None = None,
):
    """Надіслати фото/відео як НОВЕ повідомлення (без forward і даних відправника)."""
    kwargs = {"chat_id": chat_id, "reply_markup": reply_markup}
    if caption:
        kwargs.update(caption=caption, parse_mode=ParseMode.HTML)
    if media_type == "photo":
        return await bot.send_photo(photo=path, **kwargs)
    return await bot.send_video(video=path, **kwargs)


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

    active_id = user_join_request.get(user.id)
    active = join_requests.get(active_id) if active_id else None
    if active and active.get("status") == "pending":
        await message.reply_text(
            "⏳ Ваша заявка уже на рассмотрении. Пожалуйста, ожидайте решения."
        )
        return

    awaiting_join_reply.add(user.id)
    await send_welcome_text(context.bot, message.chat_id, state.welcome_message)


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
    await message.reply_text("Отменено.")


# ---------------------------------------------------------------------------
# Текстові повідомлення
# ---------------------------------------------------------------------------


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user or not message.text or message.chat.type != "private":
        return

    # --- Адміністратор вводить новий текст вітального повідомлення / ID чату ---
    if is_admin(user.id):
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
            await message.reply_text(
                "Предварительный просмотр:\n\n" + new_text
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
        "Чтобы подать заявку на вступление, нажмите /start.\n"
        "Чтобы предложить фото или видео для публикации — просто отправьте их сюда."
    )


# ---------------------------------------------------------------------------
# Медіа (фото / відео)
# ---------------------------------------------------------------------------


async def handle_media(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if (
        not message
        or not user
        or message.chat.type != "private"
        or is_admin(user.id)
    ):
        return

    if message.photo:
        attachment = message.photo[-1]
        media_type = "photo"
    elif message.video:
        attachment = message.video
        media_type = "video"
    else:
        return

    if attachment.file_size and attachment.file_size > MAX_DOWNLOAD_SIZE:
        await message.reply_text(
            "❌ Файл слишком большой. Telegram позволяет боту загрузить файл до 20 МБ.\n"
            "Попробуйте отправить более короткое видео или сжатое фото."
        )
        return

    request_id = uuid.uuid4().hex[:12]
    suffix = ".jpg" if media_type == "photo" else ".mp4"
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

    label = user_label(user.username, user.full_name)
    admin_caption = (
        "📥 <b>Новый материал на модерацию</b>\n\n"
        f"От: {label}\n"
        f"ID: <code>{user.id}</code>\n"
        f"Тип: {'фото' if media_type == 'photo' else 'видео'}\n\n"
        "Опубликовать анонимно в чате?"
    )
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    "✅ Опубликовать", callback_data=f"media:approve:{user.id}"
                ),
                InlineKeyboardButton(
                    "❌ Отклонить", callback_data=f"media:reject:{user.id}"
                ),
            ]
        ]
    )

    sent = 0
    for admin_id in sorted(ADMIN_IDS):
        try:
            preview = await send_media(
                context.bot,
                admin_id,
                media_type,
                str(path),
                caption=admin_caption,
                reply_markup=keyboard,
            )
            pending_media[f"{admin_id}:{preview.message_id}"] = {
                "user_id": user.id,
                "label": label,
                "media_type": media_type,
                "path": str(path),
                "admin_caption": admin_caption,
                "status": "pending",
            }
            sent += 1
        except TelegramError as exc:
            logger.warning("Не вдалося надіслати медіа адміністратору %s: %s", admin_id, exc)

    state.save()

    if sent == 0:
        remove_media_file(str(path))
        await message.reply_text(
            "❌ Не удалось передать материал на проверку. Попробуйте позже."
        )
        return

    await message.reply_text(
        "📨 Материал получен и отправлен на проверку. "
        "Если его одобрят — он появится в чате анонимно, от имени бота."
    )


# ---------------------------------------------------------------------------
# Обробка inline-кнопок
# ---------------------------------------------------------------------------


async def handle_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not query or not query.data:
        return

    admin_id = query.from_user.id if query.from_user else None
    if not is_admin(admin_id):
        await query.answer("⛔ Недостаточно прав.", show_alert=True)
        return

    parts = query.data.split(":", 2)
    if len(parts) < 2:
        await query.answer()
        return
    category = parts[0]
    action = parts[1]
    payload = parts[2] if len(parts) > 2 else ""

    if category == "settings":
        await query.answer()
        await handle_settings_action(query, action, context)
        return

    if category == "join":
        await handle_join_action(query, action, payload, context)
        return

    if category == "media":
        await handle_media_action(query, action, payload, context)
        return

    await query.answer()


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
        lines += [
            "",
            f"Материалов на модерации: <b>{pending_media_count}</b>",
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
        await query.message.reply_text(
            "📊 <b>Статус бота</b>\n\n"
            f"Чат для публикаций: {chat_line}\n"
            f"Заявок на вступление в очереди: {pending_joins}\n"
            f"Материалов на модерации: {pending_media_count}\n"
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
            join_processed.add(key)
            if request is not None:
                request["status"] = "rejected"
            user_join_request.pop(user_id, None)
            try:
                await context.bot.send_message(
                    chat_id=user_id,
                    text="❌ К сожалению, ваша заявка на вступление отклонена.",
                )
            except TelegramError as exc:
                logger.warning("Не вдалося повідомити користувача %s: %s", user_id, exc)
            await _edit_admin_text(query, base_text + "\n\n❌ <b>Отклонено</b>")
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


async def handle_media_action(
    query, action: str, payload: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    if action not in ("approve", "reject"):
        await query.answer()
        return

    key = _callback_message_key(query)
    if key in media_processed or key in media_in_progress:
        await query.answer("Материал уже обработан.", show_alert=True)
        return

    message = query.message
    item = pending_media.get(key) or pending_media.get(payload)
    user_id = _resolve_user_id(
        payload, message, item.get("user_id") if item else None
    )
    if user_id is None:
        await query.answer("Некорректные данные материала.", show_alert=True)
        return

    await query.answer()
    media_in_progress.add(key)
    try:
        base_caption = item.get("admin_caption") if item else _message_html_caption(message)
        if not base_caption:
            base_caption = (
                "📥 <b>Материал на модерацию</b>\n\n"
                f"ID пользователя: <code>{user_id}</code>"
            )

        if action == "reject":
            media_processed.add(key)
            if item is not None:
                item["status"] = "rejected"
                remove_media_file(item.get("path"))
            await _edit_admin_caption(
                query, base_caption + "\n\n❌ <b>Отклонено</b>"
            )
            try:
                await context.bot.send_message(
                    chat_id=user_id,
                    text="❌ К сожалению, ваш материал отклонён модератором.",
                )
            except TelegramError as exc:
                logger.warning("Не вдалося повідомити користувача %s: %s", user_id, exc)
            return

        # --- Публикация материала ---
        if not CHAT_ID:
            await notify_admins(
                context,
                "❌ <b>CHAT_ID не настроен.</b> Добавьте переменную среды "
                "<code>CHAT_ID</code> (или <code>CHANNEL_ID</code>) с числовым ID чата/канала.",
            )
            return

        photo_sizes = getattr(message, "photo", None) if message is not None else None
        video = getattr(message, "video", None) if message is not None else None
        media_type = item.get("media_type") if item else None
        if not media_type:
            if photo_sizes:
                media_type = "photo"
            elif video is not None:
                media_type = "video"

        # Основний варіант — повторне завантаження локального файлу.
        # Якщо процес перезапускався і файл зник — використовуємо file_id
        # з повідомлення-прев'ю (це все одно нове анонімне повідомлення бота).
        file_input: str | None = None
        local_path = item.get("path") if item else None
        if local_path and Path(local_path).is_file():
            file_input = local_path
        elif media_type == "photo" and photo_sizes:
            file_input = photo_sizes[-1].file_id
        elif media_type == "video" and video is not None:
            file_input = video.file_id
        elif photo_sizes:
            media_type = "photo"
            file_input = photo_sizes[-1].file_id
        elif video is not None:
            media_type = "video"
            file_input = video.file_id

        if not media_type or not file_input:
            await notify_admins(
                context,
                "❌ Не удалось найти файл для публикации. "
                "Попросите пользователя отправить материал ещё раз.",
            )
            return

        if item is not None:
            item["status"] = "processing"
        try:
            await send_media(
                context.bot,
                CHAT_ID,
                media_type,
                file_input,
                caption=None,
                reply_markup=None,
            )
        except TelegramError as exc:
            logger.error("Не вдалося опублікувати медіа %s: %s", key, exc)
            if item is not None:
                item["status"] = "pending"
            await notify_admins(
                context,
                "❌ Не удалось опубликовать материал в чате:\n"
                f"<code>{html.escape(str(exc))}</code>\n\n"
                "Проверьте, что бот является администратором чата с правом публикации, "
                "и нажмите «Опубликовать» ещё раз.",
            )
            return

        media_processed.add(key)
        if item is not None:
            item["status"] = "approved"
            remove_media_file(item.get("path"))
        await _edit_admin_caption(
            query, base_caption + "\n\n✅ <b>Опубликовано анонимно</b>"
        )
        try:
            await context.bot.send_message(
                chat_id=user_id,
                text="✅ Ваш материал опубликован в чате анонимно, от имени бота.",
            )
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
        MessageHandler(filters.PHOTO | filters.VIDEO, handle_media)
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
