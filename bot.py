"""Telegram-бот: анонімна публікація фото/відео + заявки на вступ до чату.

Працює через webhook на Render.com (безкоштовний web service).
"""

from __future__ import annotations

import hashlib
import html
import json
import logging
import os
import tempfile
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from aiohttp import web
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


def _parse_chat_id() -> int | None:
    raw = (os.getenv("CHAT_ID") or os.getenv("CHANNEL_ID") or "").strip()
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        logger.error("CHAT_ID/CHANNEL_ID має бути числом, отримано: %r", raw)
        return None


CHAT_ID = _parse_chat_id()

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
    "👋 Вітаю! Щоб подати заявку на вступ до чату, надішліть у відповідь "
    "будь-яке повідомлення (наприклад: «Хочу приєднатися»).\n\n"
    "📸 Також сюди можна надсилати фото та відео для публікації в каналі — "
    "вони з'являться там анонімно, від імені бота."
)


# ---------------------------------------------------------------------------
# Стан (налаштування, заявки, медіа)
# ---------------------------------------------------------------------------


class State:
    """Налаштування бота, що зберігаються у JSON-файлі."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.welcome_message = (
            os.getenv("WELCOME_MESSAGE", "").strip() or DEFAULT_WELCOME
        )
        self._load()

    def _load(self) -> None:
        try:
            if self.path.exists():
                data = json.loads(self.path.read_text(encoding="utf-8"))
                welcome = data.get("welcome_message")
                if isinstance(welcome, str) and welcome.strip():
                    self.welcome_message = welcome
        except (OSError, ValueError) as exc:
            logger.warning("Не вдалося прочитати %s: %s", self.path, exc)

    def save(self) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(
                    {"welcome_message": self.welcome_message},
                    ensure_ascii=False,
                    indent=2,
                ),
                encoding="utf-8",
            )
            tmp.replace(self.path)
        except OSError as exc:
            logger.error("Не вдалося зберегти %s: %s", self.path, exc)

    def set_welcome(self, text: str) -> None:
        self.welcome_message = text
        self.save()


state = State(STATE_FILE)

# Заявки на вступ: request_id -> {user_id, username, label, reply_text, admin_text, status}
join_requests: dict[str, dict] = {}
# user_id -> активний request_id
user_join_request: dict[int, str] = {}
# Користувачі, які натиснули /start і ще не відповіли на вітальне повідомлення
awaiting_join_reply: set[int] = set()
# Адміністратори, які зараз вводять новий текст вітального повідомлення
awaiting_welcome: set[int] = set()

# Медіа на модерації: request_id -> {user_id, label, media_type, path, admin_caption, status}
pending_media: dict[str, dict] = {}


# ---------------------------------------------------------------------------
# Допоміжні функції
# ---------------------------------------------------------------------------


def is_admin(user_id: int | None) -> bool:
    return user_id is not None and user_id in ADMIN_IDS


def user_label(username: str | None, full_name: str | None) -> str:
    if username:
        return f"@{html.escape(username)}"
    name = html.escape(full_name or "без імені")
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
                    "✏️ Змінити вітальне повідомлення",
                    callback_data="settings:edit_welcome",
                )
            ],
            [
                InlineKeyboardButton(
                    "👁 Поточне вітання", callback_data="settings:show_welcome"
                ),
                InlineKeyboardButton(
                    "♻️ Скинути вітання", callback_data="settings:reset_welcome"
                ),
            ],
            [InlineKeyboardButton("📊 Статус", callback_data="settings:status")],
        ]
    )


def settings_text() -> str:
    return (
        "⚙️ <b>Налаштування бота</b>\n\n"
        "Оберіть дію кнопкою нижче або використайте команду "
        "<code>/setwelcome текст</code>."
    )


# ---------------------------------------------------------------------------
# Команди
# ---------------------------------------------------------------------------


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user or message.chat.type != "private":
        return

    if is_admin(user.id):
        await message.reply_text(
            "🔐 Ви в режимі адміністратора.\n\n"
            "Натисніть кнопку нижче, щоб відкрити налаштування.",
            reply_markup=InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            "⚙️ Налаштування", callback_data="settings:menu"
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
            "⏳ Ваша заявка вже на розгляді. Будь ласка, зачекайте на рішення."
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
            "✏️ Надішліть новий текст вітального повідомлення одним повідомленням.\n"
            "Щоб скасувати — /cancel."
        )
        return

    new_text = parts[1].strip()
    if len(new_text) > MAX_WELCOME_LENGTH:
        await message.reply_text(
            f"❌ Текст задовгий ({len(new_text)} символів). "
            f"Максимум — {MAX_WELCOME_LENGTH}."
        )
        return

    state.set_welcome(new_text)
    awaiting_welcome.discard(user.id)
    await message.reply_text("✅ Вітальне повідомлення оновлено.")


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user:
        return
    awaiting_welcome.discard(user.id)
    awaiting_join_reply.discard(user.id)
    await message.reply_text("Скасовано.")


# ---------------------------------------------------------------------------
# Текстові повідомлення
# ---------------------------------------------------------------------------


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if not message or not user or not message.text or message.chat.type != "private":
        return

    # --- Адміністратор вводить новий текст вітального повідомлення ---
    if is_admin(user.id):
        if user.id in awaiting_welcome:
            new_text = message.text.strip()
            awaiting_welcome.discard(user.id)
            if not new_text:
                await message.reply_text("❌ Текст не може бути порожнім.")
                return
            if len(new_text) > MAX_WELCOME_LENGTH:
                await message.reply_text(
                    f"❌ Текст задовгий ({len(new_text)} символів). "
                    f"Максимум — {MAX_WELCOME_LENGTH}."
                )
                return
            state.set_welcome(new_text)
            await message.reply_text("✅ Вітальне повідомлення оновлено.")
            await message.reply_text(
                "Попередній перегляд:\n\n" + new_text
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
            "🔐 <b>Нова заявка на вступ</b>\n\n"
            f"Користувач: {label}\n"
            f"ID: <code>{user.id}</code>\n\n"
            f"Відповідь на вітальне повідомлення:\n<i>{safe_reply}</i>"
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

        await message.reply_text(
            "✅ Вашу заявку надіслано на розгляд. "
            "Повідомлення з посиланням надійде сюди після рішення."
        )

        keyboard = InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(
                        "✅ Схвалити", callback_data=f"join:approve:{request_id}"
                    ),
                    InlineKeyboardButton(
                        "❌ Відхилити", callback_data=f"join:reject:{request_id}"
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
        "Щоб подати заявку на вступ, натисніть /start.\n"
        "Щоб запропонувати фото чи відео для публікації — просто надішліть їх сюди."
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
            "❌ Файл завеликий. Telegram дозволяє боту завантажити файл до 20 МБ.\n"
            "Спробуйте надіслати коротше відео або стиснене фото."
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
            "❌ Не вдалося завантажити файл. Спробуйте ще раз або надішліть "
            "менший файл (до 20 МБ)."
        )
        return

    label = user_label(user.username, user.full_name)
    admin_caption = (
        "📥 <b>Новий матеріал на модерацію</b>\n\n"
        f"Від: {label}\n"
        f"ID: <code>{user.id}</code>\n"
        f"Тип: {'фото' if media_type == 'photo' else 'відео'}\n\n"
        "Опублікувати анонімно в чаті?"
    )
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    "✅ Опублікувати", callback_data=f"media:approve:{request_id}"
                ),
                InlineKeyboardButton(
                    "❌ Відхилити", callback_data=f"media:reject:{request_id}"
                ),
            ]
        ]
    )

    pending_media[request_id] = {
        "user_id": user.id,
        "label": label,
        "media_type": media_type,
        "path": str(path),
        "admin_caption": admin_caption,
        "status": "pending",
    }

    sent = 0
    for admin_id in sorted(ADMIN_IDS):
        try:
            await send_media(
                context.bot,
                admin_id,
                media_type,
                str(path),
                caption=admin_caption,
                reply_markup=keyboard,
            )
            sent += 1
        except TelegramError as exc:
            logger.warning("Не вдалося надіслати медіа адміністратору %s: %s", admin_id, exc)

    if sent == 0:
        pending_media.pop(request_id, None)
        remove_media_file(str(path))
        await message.reply_text(
            "❌ Не вдалося передати матеріал на перевірку. Спробуйте пізніше."
        )
        return

    await message.reply_text(
        "📨 Матеріал отримано та надіслано на перевірку. "
        "Якщо його схвалять — він з'явиться в чаті анонімно, від імені бота."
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
        await query.answer("⛔ Недостатньо прав.", show_alert=True)
        return

    parts = query.data.split(":", 2)
    if len(parts) != 3:
        await query.answer()
        return
    category, action, payload = parts

    if category == "settings":
        await query.answer()
        await handle_settings_action(query, action, context)
        return

    if category == "join":
        await handle_join_action(query, action, payload, context)
        return

    if category == "media":
        await query.answer()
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
            "✏️ Надішліть новий текст вітального повідомлення одним повідомленням "
            f"(до {MAX_WELCOME_LENGTH} символів).\n"
            "Можна використовувати HTML-розмітку Telegram: <b>жирний</b>, "
            "<i>курсив</i>, <a href=\"https://example.com\">посилання</a>.\n\n"
            "Щоб скасувати — /cancel.",
            parse_mode=ParseMode.HTML,
        )
        return

    if action == "show_welcome":
        await query.message.reply_text(
            "👁 Поточне вітальне повідомлення:\n\n" + state.welcome_message
        )
        return

    if action == "reset_welcome":
        state.set_welcome(DEFAULT_WELCOME)
        awaiting_welcome.discard(admin_id)
        await query.message.reply_text("♻️ Вітальне повідомлення скинуто до стандартного.")
        return

    if action == "status":
        pending_joins = sum(1 for r in join_requests.values() if r["status"] == "pending")
        pending_media_count = sum(
            1 for m in pending_media.values() if m["status"] == "pending"
        )
        await query.message.reply_text(
            "📊 <b>Статус бота</b>\n\n"
            f"Чат для публікацій: {'✅ налаштовано' if CHAT_ID else '❌ не налаштовано (CHAT_ID)'}\n"
            f"Заявок на вступ у черзі: {pending_joins}\n"
            f"Медіа на модерації: {pending_media_count}\n"
            f"Адміністраторів: {len(ADMIN_IDS)}",
            parse_mode=ParseMode.HTML,
        )
        return


async def handle_join_action(
    query, action: str, request_id: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    request = join_requests.get(request_id)
    if not request or request.get("status") != "pending":
        await query.answer("Заявку вже оброблено.", show_alert=True)
        return

    await query.answer()
    request["status"] = "processing"
    user_id = request["user_id"]
    label = request["label"]
    base_text = request["admin_text"]

    if action == "reject":
        request["status"] = "rejected"
        user_join_request.pop(user_id, None)
        try:
            await context.bot.send_message(
                chat_id=user_id,
                text="❌ На жаль, вашу заявку на вступ відхилено.",
            )
        except TelegramError as exc:
            logger.warning("Не вдалося повідомити користувача %s: %s", user_id, exc)
        await _edit_admin_text(query, base_text + "\n\n❌ <b>Відхилено</b>")
        return

    if action != "approve":
        request["status"] = "pending"
        return

    if not CHAT_ID:
        request["status"] = "pending"
        await notify_admins(
            context,
            "❌ <b>CHAT_ID не налаштовано.</b> Додайте змінну середовища "
            "<code>CHAT_ID</code> (або <code>CHANNEL_ID</code>) із числовим ID чату/каналу.",
        )
        return

    # 1. Перевіряємо, чи користувач у чорному списку чату.
    was_banned = False
    try:
        member = await context.bot.get_chat_member(chat_id=CHAT_ID, user_id=user_id)
        was_banned = member.status == ChatMemberStatus.BANNED
    except TelegramError as exc:
        logger.warning("get_chat_member для %s: %s", user_id, exc)

    # 2. Якщо в ЧС — намагаємося вилучити з чорного списку.
    if was_banned:
        try:
            await context.bot.unban_chat_member(
                chat_id=CHAT_ID, user_id=user_id, only_if_banned=True
            )
        except TelegramError as exc:
            logger.error("unban_chat_member для %s: %s", user_id, exc)
            request["status"] = "pending"
            await notify_admins(
                context,
                "⚠️ <b>Користувач у чорному списку!</b>\n\n"
                f"Користувач: {label}\n"
                f"ID: <code>{user_id}</code>\n\n"
                "Автоматично вилучити його з ЧС не вдалося "
                f"(<code>{html.escape(str(exc))}</code>).\n"
                "Видаліть користувача з чорного списку вручну в налаштуваннях чату "
                "та натисніть «Схвалити» ще раз (кнопки в попередньому повідомленні).",
            )
            return

    # 3. Створюємо одноразове посилання (лише для одного входу, 24 години).
    try:
        invite = await context.bot.create_chat_invite_link(
            chat_id=CHAT_ID,
            member_limit=1,
            expire_date=datetime.now(timezone.utc) + timedelta(hours=INVITE_TTL_HOURS),
            name=f"join-{user_id}"[:32],
        )
    except TelegramError as exc:
        logger.error("create_chat_invite_link: %s", exc)
        request["status"] = "pending"
        await notify_admins(
            context,
            "❌ Не вдалося створити запрошення для "
            f"{label} (ID <code>{user_id}</code>):\n<code>{html.escape(str(exc))}</code>\n\n"
            "Перевірте, що бот — адміністратор чату з правом «Запрошувати користувачів», "
            "і натисніть «Схвалити» ще раз.",
        )
        return

    # 4. Позначаємо заявку схваленою та надсилаємо посилання користувачу.
    request["status"] = "approved"
    user_join_request.pop(user_id, None)

    user_notified = True
    try:
        await context.bot.send_message(
            chat_id=user_id,
            text=(
                "✅ Вашу заявку схвалено!\n\n"
                "Ось ваше одноразове посилання для входу "
                f"(дійсне {INVITE_TTL_HOURS} год, лише для одного входу):\n"
                f"{invite.invite_link}"
            ),
        )
    except TelegramError as exc:
        user_notified = False
        logger.warning("Не вдалося надіслати запрошення користувачу %s: %s", user_id, exc)
        await notify_admins(
            context,
            f"⚠️ Заявку {label} схвалено, але бот не зміг написати користувачу "
            "(можливо, він заблокував бота).\n\n"
            f"Одноразове посилання: {invite.invite_link}",
        )

    status = "✅ <b>Схвалено</b>"
    if was_banned:
        status += " (користувача вилучено з чорного списку)"
    if not user_notified:
        status += " — посилання користувачу не доставлено"
    await _edit_admin_text(query, base_text + "\n\n" + status)


async def handle_media_action(
    query, action: str, request_id: str, context: ContextTypes.DEFAULT_TYPE
) -> None:
    item = pending_media.get(request_id)
    if not item or item.get("status") != "pending":
        await query.answer("Матеріал уже оброблено.", show_alert=True)
        return

    if action == "reject":
        item["status"] = "rejected"
        remove_media_file(item.get("path"))
        await _edit_admin_caption(
            query, item["admin_caption"] + "\n\n❌ <b>Відхилено</b>"
        )
        try:
            await context.bot.send_message(
                chat_id=item["user_id"],
                text="❌ На жаль, ваш матеріал відхилено модератором.",
            )
        except TelegramError as exc:
            logger.warning("Не вдалося повідомити користувача %s: %s", item["user_id"], exc)
        return

    if action != "approve":
        return

    if not CHAT_ID:
        await notify_admins(
            context,
            "❌ <b>CHAT_ID не налаштовано.</b> Додайте змінну середовища "
            "<code>CHAT_ID</code> (або <code>CHANNEL_ID</code>) із числовим ID чату/каналу.",
        )
        return

    item["status"] = "processing"
    try:
        # Публікуємо як нове повідомлення бота: без forward, без підпису та даних автора.
        await send_media(
            context.bot,
            CHAT_ID,
            item["media_type"],
            item["path"],
            caption=None,
            reply_markup=None,
        )
    except TelegramError as exc:
        logger.error("Не вдалося опублікувати медіа %s: %s", request_id, exc)
        item["status"] = "pending"
        await notify_admins(
            context,
            "❌ Не вдалося опублікувати матеріал у чаті:\n"
            f"<code>{html.escape(str(exc))}</code>\n\n"
            "Перевірте, що бот є адміністратором чату з правом публікації, "
            "і натисніть «Опублікувати» ще раз.",
        )
        return

    item["status"] = "approved"
    remove_media_file(item.get("path"))
    await _edit_admin_caption(
        query, item["admin_caption"] + "\n\n✅ <b>Опубліковано анонімно</b>"
    )
    try:
        await context.bot.send_message(
            chat_id=item["user_id"],
            text="✅ Ваш матеріал опубліковано в чаті анонімно, від імені бота.",
        )
    except TelegramError as exc:
        logger.warning("Не вдалося повідомити користувача %s: %s", item["user_id"], exc)


async def _edit_admin_text(query, text: str) -> None:
    try:
        await query.edit_message_text(
            text=text, parse_mode=ParseMode.HTML, reply_markup=None
        )
    except TelegramError as exc:
        logger.warning("Не вдалося оновити повідомлення адміністратора: %s", exc)


async def _edit_admin_caption(query, caption: str) -> None:
    try:
        await query.edit_message_caption(
            caption=caption, parse_mode=ParseMode.HTML, reply_markup=None
        )
    except TelegramError as exc:
        logger.warning("Не вдалося оновити підпис медіа: %s", exc)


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
        "📸 Надсилайте сюди фото та відео — після схвалення вони публікуються "
        "в каналі анонімно, від імені бота.\n"
        "🔐 Також тут можна подати заявку на вступ до чату.\n"
        f"🤖 Бот: @{me.username}"
    )
    try:
        await bot.set_my_description(description=description)
        await bot.set_my_short_description(
            short_description=(
                "Анонімна публікація фото/відео та заявки на вступ до чату."
            )
        )
    except TelegramError as exc:
        logger.warning("Не вдалося оновити опис бота: %s", exc)

    # Команди для звичайних користувачів.
    try:
        await bot.set_my_commands(
            [BotCommand("start", "Подати заявку на вступ")],
            scope=BotCommandScopeDefault(),
        )
    except TelegramError as exc:
        logger.warning("Не вдалося встановити команди: %s", exc)

    # Команди для адміністраторів (видно лише в їхніх чатах з ботом).
    admin_commands = [
        BotCommand("start", "Панель адміністратора"),
        BotCommand("settings", "Налаштування бота"),
        BotCommand("setwelcome", "Змінити вітальне повідомлення"),
        BotCommand("cancel", "Скасувати введення"),
    ]
    for admin_id in sorted(ADMIN_IDS):
        try:
            await bot.set_my_commands(
                admin_commands, scope=BotCommandScopeChat(chat_id=admin_id)
            )
        except TelegramError as exc:
            logger.warning("Не вдалося встановити команди для %s: %s", admin_id, exc)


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
    application: Application = app["ptb_app"]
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
