import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional

from aiohttp import web
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramAPIError
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup,
    LabeledPrice, Message, PreCheckoutQuery
)
from sqlalchemy import (
    BigInteger, Boolean, Column, DateTime, Integer, MetaData, String, Table,
    Text, and_, case, func, insert, select, update
)
from sqlalchemy.ext.asyncio import create_async_engine, AsyncEngine

# NOVA STORE — Telegram digital goods shop.
# Local development: DATABASE_URL=sqlite+aiosqlite:///./nova_store.db
# Cloud: DATABASE_URL=postgresql+asyncpg://USER:PASSWORD@HOST/DB?ssl=require

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("nova_store")

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_ID_RAW = os.getenv("ADMIN_ID", "").strip()
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite+aiosqlite:///./nova_store.db").strip()
SUPPORT_URL = os.getenv("SUPPORT_URL", "").strip()
PORT = int(os.getenv("PORT", "10000"))
RESERVATION_MINUTES = 15
MAX_TEXT = 900

if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN is not set.")
# ADMIN_ID may be left empty during the first launch so the owner can use /id.
# Admin-only features remain disabled until a numeric ID is configured.
ADMIN_ID = int(ADMIN_ID_RAW) if ADMIN_ID_RAW.isdigit() else 0

if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql+asyncpg://", 1)
elif DATABASE_URL.startswith("postgresql://"):
    DATABASE_URL = DATABASE_URL.replace("postgresql://", "postgresql+asyncpg://", 1)

engine: AsyncEngine = create_async_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_recycle=300,
)
metadata = MetaData()

users = Table(
    "users", metadata,
    Column("id", BigInteger, primary_key=True),
    Column("username", String(255)),
    Column("first_name", String(255)),
    Column("created_at", DateTime(timezone=True), nullable=False),
)
products = Table(
    "products", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("title", String(120), nullable=False),
    Column("description", Text, nullable=False),
    Column("price", Integer, nullable=False),
    Column("stock", Integer, nullable=False, default=0),
    Column("reserved", Integer, nullable=False, default=0),
    Column("active", Boolean, nullable=False, default=True),
    Column("created_at", DateTime(timezone=True), nullable=False),
)
orders = Table(
    "orders", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("user_id", BigInteger, nullable=False, index=True),
    Column("product_id", Integer, nullable=False),
    Column("product_title", String(120), nullable=False),
    Column("amount", Integer, nullable=False),
    Column("currency", String(8), nullable=False, default="XTR"),
    Column("status", String(32), nullable=False, index=True),
    Column("payload", String(120), nullable=False, unique=True),
    Column("telegram_charge_id", String(255), unique=True),
    Column("provider_charge_id", String(255)),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)

router = Router()


class AddProduct(StatesGroup):
    title = State()
    description = State()
    price = State()
    stock = State()


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def ensure_aware(value: datetime) -> datetime:
    # SQLite returns naive datetimes even for timezone-aware columns.
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def is_admin(user_id: int) -> bool:
    return user_id == ADMIN_ID


def money(stars: int) -> str:
    return f"{stars} ⭐"


def main_menu(user_id: int) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text="🛍 Каталог", callback_data="catalog")],
        [
            InlineKeyboardButton(text="👤 Профиль", callback_data="profile"),
            InlineKeyboardButton(text="📦 Мои заказы", callback_data="my_orders"),
        ],
        [InlineKeyboardButton(text="💬 Поддержка", callback_data="support")],
    ]
    if is_admin(user_id):
        rows.append([InlineKeyboardButton(text="⚙️ Админ-панель", callback_data="admin")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def back_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ Главное меню", callback_data="home")]
    ])


def product_keyboard(product_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⭐ Купить", callback_data=f"buy:{product_id}")],
        [InlineKeyboardButton(text="⬅️ Каталог", callback_data="catalog")],
    ])


def admin_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="➕ Добавить товар", callback_data="admin_add")],
        [
            InlineKeyboardButton(text="📋 Товары", callback_data="admin_products"),
            InlineKeyboardButton(text="🧾 Заказы", callback_data="admin_orders"),
        ],
        [InlineKeyboardButton(text="📊 Статистика", callback_data="admin_stats")],
        [InlineKeyboardButton(text="⬅️ Главное меню", callback_data="home")],
    ])


async def init_db() -> None:
    async with engine.begin() as conn:
        await conn.run_sync(metadata.create_all)


async def upsert_user(user) -> None:
    async with engine.begin() as conn:
        existing = await conn.execute(select(users.c.id).where(users.c.id == user.id))
        values = {
            "username": user.username,
            "first_name": user.first_name,
        }
        if existing.first() is None:
            values["id"] = user.id
            values["created_at"] = now_utc()
            await conn.execute(insert(users).values(**values))
        else:
            await conn.execute(update(users).where(users.c.id == user.id).values(**values))


async def expire_reservations() -> None:
    current = now_utc()
    async with engine.begin() as conn:
        expired = (await conn.execute(
            select(orders.c.id, orders.c.product_id)
            .where(and_(orders.c.status == "pending_payment", orders.c.expires_at < current))
        )).all()
        for order_id, product_id in expired:
            changed = await conn.execute(
                update(orders).where(and_(orders.c.id == order_id,
                                          orders.c.status == "pending_payment"))
                .values(status="expired", updated_at=current)
            )
            if changed.rowcount:
                await conn.execute(
                    update(products).where(products.c.id == product_id)
                    .values(reserved=case(
                        (products.c.reserved > 0, products.c.reserved - 1),
                        else_=0,
                    ))
                )


async def get_product(product_id: int):
    async with engine.connect() as conn:
        return (await conn.execute(
            select(products).where(and_(products.c.id == product_id, products.c.active.is_(True)))
        )).mappings().first()


async def list_products(available_only: bool = True):
    query = select(products).where(products.c.active.is_(True)).order_by(products.c.id.desc())
    if available_only:
        query = query.where((products.c.stock - products.c.reserved) > 0)
    async with engine.connect() as conn:
        return (await conn.execute(query)).mappings().all()


async def create_order(user_id: int, product_id: int):
    current = now_utc()
    async with engine.begin() as conn:
        product = (await conn.execute(
            select(products).where(and_(products.c.id == product_id,
                                        products.c.active.is_(True))).with_for_update()
        )).mappings().first()
        if not product or product["stock"] - product["reserved"] < 1:
            return None, "Товар закончился или временно недоступен."
        reserve = await conn.execute(
            update(products)
            .where(and_(products.c.id == product_id,
                        products.c.active.is_(True),
                        (products.c.stock - products.c.reserved) > 0))
            .values(reserved=products.c.reserved + 1)
        )
        if reserve.rowcount != 1:
            return None, "Товар только что закончился. Обнови каталог."
        expires = current + timedelta(minutes=RESERVATION_MINUTES)
        # The payload is unique and tied to one order. A timestamp-based suffix
        # prevents collisions without exposing secrets.
        payload = f"nova:{user_id}:{product_id}:{int(time.time() * 1000)}"
        result = await conn.execute(insert(orders).values(
            user_id=user_id,
            product_id=product_id,
            product_title=product["title"],
            amount=product["price"],
            currency="XTR",
            status="pending_payment",
            payload=payload,
            created_at=current,
            expires_at=expires,
            updated_at=current,
        ).returning(orders.c.id))
        order_id = result.scalar_one()
        return {
            "id": order_id,
            "title": product["title"],
            "description": product["description"],
            "price": product["price"],
            "payload": payload,
            "expires_at": expires,
        }, None


async def get_order_by_payload(payload: str):
    async with engine.connect() as conn:
        return (await conn.execute(
            select(orders).where(orders.c.payload == payload)
        )).mappings().first()


async def get_order(order_id: int):
    async with engine.connect() as conn:
        return (await conn.execute(
            select(orders).where(orders.c.id == order_id)
        )).mappings().first()


async def mark_paid(payload: str, telegram_charge_id: str, provider_charge_id: str, user_id: int):
    current = now_utc()
    async with engine.begin() as conn:
        order = (await conn.execute(
            select(orders).where(orders.c.payload == payload).with_for_update()
        )).mappings().first()
        if not order or order["user_id"] != user_id:
            return "invalid", None
        if order["status"] == "paid_pending_delivery" or order["status"] == "delivered":
            return "duplicate", dict(order)
        if order["status"] != "pending_payment":
            return "expired", dict(order)
        if ensure_aware(order["expires_at"]) < current:
            await conn.execute(update(orders).where(orders.c.id == order["id"]).values(
                status="expired", updated_at=current
            ))
            await conn.execute(update(products).where(products.c.id == order["product_id"]).values(
                reserved=case(
                    (products.c.reserved > 0, products.c.reserved - 1),
                    else_=0,
                )
            ))
            return "expired", dict(order)
        await conn.execute(update(orders).where(orders.c.id == order["id"]).values(
            status="paid_pending_delivery",
            telegram_charge_id=telegram_charge_id,
            provider_charge_id=provider_charge_id,
            updated_at=current,
        ))
        return "paid", dict(order)


async def update_order_status(order_id: int, expected: str, new_status: str) -> bool:
    async with engine.begin() as conn:
        result = await conn.execute(
            update(orders).where(and_(orders.c.id == order_id, orders.c.status == expected))
            .values(status=new_status, updated_at=now_utc())
        )
        return result.rowcount == 1


async def release_stock(order_id: int) -> None:
    # Used after a refund: reservation is released, physical stock remains.
    async with engine.begin() as conn:
        order = (await conn.execute(
            select(orders.c.product_id).where(orders.c.id == order_id)
        )).first()
        if order:
            await conn.execute(
                update(products).where(products.c.id == order.product_id)
                .values(reserved=case(
                    (products.c.reserved > 0, products.c.reserved - 1),
                    else_=0,
                ))
            )


async def finalize_delivery(order_id: int) -> bool:
    # A delivered unit is removed from both total stock and reserved stock.
    async with engine.begin() as conn:
        order = (await conn.execute(
            select(orders.c.product_id, orders.c.status)
            .where(orders.c.id == order_id).with_for_update()
        )).first()
        if not order or order.status != "paid_pending_delivery":
            return False
        changed = await conn.execute(
            update(orders).where(and_(
                orders.c.id == order_id,
                orders.c.status == "paid_pending_delivery",
            )).values(status="delivered", updated_at=now_utc())
        )
        if changed.rowcount != 1:
            return False
        await conn.execute(
            update(products).where(products.c.id == order.product_id)
            .values(
                stock=case((products.c.stock > 0, products.c.stock - 1), else_=0),
                reserved=case((products.c.reserved > 0, products.c.reserved - 1), else_=0),
            )
        )
        return True


async def get_user_orders(user_id: int, limit: int = 10):
    async with engine.connect() as conn:
        return (await conn.execute(
            select(orders).where(orders.c.user_id == user_id)
            .order_by(orders.c.id.desc()).limit(limit)
        )).mappings().all()


async def admin_orders(limit: int = 20):
    async with engine.connect() as conn:
        return (await conn.execute(
            select(orders).order_by(orders.c.id.desc()).limit(limit)
        )).mappings().all()


async def stats():
    async with engine.connect() as conn:
        user_count = await conn.scalar(select(func.count()).select_from(users))
        product_count = await conn.scalar(
            select(func.count()).select_from(products).where(products.c.active.is_(True))
        )
        paid_count = await conn.scalar(
            select(func.count()).select_from(orders).where(
                orders.c.status.in_(["paid_pending_delivery", "delivered"])
            )
        )
        stars = await conn.scalar(
            select(func.coalesce(func.sum(orders.c.amount), 0)).where(
                orders.c.status.in_(["paid_pending_delivery", "delivered"])
            )
        )
        return user_count or 0, product_count or 0, paid_count or 0, stars or 0


async def notify_admin(bot: Bot, text: str) -> None:
    try:
        await bot.send_message(ADMIN_ID, text)
    except TelegramAPIError:
        log.exception("Could not notify administrator")


@router.message(CommandStart())
async def start(message: Message):
    await upsert_user(message.from_user)
    await expire_reservations()
    await message.answer(
        "🌌 <b>NOVA STORE</b>\n\n"
        "Цифровые товары с оплатой через Telegram Stars.\n"
        "Выбирай товар в каталоге. Выдача выполняется администратором после проверки оплаты.",
        reply_markup=main_menu(message.from_user.id),
    )


@router.message(Command("id"))
async def show_id(message: Message):
    await message.answer(f"Твой Telegram ID: <code>{message.from_user.id}</code>")


@router.callback_query(F.data == "home")
async def home(call: CallbackQuery):
    await call.answer()
    await call.message.edit_text("🌌 <b>NOVA STORE</b>\nВыбери раздел:", reply_markup=main_menu(call.from_user.id))


@router.callback_query(F.data == "catalog")
async def catalog(call: CallbackQuery):
    await call.answer()
    await expire_reservations()
    items = await list_products()
    if not items:
        await call.message.edit_text("🛍 Каталог пока пуст.\nНовые товары появятся позже.", reply_markup=back_menu())
        return
    rows = []
    for item in items:
        rows.append([InlineKeyboardButton(
            text=f"{item['title'][:35]} · {money(item['price'])}",
            callback_data=f"product:{item['id']}",
        )])
    rows.append([InlineKeyboardButton(text="⬅️ Главное меню", callback_data="home")])
    await call.message.edit_text("🛍 <b>Каталог NOVA STORE</b>\nВыбери товар:", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@router.callback_query(F.data.startswith("product:"))
async def product_card(call: CallbackQuery):
    await call.answer()
    try:
        product_id = int(call.data.split(":")[1])
    except (ValueError, IndexError):
        return
    item = await get_product(product_id)
    if not item or item["stock"] - item["reserved"] < 1:
        await call.message.edit_text("Товар сейчас недоступен.", reply_markup=back_menu())
        return
    text = (
        f"✨ <b>{item['title']}</b>\n\n"
        f"{item['description']}\n\n"
        f"Цена: <b>{money(item['price'])}</b>\n"
        f"Доступно: {item['stock'] - item['reserved']}"
    )
    await call.message.edit_text(text, reply_markup=product_keyboard(product_id))


@router.callback_query(F.data.startswith("buy:"))
async def buy(call: CallbackQuery, bot: Bot):
    await call.answer()
    try:
        product_id = int(call.data.split(":")[1])
    except (ValueError, IndexError):
        return
    order, error = await create_order(call.from_user.id, product_id)
    if error:
        await call.message.answer(error)
        return
    try:
        await bot.send_invoice(
            chat_id=call.from_user.id,
            title=order["title"][:32],
            description=order["description"][:MAX_TEXT],
            payload=order["payload"],
            provider_token="",
            currency="XTR",
            prices=[LabeledPrice(label=order["title"][:32], amount=order["price"])],
        )
        await call.message.answer(
            f"Счёт создан для заказа <b>#{order['id']}</b>.\n"
            f"Резерв действует {RESERVATION_MINUTES} минут. Если не оплатить его за это время, заказ отменится.",
            reply_markup=back_menu(),
        )
    except TelegramAPIError:
        await update_order_status(order["id"], "pending_payment", "invoice_error")
        await release_stock(order["id"])
        log.exception("Invoice creation failed")
        await call.message.answer("Не удалось создать счёт. Попробуй позже.")


@router.pre_checkout_query()
async def pre_checkout(query: PreCheckoutQuery):
    order = await get_order_by_payload(query.invoice_payload)
    valid = bool(
        order
        and order["user_id"] == query.from_user.id
        and order["status"] == "pending_payment"
        and ensure_aware(order["expires_at"]) >= now_utc()
        and order["currency"] == query.currency == "XTR"
        and order["amount"] == query.total_amount
    )
    if valid:
        await query.answer(ok=True)
    else:
        await query.answer(
            ok=False,
            error_message="Счёт недействителен или резерв истёк. Открой каталог и создай новый заказ.",
        )


@router.message(F.successful_payment)
async def successful_payment(message: Message, bot: Bot):
    payment = message.successful_payment
    result, order = await mark_paid(
        payment.invoice_payload,
        payment.telegram_payment_charge_id,
        payment.provider_payment_charge_id or "",
        message.from_user.id,
    )
    if result == "paid":
        await message.answer(
            f"✅ Оплата заказа <b>#{order['id']}</b> получена.\n"
            "Статус: ожидает ручной выдачи.\n"
            "Администратор проверит заказ и отправит товар."
        )
        await notify_admin(
            bot,
            f"💳 <b>Новая оплата NOVA STORE</b>\n"
            f"Заказ: #{order['id']}\nПокупатель: <code>{message.from_user.id}</code>\n"
            f"Товар: {order['product_title']}\nСумма: {money(order['amount'])}\n"
            f"Для выдачи: <code>/deliver {order['id']}</code>\n"
            f"Для возврата: <code>/refund {order['id']}</code>",
        )
    elif result == "duplicate":
        await message.answer("Платёж уже зарегистрирован. Повторная обработка не требуется.")
    elif result == "expired" and order:
        # A late payment must not be silently accepted after its reservation expired.
        try:
            await bot.refund_star_payment(
                user_id=message.from_user.id,
                telegram_payment_charge_id=payment.telegram_payment_charge_id,
            )
            async with engine.begin() as conn:
                await conn.execute(update(orders).where(orders.c.id == order["id"]).values(
                    status="refunded", telegram_charge_id=payment.telegram_payment_charge_id,
                    updated_at=now_utc()
                ))
            await message.answer("Срок резерва истёк. Оплата автоматически возвращена через Telegram Stars.")
        except TelegramAPIError:
            log.exception("Automatic refund failed for late payment")
            await message.answer(
                "Платёж получен после окончания резерва. Заказ передан администратору для проверки возврата."
            )
            await notify_admin(bot, f"⚠️ Поздняя оплата заказа #{order['id']}. Нужна ручная проверка возврата.")
    else:
        await message.answer("Не удалось сопоставить платёж с заказом. Обратись в поддержку.")
        await notify_admin(bot, "⚠️ Получен платёж, который не удалось сопоставить с заказом.")


@router.callback_query(F.data == "profile")
async def profile(call: CallbackQuery):
    await call.answer()
    count = len(await get_user_orders(call.from_user.id, 1000))
    await call.message.edit_text(
        f"👤 <b>Профиль</b>\n\n"
        f"ID: <code>{call.from_user.id}</code>\n"
        f"Имя: {call.from_user.first_name or '—'}\n"
        f"Заказов: {count}",
        reply_markup=back_menu(),
    )


@router.callback_query(F.data == "my_orders")
async def my_orders(call: CallbackQuery):
    await call.answer()
    items = await get_user_orders(call.from_user.id)
    if not items:
        await call.message.edit_text("📦 У тебя пока нет заказов.", reply_markup=back_menu())
        return
    labels = {
        "pending_payment": "Ожидает оплаты",
        "paid_pending_delivery": "Оплачен · ожидает выдачи",
        "delivered": "Выдан",
        "refunded": "Возвращён",
        "expired": "Истёк",
        "invoice_error": "Ошибка создания счёта",
    }
    lines = ["📦 <b>Мои заказы</b>"]
    for item in items:
        lines.append(
            f"\n<b>#{item['id']} — {item['product_title']}</b>\n"
            f"{money(item['amount'])} · {labels.get(item['status'], item['status'])}"
        )
    await call.message.edit_text("\n".join(lines), reply_markup=back_menu())


@router.callback_query(F.data == "support")
async def support(call: CallbackQuery):
    await call.answer()
    if SUPPORT_URL:
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="Открыть поддержку", url=SUPPORT_URL)],
            [InlineKeyboardButton(text="⬅️ Главное меню", callback_data="home")],
        ])
        await call.message.edit_text("💬 Нажми кнопку, чтобы связаться с поддержкой.", reply_markup=keyboard)
    else:
        await call.message.edit_text(
            f"💬 Поддержка NOVA STORE\nНапиши администратору: <code>{ADMIN_ID}</code>",
            reply_markup=back_menu(),
        )


@router.callback_query(F.data == "admin")
async def admin_panel(call: CallbackQuery):
    await call.answer()
    if not is_admin(call.from_user.id):
        return
    await call.message.edit_text("⚙️ <b>Админ-панель NOVA STORE</b>", reply_markup=admin_menu())


@router.callback_query(F.data == "admin_add")
async def admin_add_start(call: CallbackQuery, state: FSMContext):
    await call.answer()
    if not is_admin(call.from_user.id):
        return
    await state.set_state(AddProduct.title)
    await call.message.answer("Введи название товара (до 120 символов):")


@router.message(AddProduct.title)
async def add_title(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        await state.clear()
        return
    title = (message.text or "").strip()
    if not title or len(title) > 120:
        await message.answer("Название должно содержать от 1 до 120 символов.")
        return
    await state.update_data(title=title)
    await state.set_state(AddProduct.description)
    await message.answer("Введи описание товара (до 900 символов):")


@router.message(AddProduct.description)
async def add_description(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        await state.clear()
        return
    description = (message.text or "").strip()
    if not description or len(description) > MAX_TEXT:
        await message.answer("Описание должно содержать от 1 до 900 символов.")
        return
    await state.update_data(description=description)
    await state.set_state(AddProduct.price)
    await message.answer("Введи цену в Telegram Stars (целое число больше 0):")


@router.message(AddProduct.price)
async def add_price(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        await state.clear()
        return
    try:
        price = int((message.text or "").strip())
        if price <= 0 or price > 1_000_000:
            raise ValueError
    except ValueError:
        await message.answer("Цена должна быть целым числом от 1 до 1 000 000 Stars.")
        return
    await state.update_data(price=price)
    await state.set_state(AddProduct.stock)
    await message.answer("Введи количество реально доступных единиц товара (0 или больше):")


@router.message(AddProduct.stock)
async def add_stock(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        await state.clear()
        return
    try:
        stock = int((message.text or "").strip())
        if stock < 0 or stock > 1_000_000:
            raise ValueError
    except ValueError:
        await message.answer("Количество должно быть целым числом от 0 до 1 000 000.")
        return
    data = await state.get_data()
    async with engine.begin() as conn:
        result = await conn.execute(insert(products).values(
            title=data["title"],
            description=data["description"],
            price=data["price"],
            stock=stock,
            reserved=0,
            active=True,
            created_at=now_utc(),
        ).returning(products.c.id))
        product_id = result.scalar_one()
    await state.clear()
    await message.answer(
        f"✅ Товар добавлен.\nID: <code>{product_id}</code>\n"
        f"{data['title']} · {money(data['price'])} · Остаток: {stock}",
        reply_markup=admin_menu(),
    )


@router.callback_query(F.data == "admin_products")
async def admin_products_view(call: CallbackQuery):
    await call.answer()
    if not is_admin(call.from_user.id):
        return
    items = await list_products(available_only=False)
    if not items:
        await call.message.edit_text("Активных товаров нет.", reply_markup=admin_menu())
        return
    lines = ["📋 <b>Товары</b>"]
    for item in items:
        lines.append(
            f"\n<b>#{item['id']} {item['title']}</b>\n"
            f"Цена: {money(item['price'])} · Остаток: {item['stock']} · Резерв: {item['reserved']}\n"
            f"<code>/price {item['id']} 100</code> — цена\n"
            f"<code>/stock {item['id']} 5</code> — остаток\n"
            f"<code>/delete {item['id']}</code> — скрыть"
        )
    await call.message.edit_text("\n".join(lines), reply_markup=admin_menu())


@router.callback_query(F.data == "admin_orders")
async def admin_orders_view(call: CallbackQuery):
    await call.answer()
    if not is_admin(call.from_user.id):
        return
    items = await admin_orders()
    if not items:
        await call.message.edit_text("Заказов пока нет.", reply_markup=admin_menu())
        return
    names = {
        "pending_payment": "Ожидает оплаты",
        "paid_pending_delivery": "Оплачен · нужна выдача",
        "delivered": "Выдан",
        "refunded": "Возвращён",
        "expired": "Истёк",
        "invoice_error": "Ошибка счёта",
    }
    lines = ["🧾 <b>Последние заказы</b>"]
    for item in items:
        lines.append(
            f"\n#{item['id']} · {item['product_title']}\n"
            f"Покупатель: <code>{item['user_id']}</code> · {money(item['amount'])}\n"
            f"Статус: {names.get(item['status'], item['status'])}"
        )
        if item["status"] == "paid_pending_delivery":
            lines.append(f"<code>/deliver {item['id']}</code> · <code>/refund {item['id']}</code>")
    await call.message.edit_text("\n".join(lines), reply_markup=admin_menu())


@router.callback_query(F.data == "admin_stats")
async def admin_stats(call: CallbackQuery):
    await call.answer()
    if not is_admin(call.from_user.id):
        return
    user_count, product_count, paid_count, stars = await stats()
    await call.message.edit_text(
        "📊 <b>Статистика NOVA STORE</b>\n\n"
        f"Пользователей: {user_count}\n"
        f"Активных товаров: {product_count}\n"
        f"Оплаченных заказов: {paid_count}\n"
        f"Сумма оплаченных заказов: {money(stars)}",
        reply_markup=admin_menu(),
    )


@router.message(Command("admin"))
async def admin_command(message: Message):
    if not is_admin(message.from_user.id):
        return
    await message.answer("⚙️ <b>Админ-панель NOVA STORE</b>", reply_markup=admin_menu())


@router.message(Command("add_product"))
async def add_product_command(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        return
    await state.set_state(AddProduct.title)
    await message.answer("Введи название товара (до 120 символов):")


@router.message(Command("products"))
async def products_command(message: Message):
    if not is_admin(message.from_user.id):
        return
    items = await list_products(available_only=False)
    if not items:
        await message.answer("Активных товаров нет.")
        return
    for item in items:
        await message.answer(
            f"#{item['id']} · {item['title']}\nЦена: {money(item['price'])}\n"
            f"Остаток: {item['stock']} · Резерв: {item['reserved']}\n"
            f"/price {item['id']} 100\n/stock {item['id']} 5\n/delete {item['id']}"
        )


@router.message(Command("orders"))
async def orders_command(message: Message):
    if not is_admin(message.from_user.id):
        return
    items = await admin_orders()
    if not items:
        await message.answer("Заказов пока нет.")
        return
    for item in items:
        await message.answer(
            f"Заказ #{item['id']} · {item['product_title']}\n"
            f"Покупатель: {item['user_id']}\n{money(item['amount'])}\nСтатус: {item['status']}"
        )


@router.message(Command("stats"))
async def stats_command(message: Message):
    if not is_admin(message.from_user.id):
        return
    user_count, product_count, paid_count, stars = await stats()
    await message.answer(
        f"Пользователей: {user_count}\nАктивных товаров: {product_count}\n"
        f"Оплаченных заказов: {paid_count}\nВыручка в Stars: {stars}"
    )


@router.message(Command("price"))
async def set_price(message: Message):
    if not is_admin(message.from_user.id):
        return
    parts = (message.text or "").split()
    if len(parts) != 3 or not parts[1].isdigit() or not parts[2].isdigit():
        await message.answer("Формат: /price ID ЦЕНА")
        return
    product_id, price = int(parts[1]), int(parts[2])
    if price < 1 or price > 1_000_000:
        await message.answer("Цена должна быть от 1 до 1 000 000 Stars.")
        return
    async with engine.begin() as conn:
        result = await conn.execute(update(products).where(
            and_(products.c.id == product_id, products.c.active.is_(True))
        ).values(price=price))
    await message.answer("Цена обновлена." if result.rowcount else "Активный товар не найден.")


@router.message(Command("stock"))
async def set_stock(message: Message):
    if not is_admin(message.from_user.id):
        return
    parts = (message.text or "").split()
    if len(parts) != 3 or not parts[1].isdigit() or not parts[2].isdigit():
        await message.answer("Формат: /stock ID КОЛИЧЕСТВО")
        return
    product_id, stock = int(parts[1]), int(parts[2])
    if stock > 1_000_000:
        await message.answer("Слишком большое количество.")
        return
    async with engine.begin() as conn:
        result = await conn.execute(update(products).where(
            and_(products.c.id == product_id, products.c.active.is_(True))
        ).values(stock=stock))
    await message.answer("Остаток обновлён." if result.rowcount else "Активный товар не найден.")


@router.message(Command("delete"))
async def delete_product(message: Message):
    if not is_admin(message.from_user.id):
        return
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        await message.answer("Формат: /delete ID")
        return
    product_id = int(parts[1])
    async with engine.begin() as conn:
        result = await conn.execute(update(products).where(
            and_(products.c.id == product_id, products.c.active.is_(True))
        ).values(active=False))
    await message.answer("Товар скрыт из каталога." if result.rowcount else "Активный товар не найден.")


@router.message(Command("edit"))
async def edit_product(message: Message):
    if not is_admin(message.from_user.id):
        return
    parts = (message.text or "").split(maxsplit=3)
    if len(parts) != 4 or not parts[1].isdigit() or parts[2] not in {"title", "description"}:
        await message.answer(
            "Формат: /edit ID title Новый заголовок\\n"
            "или: /edit ID description Новое описание"
        )
        return
    product_id = int(parts[1])
    value = parts[3].strip()
    limit = 120 if parts[2] == "title" else MAX_TEXT
    if not value or len(value) > limit:
        await message.answer(f"Текст должен содержать от 1 до {limit} символов.")
        return
    column = products.c.title if parts[2] == "title" else products.c.description
    async with engine.begin() as conn:
        result = await conn.execute(
            update(products).where(and_(
                products.c.id == product_id,
                products.c.active.is_(True),
            )).values({column.key: value})
        )
    await message.answer("Товар обновлён." if result.rowcount else "Активный товар не найден.")


@router.message(Command("deliver"))
async def deliver_order(message: Message, bot: Bot):
    if not is_admin(message.from_user.id):
        return
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        await message.answer("Формат: /deliver ID_ЗАКАЗА")
        return
    order_id = int(parts[1])
    order = await get_order(order_id)
    if not order or order["status"] != "paid_pending_delivery":
        await message.answer("Заказ не найден или не ожидает выдачи.")
        return
    changed = await finalize_delivery(order_id)
    if not changed:
        await message.answer("Статус заказа уже изменился.")
        return
    try:
        await bot.send_message(order["user_id"], f"📦 Заказ <b>#{order_id}</b> выдан администратором.")
    except TelegramAPIError:
        log.exception("Could not notify buyer about delivery")
    await message.answer(f"Заказ #{order_id} отмечен как выданный.")


@router.message(Command("refund"))
async def refund_order(message: Message, bot: Bot):
    if not is_admin(message.from_user.id):
        return
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        await message.answer("Формат: /refund ID_ЗАКАЗА")
        return
    order_id = int(parts[1])
    order = await get_order(order_id)
    if not order or order["status"] != "paid_pending_delivery":
        await message.answer("Можно вернуть только оплаченный заказ, который ещё не выдан.")
        return
    if not order["telegram_charge_id"]:
        await message.answer("У заказа отсутствует Telegram charge ID. Нужна ручная проверка.")
        return
    try:
        await bot.refund_star_payment(
            user_id=order["user_id"],
            telegram_payment_charge_id=order["telegram_charge_id"],
        )
    except TelegramAPIError:
        log.exception("Telegram Stars refund failed")
        await message.answer("Telegram не подтвердил возврат. Статус заказа не изменён.")
        return
    changed = await update_order_status(order_id, "paid_pending_delivery", "refunded")
    if changed:
        await release_stock(order_id)
        try:
            await bot.send_message(order["user_id"], f"↩️ По заказу <b>#{order_id}</b> оформлен возврат Telegram Stars.")
        except TelegramAPIError:
            log.exception("Could not notify buyer about refund")
        await message.answer(f"Возврат заказа #{order_id} подтверждён Telegram.")
    else:
        await message.answer("Возврат отправлен, но статус изменился параллельно. Проверь заказ вручную.")


async def health(request: web.Request) -> web.Response:
    return web.json_response({"status": "ok", "service": "NOVA STORE"})


async def start_health_server():
    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    log.info("Health server listening on port %s", PORT)
    return runner


async def main():
    await init_db()
    await expire_reservations()
    bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher()
    dp.include_router(router)
    runner = await start_health_server()
    try:
        await bot.delete_webhook(drop_pending_updates=False)
        log.info("NOVA STORE bot started")
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
    finally:
        await runner.cleanup()
        await bot.session.close()
        await engine.dispose()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        log.info("NOVA STORE stopped")
