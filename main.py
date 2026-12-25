from __future__ import annotations

import asyncio
import html
import logging
import os
import re
import secrets
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_CEILING
from pathlib import Path
from typing import Any

import aiohttp
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.filters.command import CommandObject
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message
from dotenv import load_dotenv


load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("katakuri_goat")


@dataclass(frozen=True)
class Settings:
    bot_token: str
    admin_ids: set[int]
    xrocket_pay_token: str
    xrocket_pay_base_url: str
    payout_asset: str
    database_path: Path


def load_settings() -> Settings:
    bot_token = os.getenv("BOT_TOKEN", "").strip()
    xrocket_pay_token = os.getenv("XROCKET_PAY_TOKEN", "").strip()
    raw_admins = os.getenv("ADMIN_IDS", "")
    admin_ids: set[int] = set()
    for item in raw_admins.split(","):
        item = item.strip()
        if item:
            try:
                admin_ids.add(int(item))
            except ValueError as exc:
                raise RuntimeError("ADMIN_IDS должен содержать числовые Telegram ID через запятую") from exc

    if not bot_token:
        raise RuntimeError("Укажи BOT_TOKEN в .env")
    if not admin_ids:
        raise RuntimeError("Укажи хотя бы один Telegram ID в ADMIN_IDS в .env")

    base_url = os.getenv("XROCKET_PAY_BASE_URL", "https://pay.api.xrocket.exchange").rstrip("/")
    return Settings(
        bot_token=bot_token,
        admin_ids=admin_ids,
        xrocket_pay_token=xrocket_pay_token,
        xrocket_pay_base_url=base_url,
        payout_asset="USDT",
        database_path=Path(os.getenv("DATABASE_PATH", "data/katakuri_goat.sqlite3")),
    )


class ProviderRejected(Exception):
    """The provider returned an explicit unsuccessful API response."""

    def __init__(self, message: str, problem_type: str | None = None) -> None:
        super().__init__(message)
        self.problem_type = problem_type


class ProviderUncertain(Exception):
    """The request may have reached the provider, but its result is unknown."""


class XrocketPayClient:
    def __init__(self, session: aiohttp.ClientSession, token: str, base_url: str) -> None:
        self.session = session
        self.token = token
        self.base_url = base_url

    @property
    def headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token}", "Accept": "application/json"}

    async def _read_json(self, response: aiohttp.ClientResponse) -> dict[str, Any]:
        try:
            data = await response.json(content_type=None)
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
            raise ProviderUncertain from exc
        if not isinstance(data, dict):
            raise ProviderUncertain("Unexpected xRocket response")
        if response.status >= 500:
            raise ProviderUncertain("xRocket server error")
        if response.status >= 400:
            detail = data.get("detail") or data.get("message") or data.get("title") or "xRocket rejected the request"
            raise ProviderRejected(str(detail), str(data.get("type", "")) or None)
        return data

    @staticmethod
    def _cheque_data(data: dict[str, Any]) -> dict[str, Any]:
        nested = data.get("data")
        return nested if isinstance(nested, dict) else data

    async def get_multi_cheque(self, client_cheque_id: str) -> dict[str, Any] | None:
        url = f"{self.base_url}/api/v1/multi-cheque"
        try:
            async with self.session.get(
                url, params={"clientChequeId": client_cheque_id}, headers=self.headers
            ) as response:
                if response.status == 404:
                    return None
                data = await self._read_json(response)
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise ProviderUncertain from exc
        return self._cheque_data(data)

    async def create_multi_cheque(self, amount_per_user: str, users: int, client_cheque_id: str) -> tuple[str, str]:
        existing = await self.get_multi_cheque(client_cheque_id)
        if existing:
            url = (existing.get("links") or {}).get("telegramMiniAppLink")
            if url:
                return str(existing.get("chequeId", client_cheque_id)), str(url)

        payload = {
            "asset": settings.payout_asset,
            "amountPerUser": amount_per_user,
            "users": users,
            "clientChequeId": client_cheque_id,
            "description": "katakuri goat",
        }
        endpoint = f"{self.base_url}/api/v1/multi-cheques"
        try:
            async with self.session.post(endpoint, json=payload, headers=self.headers) as response:
                data = await self._read_json(response)
        except ProviderRejected:
            # A repeated clientChequeId means an earlier request may already have succeeded.
            existing = await self.get_multi_cheque(client_cheque_id)
            if existing:
                url = (existing.get("links") or {}).get("telegramMiniAppLink")
                if url:
                    return str(existing.get("chequeId", client_cheque_id)), str(url)
            raise
        except ProviderUncertain:
            # Reconcile a timed-out create request by its idempotency key before asking for a retry.
            existing = await self.get_multi_cheque(client_cheque_id)
            if existing:
                url = (existing.get("links") or {}).get("telegramMiniAppLink")
                if url:
                    return str(existing.get("chequeId", client_cheque_id)), str(url)
            raise

        cheque = self._cheque_data(data)
        link = (cheque.get("links") or {}).get("telegramMiniAppLink")
        cheque_id = cheque.get("chequeId")
        if not link:
            existing = await self.get_multi_cheque(client_cheque_id)
            if existing:
                link = (existing.get("links") or {}).get("telegramMiniAppLink")
                cheque_id = existing.get("chequeId", cheque_id)
        if not link:
            raise ProviderUncertain("xRocket response did not contain telegramMiniAppLink")
        return str(cheque_id or client_cheque_id), str(link)

    async def get_invoice(self, client_invoice_id: str) -> dict[str, Any] | None:
        url = f"{self.base_url}/api/v1/invoice"
        try:
            async with self.session.get(
                url, params={"clientInvoiceId": client_invoice_id}, headers=self.headers
            ) as response:
                if response.status == 404:
                    return None
                data = await self._read_json(response)
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise ProviderUncertain from exc
        return self._cheque_data(data)

    async def get_app_fee_percent(self) -> Decimal:
        url = f"{self.base_url}/api/v1/app-info"
        try:
            async with self.session.get(url, headers=self.headers) as response:
                data = await self._read_json(response)
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise ProviderUncertain from exc
        app_info = self._cheque_data(data)
        try:
            fee = Decimal(str(app_info["feePercents"]))
        except (KeyError, InvalidOperation, TypeError) as exc:
            raise ProviderUncertain("xRocket app info did not contain feePercents") from exc
        if not fee.is_finite() or fee < 0 or fee >= 100:
            raise ProviderUncertain("xRocket returned an invalid incoming fee percentage")
        return fee

    async def get_available_balance(self, asset: str) -> Decimal:
        url = f"{self.base_url}/api/v1/balances"
        try:
            async with self.session.get(url, headers=self.headers) as response:
                data = await self._read_json(response)
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise ProviderUncertain from exc
        balances = data.get("balances", [])
        if not isinstance(balances, list):
            raise ProviderUncertain("xRocket returned an invalid balances response")
        for item in balances:
            if isinstance(item, dict) and str(item.get("asset", "")).upper() == asset.upper():
                try:
                    available = Decimal(str(item["available"]))
                except (KeyError, InvalidOperation, TypeError) as exc:
                    raise ProviderUncertain("xRocket returned an invalid available balance") from exc
                if not available.is_finite() or available < 0:
                    raise ProviderUncertain("xRocket returned an invalid available balance")
                return available
        return Decimal("0")

    async def create_invoice(
        self, amount: str, client_invoice_id: str, telegram_user_id: int, username: str | None
    ) -> tuple[str, str]:
        existing = await self.get_invoice(client_invoice_id)
        if existing:
            link = (existing.get("links") or {}).get("telegramBotLink")
            if link:
                return str(existing.get("id", client_invoice_id)), str(link)

        payload: dict[str, Any] = {
            "priceAmount": amount,
            "priceCurrency": settings.payout_asset,
            "payCurrencies": [settings.payout_asset],
            "clientInvoiceId": client_invoice_id,
            "description": "katakuri goat: пополнение мультичека",
            "expiresIn": 0,
            "customer": {"telegramId": str(telegram_user_id)},
        }
        if username:
            payload["customer"]["telegramUsername"] = username

        endpoint = f"{self.base_url}/api/v1/invoices"
        try:
            async with self.session.post(endpoint, json=payload, headers=self.headers) as response:
                data = await self._read_json(response)
        except ProviderRejected:
            existing = await self.get_invoice(client_invoice_id)
            if existing:
                link = (existing.get("links") or {}).get("telegramBotLink")
                if link:
                    return str(existing.get("id", client_invoice_id)), str(link)
            raise
        except ProviderUncertain:
            existing = await self.get_invoice(client_invoice_id)
            if existing:
                link = (existing.get("links") or {}).get("telegramBotLink")
                if link:
                    return str(existing.get("id", client_invoice_id)), str(link)
            raise

        invoice = self._cheque_data(data)
        link = (invoice.get("links") or {}).get("telegramBotLink")
        invoice_id = invoice.get("id")
        if not link:
            existing = await self.get_invoice(client_invoice_id)
            if existing:
                link = (existing.get("links") or {}).get("telegramBotLink")
                invoice_id = existing.get("id", invoice_id)
        if not link:
            raise ProviderUncertain("xRocket response did not contain telegramBotLink")
        return str(invoice_id or client_invoice_id), str(link)

    async def get_payout(self, client_payout_id: str) -> dict[str, Any] | None:
        url = f"{self.base_url}/api/v1/payout"
        try:
            async with self.session.get(
                url, params={"clientPayoutId": client_payout_id}, headers=self.headers
            ) as response:
                if response.status == 404:
                    return None
                data = await self._read_json(response)
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise ProviderUncertain from exc
        return self._cheque_data(data)

    async def create_payout(self, user_id: int, amount: str, client_payout_id: str) -> tuple[str, str]:
        existing = await self.get_payout(client_payout_id)
        if existing:
            return str(existing.get("payoutId", client_payout_id)), str(existing.get("status", "pending"))

        payload = {
            "targetType": "telegram_user_id",
            "target": str(user_id),
            "asset": settings.payout_asset,
            "amount": amount,
            "clientPayoutId": client_payout_id,
            "description": "Katakuri Pay withdrawal",
        }
        endpoint = f"{self.base_url}/api/v1/payouts"
        try:
            async with self.session.post(endpoint, json=payload, headers=self.headers) as response:
                data = await self._read_json(response)
        except ProviderRejected as exc:
            existing = await self.get_payout(client_payout_id)
            if existing:
                return str(existing.get("payoutId", client_payout_id)), str(existing.get("status", "pending"))
            if exc.problem_type and "payout_client_id_duplicate" in exc.problem_type:
                raise ProviderUncertain from exc
            raise
        except ProviderUncertain:
            existing = await self.get_payout(client_payout_id)
            if existing:
                return str(existing.get("payoutId", client_payout_id)), str(existing.get("status", "pending"))
            raise

        payout = self._cheque_data(data)
        payout_id = payout.get("payoutId")
        status = payout.get("status")
        if not payout_id or not status:
            existing = await self.get_payout(client_payout_id)
            if existing:
                return str(existing.get("payoutId", client_payout_id)), str(existing.get("status", "pending"))
            raise ProviderUncertain("xRocket response did not contain payout details")
        return str(payout_id), str(status)


class Database:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute(
                """CREATE TABLE IF NOT EXISTS campaigns (
                    token TEXT PRIMARY KEY,
                    kind TEXT NOT NULL CHECK(kind IN ('crypto', 'gift_manual')),
                    amount TEXT,
                    asset TEXT,
                    gift_label TEXT,
                    total INTEGER NOT NULL,
                    remaining INTEGER NOT NULL,
                    created_by INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                )"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS claims (
                    token TEXT NOT NULL REFERENCES campaigns(token),
                    user_id INTEGER NOT NULL,
                    username TEXT,
                    first_name TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('pending', 'delivered')),
                    delivery_url TEXT,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY(token, user_id)
                )"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS balances (
                    user_id INTEGER NOT NULL,
                    asset TEXT NOT NULL,
                    amount_units INTEGER NOT NULL,
                    PRIMARY KEY(user_id, asset)
                )"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS withdrawals (
                    client_payout_id TEXT PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    amount_units INTEGER NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('pending', 'completed', 'failed')),
                    payout_id TEXT,
                    created_at TEXT NOT NULL
                )"""
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS one_pending_withdrawal_per_user "
                "ON withdrawals(user_id) WHERE status = 'pending'"
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS balance_transactions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    asset TEXT NOT NULL,
                    delta_units INTEGER NOT NULL,
                    admin_id INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                )"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS cheque_orders (
                    client_invoice_id TEXT PRIMARY KEY,
                    created_by INTEGER NOT NULL,
                    amount_per_user TEXT NOT NULL,
                    users INTEGER NOT NULL,
                    client_cheque_id TEXT NOT NULL UNIQUE,
                    invoice_id TEXT,
                    invoice_url TEXT,
                    cheque_id TEXT,
                    cheque_url TEXT,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )"""
            )
    @contextmanager
    def connect(self):
        conn = sqlite3.connect(self.path, timeout=15)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def create_campaign(
        self,
        token: str,
        kind: str,
        total: int,
        created_by: int,
        amount: str | None = None,
        asset: str | None = None,
        gift_label: str | None = None,
    ) -> None:
        with self.connect() as conn:
            conn.execute(
                """INSERT INTO campaigns
                   (token, kind, amount, asset, gift_label, total, remaining, created_by, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    token,
                    kind,
                    amount,
                    asset,
                    gift_label,
                    total,
                    total,
                    created_by,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )

    def create_cheque_order(
        self, client_invoice_id: str, created_by: int, amount_per_user: str, users: int, client_cheque_id: str
    ) -> None:
        with self.connect() as conn:
            conn.execute(
                """INSERT OR IGNORE INTO cheque_orders
                   (client_invoice_id, created_by, amount_per_user, users, client_cheque_id, status, created_at)
                   VALUES (?, ?, ?, ?, ?, 'creating_invoice', ?)""",
                (
                    client_invoice_id,
                    created_by,
                    amount_per_user,
                    users,
                    client_cheque_id,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )

    def get_cheque_order(self, client_invoice_id: str) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM cheque_orders WHERE client_invoice_id = ?", (client_invoice_id,)
            ).fetchone()
            return dict(row) if row else None

    def set_cheque_invoice(self, client_invoice_id: str, invoice_id: str, invoice_url: str) -> None:
        with self.connect() as conn:
            conn.execute(
                """UPDATE cheque_orders SET invoice_id = ?, invoice_url = ?, status = 'awaiting_payment'
                   WHERE client_invoice_id = ?""",
                (invoice_id, invoice_url, client_invoice_id),
            )

    def mark_cheque_order_paid(self, client_invoice_id: str) -> None:
        with self.connect() as conn:
            conn.execute(
                "UPDATE cheque_orders SET status = 'paid' WHERE client_invoice_id = ? AND status != 'completed'",
                (client_invoice_id,),
            )

    def complete_cheque_order(self, client_invoice_id: str, cheque_id: str, cheque_url: str) -> None:
        with self.connect() as conn:
            conn.execute(
                """UPDATE cheque_orders SET cheque_id = ?, cheque_url = ?, status = 'completed'
                   WHERE client_invoice_id = ?""",
                (cheque_id, cheque_url, client_invoice_id),
            )

    def reserve_claim(self, token: str, user: Any) -> tuple[str, dict[str, Any] | None]:
        """Reserve one activation atomically before doing an external API call."""
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            campaign_row = conn.execute("SELECT * FROM campaigns WHERE token = ?", (token,)).fetchone()
            if campaign_row is None:
                conn.rollback()
                return "missing", None

            existing = conn.execute(
                "SELECT status FROM claims WHERE token = ? AND user_id = ?", (token, user.id)
            ).fetchone()
            if existing is not None:
                conn.rollback()
                return ("already" if existing["status"] == "delivered" else "pending"), dict(campaign_row)

            update = conn.execute(
                "UPDATE campaigns SET remaining = remaining - 1 WHERE token = ? AND remaining > 0", (token,)
            )
            if update.rowcount != 1:
                conn.rollback()
                return "empty", dict(campaign_row)

            conn.execute(
                """INSERT INTO claims
                   (token, user_id, username, first_name, status, created_at)
                   VALUES (?, ?, ?, ?, 'pending', ?)""",
                (
                    token,
                    user.id,
                    user.username,
                    user.first_name or "Пользователь",
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            campaign = dict(campaign_row)
            campaign["remaining"] -= 1
            conn.commit()
            return "reserved", campaign

    def finish_claim(self, token: str, user_id: int, delivery_url: str | None = None) -> None:
        with self.connect() as conn:
            conn.execute(
                "UPDATE claims SET status = 'delivered', delivery_url = ? WHERE token = ? AND user_id = ?",
                (delivery_url, token, user_id),
            )

    def release_claim(self, token: str, user_id: int) -> None:
        """Release an activation only after the provider explicitly rejected it."""
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            deleted = conn.execute(
                "DELETE FROM claims WHERE token = ? AND user_id = ? AND status = 'pending'", (token, user_id)
            )
            if deleted.rowcount == 1:
                conn.execute("UPDATE campaigns SET remaining = remaining + 1 WHERE token = ?", (token,))
            conn.commit()

    def get_balance_units(self, user_id: int, asset: str) -> int:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT amount_units FROM balances WHERE user_id = ? AND asset = ?", (user_id, asset)
            ).fetchone()
            return int(row["amount_units"]) if row else 0

    def get_pending_withdrawal(self, user_id: int) -> dict[str, Any] | None:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM withdrawals WHERE user_id = ? AND status = 'pending'", (user_id,)
            ).fetchone()
            return dict(row) if row else None

    def reserve_withdrawal(
        self, user_id: int, asset: str, amount_units: int, client_payout_id: str
    ) -> tuple[str, dict[str, Any] | None, int]:
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            pending = conn.execute(
                "SELECT * FROM withdrawals WHERE user_id = ? AND status = 'pending'", (user_id,)
            ).fetchone()
            if pending:
                conn.rollback()
                balance = self.get_balance_units(user_id, asset)
                return "pending", dict(pending), balance

            row = conn.execute(
                "SELECT amount_units FROM balances WHERE user_id = ? AND asset = ?", (user_id, asset)
            ).fetchone()
            balance = int(row["amount_units"]) if row else 0
            if amount_units > balance:
                conn.rollback()
                return "insufficient", None, balance

            updated = balance - amount_units
            conn.execute(
                """INSERT INTO balances (user_id, asset, amount_units) VALUES (?, ?, ?)
                   ON CONFLICT(user_id, asset) DO UPDATE SET amount_units = excluded.amount_units""",
                (user_id, asset, updated),
            )
            conn.execute(
                """INSERT INTO withdrawals
                   (client_payout_id, user_id, amount_units, status, created_at)
                   VALUES (?, ?, ?, 'pending', ?)""",
                (client_payout_id, user_id, amount_units, datetime.now(timezone.utc).isoformat()),
            )
            conn.commit()
            return "reserved", {
                "client_payout_id": client_payout_id,
                "user_id": user_id,
                "amount_units": amount_units,
                "status": "pending",
            }, updated

    def complete_withdrawal(self, client_payout_id: str, payout_id: str) -> None:
        with self.connect() as conn:
            conn.execute(
                "UPDATE withdrawals SET status = 'completed', payout_id = ? "
                "WHERE client_payout_id = ? AND status = 'pending'",
                (payout_id, client_payout_id),
            )

    def fail_withdrawal(self, client_payout_id: str, asset: str) -> None:
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT user_id, amount_units FROM withdrawals "
                "WHERE client_payout_id = ? AND status = 'pending'",
                (client_payout_id,),
            ).fetchone()
            if row:
                conn.execute(
                    "UPDATE withdrawals SET status = 'failed' WHERE client_payout_id = ? AND status = 'pending'",
                    (client_payout_id,),
                )
                conn.execute(
                    """INSERT INTO balances (user_id, asset, amount_units) VALUES (?, ?, ?)
                       ON CONFLICT(user_id, asset) DO UPDATE
                       SET amount_units = balances.amount_units + excluded.amount_units""",
                    (row["user_id"], asset, row["amount_units"]),
                )
            conn.commit()

    def adjust_balance(self, user_id: int, asset: str, delta_units: int, admin_id: int) -> int:
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT amount_units FROM balances WHERE user_id = ? AND asset = ?", (user_id, asset)
            ).fetchone()
            current = int(row["amount_units"]) if row else 0
            updated = current + delta_units
            if updated < 0:
                raise ValueError("Баланс не может стать отрицательным")
            conn.execute(
                """INSERT INTO balances (user_id, asset, amount_units) VALUES (?, ?, ?)
                   ON CONFLICT(user_id, asset) DO UPDATE SET amount_units = excluded.amount_units""",
                (user_id, asset, updated),
            )
            conn.execute(
                """INSERT INTO balance_transactions (user_id, asset, delta_units, admin_id, created_at)
                   VALUES (?, ?, ?, ?, ?)""",
                (user_id, asset, delta_units, admin_id, datetime.now(timezone.utc).isoformat()),
            )
            conn.commit()
            return updated

    def recent_balance_transactions(self, user_id: int, asset: str, limit: int = 5) -> list[sqlite3.Row]:
        with self.connect() as conn:
            return conn.execute(
                """SELECT delta_units, created_at FROM balance_transactions
                   WHERE user_id = ? AND asset = ? ORDER BY id DESC LIMIT ?""",
                (user_id, asset, limit),
            ).fetchall()


class AdminFlow(StatesGroup):
    xrocket_amount = State()
    activation_count = State()
    balance_user_id = State()
    balance_delta = State()


class UserFlow(StatesGroup):
    withdrawal_amount = State()


router = Router()
settings = load_settings()
database = Database(settings.database_path)
xrocket_client: XrocketPayClient | None = None
bot_username = ""


def is_admin(user_id: int) -> bool:
    return user_id in settings.admin_ids


def admin_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Создать мультичек xRocket",
                    icon_custom_emoji_id="6028346797368283073",
                    style="primary",
                    callback_data="new_xrocket",
                )
            ],
            [
                InlineKeyboardButton(
                    text="Создать чек на новый подарок",
                    icon_custom_emoji_id="5289907366450475991",
                    style="success",
                    callback_data="new_gift",
                )
            ],
            [
                InlineKeyboardButton(
                    text="Изменить внутренний баланс",
                    icon_custom_emoji_id="5902376939879932052",
                    callback_data="admin_balance",
                )
            ],
        ]
    )


def welcome_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="Профиль",
                    icon_custom_emoji_id="5307594157739515229",
                    callback_data="open_profile",
                )
            ]
        ]
    )


def welcome_text() -> str:
    return (
        '<tg-emoji emoji-id="5319234077457404261">🦋</tg-emoji> '
        "<b>Katakuri Pay — удобный способ получать и выводить средства!</b>\n\n"
        "Забирайте чеки, получайте подарки и выводите средства на "
        '<tg-emoji emoji-id="6028346797368283073">✈️</tg-emoji> <b>xRocket</b> '
        "или прямо на свой профиль, если это подарок.\n\n"
        '<tg-emoji emoji-id="5846184826184408721">🎁</tg-emoji> '
        "Управляйте своими средствами просто, быстро и удобно — всё в одном боте!\n\n"
        '<tg-emoji emoji-id="5283080528818360566">🚀</tg-emoji> '
        "<b>Katakuri Pay — наши средства, ваши возможности!</b>"
    )


def format_balance_units(units: int) -> str:
    value = format(Decimal(units) / Decimal(1_000_000), "f")
    return value.rstrip("0").rstrip(".") if "." in value else value


def cancel_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Отменить создание", style="danger", callback_data="cancel_create")]
        ]
    )


def make_claim_link(token: str) -> str:
    return f"https://t.me/{bot_username}?start=c_{token}"


async def notify_admins(bot: Bot, text: str, user_id: int) -> None:
    keyboard = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Открыть профиль получателя", url=f"tg://user?id={user_id}")]
        ]
    )
    for admin_id in settings.admin_ids:
        try:
            await bot.send_message(admin_id, text, reply_markup=keyboard)
        except Exception:
            logger.info("Could not notify admin %s; the admin may not have started the bot", admin_id)


@router.message(CommandStart())
async def start(message: Message, command: CommandObject, bot: Bot) -> None:
    if not message.from_user:
        return
    argument = command.args or ""
    if argument.startswith("c_"):
        token = argument[2:]
        if not re.fullmatch(r"[A-Za-z0-9_-]{8,40}", token):
            await message.answer("Ссылка на чек недействительна.")
            return
        if message.chat.type != "private":
            await message.answer("Открой ссылку в личном чате с ботом, чтобы активировать чек.")
            return
        await claim_campaign(message, bot, token)
        return

    await message.answer(welcome_text(), reply_markup=welcome_keyboard())


@router.callback_query(F.data == "open_profile")
async def open_profile(callback: CallbackQuery) -> None:
    user = callback.from_user
    if not user:
        await callback.answer()
        return
    balance_units = database.get_balance_units(user.id, settings.payout_asset)
    balance = Decimal(balance_units) / Decimal(1_000_000)
    await callback.answer()
    await callback.message.answer(
        '<tg-emoji emoji-id="5769126056262898415">👛</tg-emoji> <b>Кошелёк</b>\n\n'
        '<tg-emoji emoji-id="5902376939879932052">💰</tg-emoji> '
        f"Tether: {balance:.6f} USDT\n\n"
        '<tg-emoji emoji-id="5289907366450475991">🧸</tg-emoji> '
        "<b>Новый мишка:</b> 0 шт.\n\n"
        f'≈ <tg-emoji emoji-id="5460978422111021593">💸</tg-emoji>{balance:.2f}',
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text="Вывести средства",
                        icon_custom_emoji_id="5963087934696459905",
                        style="primary",
                        callback_data="start_withdrawal",
                    )
                ],
                [InlineKeyboardButton(text="На главную", callback_data="back_home")],
            ]
        ),
    )


@router.callback_query(F.data == "back_home")
async def back_home(callback: CallbackQuery) -> None:
    await callback.answer()
    await callback.message.answer(welcome_text(), reply_markup=welcome_keyboard())


@router.callback_query(F.data == "start_withdrawal")
async def start_withdrawal(callback: CallbackQuery, state: FSMContext) -> None:
    user = callback.from_user
    if not user:
        await callback.answer()
        return
    if callback.message.chat.type != "private":
        await callback.answer("Вывод доступен в личном чате с ботом", show_alert=True)
        return
    if not settings.xrocket_pay_token or xrocket_client is None:
        await callback.answer("xRocket Pay пока не настроен", show_alert=True)
        return

    pending = database.get_pending_withdrawal(user.id)
    await callback.answer()
    if pending:
        await process_withdrawal(callback.message, user, pending)
        return

    await state.clear()
    await state.set_state(UserFlow.withdrawal_amount)
    await callback.message.answer(
        '<tg-emoji emoji-id="5902376939879932052">💰</tg-emoji> '
        "<b>Сумма вывода</b>\n"
        f"Минимум — <b>0.01 USDT</b>. Доступно: "
        f"<b>{format_balance_units(database.get_balance_units(user.id, settings.payout_asset))} USDT</b>. Введи сумму:\n"
        "Средства будут автоматически отправлены на твой xRocket.",
        reply_markup=cancel_withdrawal_keyboard(),
    )


def cancel_withdrawal_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Отменить вывод", style="danger", callback_data="cancel_withdrawal")]
        ]
    )


@router.callback_query(F.data == "cancel_withdrawal")
async def cancel_withdrawal(callback: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await callback.answer("Вывод отменён")
    await callback.message.answer("Вывод отменён.")


@router.message(UserFlow.withdrawal_amount)
async def receive_withdrawal_amount(message: Message, state: FSMContext) -> None:
    user = message.from_user
    if not user:
        await state.clear()
        return
    raw = (message.text or "").strip().replace(",", ".")
    try:
        amount = Decimal(raw)
        if not amount.is_finite() or amount < Decimal("0.01") or amount > Decimal("25000"):
            raise InvalidOperation
        if amount.as_tuple().exponent < -6:
            raise InvalidOperation
    except (InvalidOperation, ValueError):
        await message.answer(
            '<tg-emoji emoji-id="5902376939879932052">💰</tg-emoji> '
            "Введи сумму от 0.01 до 25000 USDT (до 6 знаков после точки)."
        )
        return

    if xrocket_client is None:
        await state.clear()
        await message.answer("xRocket Pay пока не настроен. Обратись к администратору.")
        return

    amount_units = int(amount * Decimal(1_000_000))
    client_payout_id = f"kgw_{secrets.token_urlsafe(12)}"
    status, withdrawal, current_balance = database.reserve_withdrawal(
        user.id, settings.payout_asset, amount_units, client_payout_id
    )
    await state.clear()
    if status == "insufficient":
        await message.answer(
            "Недостаточно средств на внутреннем балансе.\n"
            f"Доступно: <b>{format_balance_units(current_balance)} {settings.payout_asset}</b>."
        )
        return
    if status == "pending" and withdrawal:
        await process_withdrawal(message, user, withdrawal)
        return
    if withdrawal:
        await process_withdrawal(message, user, withdrawal)


async def process_withdrawal(message: Message, user: Any, withdrawal: dict[str, Any]) -> None:
    if xrocket_client is None:
        await message.answer("xRocket Pay пока не настроен. Сумма остаётся зарезервированной для проверки.")
        return
    client_payout_id = withdrawal["client_payout_id"]
    amount = Decimal(withdrawal["amount_units"]) / Decimal(1_000_000)
    try:
        payout_id, status = await xrocket_client.create_payout(
            user.id, format(amount, "f"), client_payout_id
        )
    except ProviderRejected:
        database.fail_withdrawal(client_payout_id, settings.payout_asset)
        logger.exception("xRocket rejected user payout %s", client_payout_id)
        await message.answer(
            "xRocket не выполнил вывод. Внутренний баланс восстановлен; проверь, что у тебя есть аккаунт xRocket."
        )
        return
    except ProviderUncertain:
        logger.exception("xRocket payout result is uncertain for %s", client_payout_id)
        await message.answer(
            "xRocket пока не подтвердил вывод. Сумма зарезервирована, но повторный запрос не создаст дубль. "
            "Нажми «Вывести средства» в профиле, чтобы повторно проверить статус."
        )
        return

    if status == "finished":
        database.complete_withdrawal(client_payout_id, payout_id)
        await message.answer(
            '<tg-emoji emoji-id="5963087934696459905">💸</tg-emoji> '
            f"На xRocket отправлено <b>{format(amount, 'f')} {settings.payout_asset}</b>."
        )
    elif status == "failed":
        database.fail_withdrawal(client_payout_id, settings.payout_asset)
        await message.answer("xRocket отклонил вывод. Сумма возвращена на внутренний баланс.")
    else:
        await message.answer(
            f"Вывод <b>{format(amount, 'f')} {settings.payout_asset}</b> ещё обрабатывается в xRocket. "
            "Средства остаются зарезервированными."
        )


@router.message(Command("admin"))
async def admin_panel(message: Message) -> None:
    if not message.from_user or not is_admin(message.from_user.id):
        await message.answer("Нет доступа.")
        return
    if message.chat.type != "private":
        await message.answer("Админ-панель доступна в личном чате с ботом.")
        return
    await message.answer(
        '<tg-emoji emoji-id="5319234077457404261">🦋</tg-emoji> '
        "<b>Katakuri Pay</b>\n<i>Панель администратора</i>\n\nВыбери действие:",
        reply_markup=admin_keyboard(),
    )


@router.callback_query(F.data == "admin_balance")
async def admin_balance(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_admin(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await state.set_state(AdminFlow.balance_user_id)
    await callback.answer()
    await callback.message.answer(
        "<b>Изменение внутреннего баланса</b>\nВведи Telegram ID пользователя.",
        reply_markup=cancel_keyboard(),
    )


@router.message(AdminFlow.balance_user_id)
async def receive_balance_user_id(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_admin(message.from_user.id):
        await state.clear()
        return
    try:
        user_id = int((message.text or "").strip())
        if user_id <= 0:
            raise ValueError
    except ValueError:
        await message.answer("Введи положительный числовой Telegram ID.")
        return
    await state.update_data(balance_user_id=user_id)
    await state.set_state(AdminFlow.balance_delta)
    await message.answer(
        '<tg-emoji emoji-id="5902376939879932052">💰</tg-emoji> '
        "Введи изменение в USDT: <code>+10</code> зачислит, <code>-2</code> спишет. До 6 знаков после точки.",
        reply_markup=cancel_keyboard(),
    )


@router.message(AdminFlow.balance_delta)
async def receive_balance_delta(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip().replace(",", ".")
    try:
        delta = Decimal(raw)
        if not delta.is_finite() or delta == 0 or abs(delta) > Decimal("25000"):
            raise InvalidOperation
        if delta.as_tuple().exponent < -6:
            raise InvalidOperation
    except (InvalidOperation, ValueError):
        await message.answer(
            '<tg-emoji emoji-id="5902376939879932052">💰</tg-emoji> '
            "Введи ненулевую сумму до 25000 USDT (до 6 знаков после точки)."
        )
        return

    data = await state.get_data()
    user_id = int(data["balance_user_id"])
    delta_units = int(delta * Decimal(1_000_000))
    try:
        new_balance = database.adjust_balance(
            user_id, settings.payout_asset, delta_units, message.from_user.id
        )
    except ValueError:
        await message.answer("На балансе пользователя недостаточно средств для такого списания.")
        return

    await state.clear()
    await message.answer(
        f"Баланс пользователя <code>{user_id}</code> изменён.\n"
        f"Текущий баланс: <b>{format_balance_units(new_balance)} {settings.payout_asset}</b>."
    )
    try:
        await bot.send_message(
            user_id,
            f"Администратор изменил твой внутренний баланс.\n"
            f"Сейчас: <b>{format_balance_units(new_balance)} {settings.payout_asset}</b>.",
        )
    except Exception:
        logger.info("Could not notify user %s about the balance update", user_id)


@router.callback_query(F.data == "new_xrocket")
async def new_xrocket(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_admin(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    if not settings.xrocket_pay_token:
        await callback.answer("Сначала настрой XROCKET_PAY_TOKEN в .env", show_alert=True)
        return
    await state.clear()
    await state.set_state(AdminFlow.xrocket_amount)
    await callback.answer()
    await callback.message.answer(
        '<tg-emoji emoji-id="5902376939879932052">💰</tg-emoji> '
        "<b>Сумма на одного получателя</b>\n"
        f"Введи сумму в {settings.payout_asset}, например <code>5</code> или <code>0.5</code>.\n\n"
        "Следующим шагом укажешь число активаций. Бот выставит счёт на общую сумму, а после оплаты создаст мультичек.",
        reply_markup=cancel_keyboard(),
    )


@router.callback_query(F.data == "new_gift")
async def new_gift(callback: CallbackQuery, state: FSMContext) -> None:
    if not callback.from_user or not is_admin(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    await state.set_state(AdminFlow.activation_count)
    await state.update_data(kind="gift_manual")
    await callback.answer()
    await callback.message.answer(
        '<tg-emoji emoji-id="5289907366450475991">🧸</tg-emoji> '
        "<b>Новый подарок</b>\n"
        "Напиши название подарка для ручной выдачи. Например: <code>Telegram Premium на 3 месяца</code>.",
        reply_markup=cancel_keyboard(),
    )


@router.callback_query(F.data == "cancel_create")
async def cancel_create(callback: CallbackQuery, state: FSMContext) -> None:
    if callback.from_user and is_admin(callback.from_user.id):
        await state.clear()
        await callback.answer("Создание отменено")
        await callback.message.answer("Ок, отменил.", reply_markup=admin_keyboard())
    else:
        await callback.answer("Нет доступа", show_alert=True)


@router.message(AdminFlow.xrocket_amount)
async def receive_xrocket_amount(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip().replace(",", ".")
    try:
        amount = Decimal(raw)
        if not amount.is_finite() or amount <= 0 or amount > Decimal("25000"):
            raise InvalidOperation
        if amount.as_tuple().exponent < -6:
            raise InvalidOperation
    except (InvalidOperation, ValueError):
        await message.answer(
            '<tg-emoji emoji-id="5902376939879932052">💰</tg-emoji> '
            "Введи сумму больше нуля и не больше 25000 USDT (до 6 знаков после точки)."
        )
        return

    await state.update_data(
        kind="xrocket",
        amount=format(amount, "f"),
        client_cheque_id=f"kg_{secrets.token_urlsafe(12)}",
        client_invoice_id=f"kg_inv_{secrets.token_urlsafe(12)}",
    )
    await state.set_state(AdminFlow.activation_count)
    await message.answer(
        "<b>Число активаций</b>\nСколько получателей смогут открыть чек? Введи число от 1 до 10000.",
        reply_markup=cancel_keyboard(),
    )


@router.message(AdminFlow.activation_count)
async def receive_activation_count(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_admin(message.from_user.id):
        await state.clear()
        return
    data = await state.get_data()
    kind = data.get("kind")

    if kind == "gift_manual":
        label = (message.text or "").strip()
        if not label or len(label) > 100:
            await message.answer("Название подарка должно быть от 1 до 100 символов.")
            return
        await state.update_data(gift_label=label)
        await message.answer(
            "<b>Число активаций</b>\nСколько человек смогут получить подарок? Введи число от 1 до 10000.",
            reply_markup=cancel_keyboard(),
        )
        # After the description, switch to a small explicit marker so the next message is parsed as a count.
        await state.update_data(kind="gift_manual_count")
        return

    if kind == "gift_manual_count":
        label = data.get("gift_label", "Telegram-подарок")
        total = parse_activation_count(message.text)
        if total is None:
            await message.answer("Введи целое число от 1 до 10000.")
            return
        token = secrets.token_urlsafe(12)
        database.create_campaign(token, "gift_manual", total, message.from_user.id, gift_label=label)
        await state.clear()
        link = make_claim_link(token)
        await message.answer(
            '<tg-emoji emoji-id="5289907366450475991">🧸</tg-emoji> '
            f"<b>Чек на подарок создан</b>\nНазвание: <b>{label}</b>\n"
            f"Активаций: <b>{total}</b>\nСсылка: {link}",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="Открыть ссылку", url=link)]]),
        )
        return

    if kind == "xrocket":
        total = parse_activation_count(message.text)
        if total is None:
            await message.answer("Введи целое число от 1 до 10000.")
            return
        if xrocket_client is None:
            await state.clear()
            await message.answer("xRocket API не настроен. Проверь XROCKET_PAY_TOKEN в .env.")
            return
        full_amount = format(Decimal(data["amount"]) * total, "f")
        database.create_cheque_order(
            data["client_invoice_id"],
            message.from_user.id,
            data["amount"],
            total,
            data["client_cheque_id"],
        )
        try:
            fee_percent = await xrocket_client.get_app_fee_percent()
            invoice_amount = calculate_invoice_amount(full_amount, fee_percent)
            invoice_id, invoice_link = await xrocket_client.create_invoice(
                format(invoice_amount, "f"),
                data["client_invoice_id"],
                message.from_user.id,
                message.from_user.username,
            )
        except ProviderRejected as exc:
            logger.exception("xRocket rejected invoice creation")
            await message.answer(
                f"xRocket отклонил создание счёта: <code>{html.escape(str(exc))}</code>\n"
                "Проверь API-токен и настройки приложения. Повтори ввод числа активаций — бот проверит счёт по ID."
            )
            return
        except ProviderUncertain:
            logger.exception("xRocket invoice creation result is uncertain")
            await message.answer(
                "xRocket пока не подтвердил создание счёта. Повтори то же число активаций: бот проверит его по ID, "
                "чтобы не выставить второй счёт."
            )
            return

        database.set_cheque_invoice(data["client_invoice_id"], invoice_id, invoice_link)
        await state.clear()
        await message.answer(
            '<tg-emoji emoji-id="6028346797368283073">✈️</tg-emoji> '
            "<b>Счёт для мультичека готов</b>\n"
            '<tg-emoji emoji-id="5902376939879932052">💰</tg-emoji> '
            f"На получателя: <b>{data['amount']} {settings.payout_asset}</b>\n"
            f"Активаций: <b>{total}</b>\n"
            f"Сумма мультичека: <b>{full_amount} {settings.payout_asset}</b>\n"
            f"Счёт с учётом комиссии xRocket ({fee_percent}%): <b>{format(invoice_amount, 'f')} {settings.payout_asset}</b>\n\n"
            "Оплати счёт xRocket. После оплаты нажми «Проверить оплату» — бот подтвердит платёж и создаст мультичек.",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="Оплатить счёт xRocket", url=invoice_link)],
                    [InlineKeyboardButton(text="Проверить оплату", callback_data=f"verify_cheque_payment:{data['client_invoice_id']}")],
                ]
            ),
        )
        return

    await state.clear()
    await message.answer("Сессия создания истекла. Открой /admin и начни заново.")


@router.callback_query(F.data.startswith("verify_cheque_payment:"))
async def verify_cheque_payment(callback: CallbackQuery) -> None:
    if not callback.from_user or not is_admin(callback.from_user.id):
        await callback.answer("Нет доступа", show_alert=True)
        return
    if xrocket_client is None:
        await callback.answer("xRocket API не настроен", show_alert=True)
        return

    client_invoice_id = (callback.data or "").partition(":")[2]
    order = database.get_cheque_order(client_invoice_id)
    if order is None:
        await callback.answer("Счёт не найден", show_alert=True)
        return
    if order["status"] == "completed" and order.get("cheque_url"):
        await callback.answer("Мультичек уже создан")
        await callback.message.answer(
            f"Ссылка на готовый мультичек xRocket: {order['cheque_url']}",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text="Открыть мультичек", url=order["cheque_url"])]]
            ),
        )
        return

    await callback.answer("Проверяю оплату…")
    try:
        invoice = await xrocket_client.get_invoice(client_invoice_id)
    except ProviderUncertain:
        logger.exception("xRocket invoice status could not be checked")
        await callback.message.answer("Не удалось проверить статус счёта. Попробуй ещё раз чуть позже.")
        return
    except ProviderRejected:
        logger.exception("xRocket rejected invoice status request")
        await callback.message.answer("xRocket отклонил проверку счёта. Проверь токен Pay API и попробуй позже.")
        return
    if not invoice:
        await callback.message.answer("Счёт xRocket пока не найден. Попробуй проверить оплату ещё раз.")
        return
    if invoice.get("status") != "paid":
        status = str(invoice.get("status", "неизвестен"))
        await callback.message.answer(
            f"xRocket пока не подтвердил полную оплату счёта (статус: <code>{status}</code>). "
            "После оплаты нажми «Проверить оплату» ещё раз."
        )
        return

    database.mark_cheque_order_paid(client_invoice_id)
    required_amount = Decimal(order["amount_per_user"]) * int(order["users"])
    try:
        available_balance = await xrocket_client.get_available_balance(settings.payout_asset)
    except ProviderUncertain:
        logger.exception("xRocket application balance could not be checked")
        await callback.message.answer(
            "Оплата счёта подтверждена, но не удалось проверить доступный баланс приложения. "
            "Попробуй нажать «Проверить оплату» ещё раз."
        )
        return
    except ProviderRejected as exc:
        logger.exception("xRocket rejected application balance request")
        await callback.message.answer(
            f"xRocket отклонил проверку баланса: <code>{html.escape(str(exc))}</code>"
        )
        return

    if available_balance < required_amount:
        shortage = required_amount - available_balance
        await callback.message.answer(
            '<tg-emoji emoji-id="5902376939879932052">💰</tg-emoji> '
            "Счёт оплачен, но на балансе приложения пока недостаточно доступных средств для мультичека.\n"
            f"Нужно: <b>{format(required_amount, 'f')} {settings.payout_asset}</b>\n"
            f"Доступно: <b>{format(available_balance, 'f')} {settings.payout_asset}</b>\n"
            f"Не хватает: <b>{format(shortage, 'f')} {settings.payout_asset}</b>.\n\n"
            "Пополните баланс приложения xRocket на недостающую сумму и нажмите «Проверить оплату» ещё раз."
        )
        return

    try:
        cheque_id, cheque_url = await xrocket_client.create_multi_cheque(
            order["amount_per_user"], int(order["users"]), order["client_cheque_id"]
        )
    except ProviderRejected as exc:
        logger.exception("xRocket rejected multi-cheque creation after invoice payment")
        await callback.message.answer(
            '<tg-emoji emoji-id="5902376939879932052">💰</tg-emoji> '
            "Счёт оплачен, но xRocket отклонил создание мультичека.\n"
            f"Причина API: <code>{html.escape(str(exc))}</code>\n"
            f"Доступный баланс: <b>{format(available_balance, 'f')} {settings.payout_asset}</b>; "
            f"для мультичека нужно <b>{format(required_amount, 'f')} {settings.payout_asset}</b>.\n"
            "Поправь указанную причину и нажми «Проверить оплату» ещё раз."
        )
        return
    except ProviderUncertain:
        logger.exception("xRocket multi-cheque result is uncertain after invoice payment")
        await callback.message.answer(
            "Счёт оплачен, но xRocket пока не подтвердил создание мультичека. "
            "Нажми «Проверить оплату» ещё раз — бот сверит чек по ID запроса и не создаст дубль."
        )
        return

    database.complete_cheque_order(client_invoice_id, cheque_id, cheque_url)
    full_amount = format(Decimal(order["amount_per_user"]) * int(order["users"]), "f")
    await callback.message.answer(
        '<tg-emoji emoji-id="6028346797368283073">✈️</tg-emoji> '
        "<b>Оплата подтверждена, мультичек создан</b>\n"
        '<tg-emoji emoji-id="5902376939879932052">💰</tg-emoji> '
        f"На получателя: <b>{order['amount_per_user']} {settings.payout_asset}</b>\n"
        f"Активаций: <b>{order['users']}</b>\n"
        f"Оплачено: <b>{full_amount} {settings.payout_asset}</b>\n"
        f"ID чека: <code>{cheque_id}</code>\nСсылка: {cheque_url}",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text="Открыть мультичек", url=cheque_url)]]
        ),
    )


def calculate_invoice_amount(net_amount: str, fee_percent: Decimal) -> Decimal:
    """Gross up an invoice so its post-fee proceeds cover a cheque reserve."""
    amount = Decimal(net_amount)
    if fee_percent == 0:
        return amount
    net_ratio = Decimal("1") - fee_percent / Decimal("100")
    if net_ratio <= 0:
        raise ValueError("Invalid xRocket incoming fee percentage")
    gross = (amount / net_ratio).quantize(Decimal("0.000001"), rounding=ROUND_CEILING)
    # Leave one USDT micro-unit of headroom for provider-side fee rounding.
    return gross + Decimal("0.000001")


def parse_activation_count(value: str | None) -> int | None:
    if not value:
        return None
    try:
        count = int(value.strip())
    except ValueError:
        return None
    return count if 1 <= count <= 10000 else None


async def claim_campaign(message: Message, bot: Bot, token: str) -> None:
    user = message.from_user
    if not user:
        return
    status, campaign = database.reserve_claim(token, user)
    if status == "missing":
        await message.answer("Такого чека нет или ссылка неверна.")
        return
    if status == "empty":
        await message.answer("Все активации этого чека уже использованы.")
        return
    if status == "already":
        await message.answer("Ты уже активировал этот чек.")
        return
    if status == "pending":
        await message.answer("Активация уже обрабатывается. Если сообщение не пришло, напиши администратору.")
        return
    assert campaign is not None

    database.finish_claim(token, user.id)
    username = f"@{user.username}" if user.username else "не указан"
    await notify_admins(
        bot,
        "🎁 <b>Новая заявка на Telegram-подарок</b>\n"
        f"Подарок: <b>{campaign['gift_label']}</b>\n"
        f"Получатель: {user.first_name} ({username})\n"
        f"Telegram ID: <code>{user.id}</code>\n"
        f"Осталось активаций: {campaign['remaining']}",
        user.id,
    )
    await message.answer(
        f"Заявка на подарок <b>{campaign['gift_label']}</b> зарегистрирована.\n"
        "Администратор выдаст его вручную."
    )


async def main() -> None:
    global xrocket_client, bot_username
    timeout = aiohttp.ClientTimeout(total=25)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        if settings.xrocket_pay_token:
            xrocket_client = XrocketPayClient(session, settings.xrocket_pay_token, settings.xrocket_pay_base_url)
        bot = Bot(settings.bot_token, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
        info = await bot.get_me()
        bot_username = info.username or ""
        if not bot_username:
            raise RuntimeError("Не получилось определить username бота")
        logger.info("Starting @%s", bot_username)
        dispatcher = Dispatcher()
        dispatcher.include_router(router)
        try:
            await dispatcher.start_polling(bot, allowed_updates=dispatcher.resolve_used_update_types())
        finally:
            await bot.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (RuntimeError, KeyboardInterrupt) as exc:
        if isinstance(exc, RuntimeError):
            raise SystemExit(str(exc)) from exc
