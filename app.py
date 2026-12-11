
import os
import json
import time
import math
import sqlite3
import threading
import requests

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from contextlib import contextmanager
from flask import Flask, jsonify

app = Flask(__name__)

API_KEY = os.environ["OTCHARTS_API_KEY"].strip()
DB = "/tmp/hj_market_v3.sqlite3"

SYMBOLS = [
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
    "AUDUSD_otc",
    "USDCAD_otc"
]


@contextmanager
def database():
    db = sqlite3.connect(DB, timeout=10)

    try:
        db.execute("PRAGMA busy_timeout=10000")
        db.execute("PRAGMA synchronous=NORMAL")
        yield db
        db.commit()

    except Exception:
        db.rollback()
        raise

    finally:
        db.close()


def initialize():
    with database() as db:
        db.execute("PRAGMA journal_mode=WAL")

        db.execute("""
            CREATE TABLE IF NOT EXISTS prices (
                symbol TEXT PRIMARY KEY,
                price REAL,
                updated REAL
            )
        """)

        db.execute("""
            CREATE TABLE IF NOT EXISTS state (
                key TEXT PRIMARY KEY,
                value TEXT
            )
        """)

        db.execute("DELETE FROM prices")
        db.execute("DELETE FROM state")


def update_state(status, error="", retry_at=0):
    with database() as db:
        db.executemany(
            "INSERT OR REPLACE INTO state VALUES (?, ?)",
            [
                ("status", status),
                ("error", error),
                ("retry_at", str(retry_at))
            ]
        )

        if status != "CONNECTED":
            db.execute("DELETE FROM prices")


def process_event(event, payload):
    try:
        data = json.loads(payload)

    except ValueError:
        return

    if not isinstance(data, dict):
        return

    symbol = None
    price = None

    if "price" in data:
        try:
            raw = str(data["symbol"]).upper()

            for char in ["/", "-", "_", " "]:
                raw = raw.replace(char, "")

            if raw.endswith("OTC"):
                raw = raw[:-3]

            symbol = raw + "_otc"
            price = float(data["price"])

            if symbol not in SYMBOLS:
                symbol = None

            if not math.isfinite(price) or price <= 0:
                symbol = None

        except (ValueError, KeyError, TypeError):
            symbol = None

    with database() as db:
        db.execute("""
            INSERT INTO state VALUES ('events', '1')
            ON CONFLICT(key) DO UPDATE SET
            value = CAST(value AS INTEGER) + 1
        """)

        if event == "connected" or symbol is not None:
            db.executemany(
                "INSERT OR REPLACE INTO state VALUES (?, ?)",
                [
                    ("status", "CONNECTED"),
                    ("error", ""),
                    ("retry_at", "0")
                ]
            )

        if symbol is not None:
            db.execute("""
                INSERT OR REPLACE INTO prices
                VALUES (?, ?, ?)
            """, (symbol, price, time.time()))


def retry_seconds(response, fallback):
    value = response.headers.get("Retry-After", "")

    try:
        return max(120, int(value))

    except ValueError:
        pass

    try:
        target = parsedate_to_datetime(value)

        if target.tzinfo is None:
            target = target.replace(tzinfo=timezone.utc)

        seconds = (
            target - datetime.now(timezone.utc)
        ).total_seconds()

        return max(120, math.ceil(seconds))

    except (ValueError, TypeError, OverflowError):
        return fallback


def stream_market():
    delay = 15
    rate_delay = 120

    while True:
        try:
            update_state("CONNECTING")

            print("Connecting to OTCharts", flush=True)

            with requests.get(
                "https://otcharts.com/v1/stream",
                headers={
                    "Authorization": "Bearer " + API_KEY,
                    "Accept": "text/event-stream",
                    "Accept-Encoding": "identity"
                },
                params={
                    "venue": "otc",
                    "symbol": ",".join(SYMBOLS)
                },
                stream=True,
                timeout=(15, 90)
            ) as response:

                print(
                    "OTCharts HTTP:",
                    response.status_code,
                    flush=True
                )

                if response.status_code == 429:
                    retry = retry_seconds(
                        response, rate_delay
                    )

                    update_state(
                        "RATE_LIMITED",
                        "HTTP 429",
                        time.time() + retry
                    )

                    response.close()

                    print(
                        "Rate limited. Retry in:",
                        retry,
                        flush=True
                    )

                    time.sleep(retry)
                    rate_delay = min(rate_delay * 2, 900)
                    continue

                if response.status_code in (401, 403):
                    update_state(
                        "AUTH_ERROR",
                        "HTTP " + str(response.status_code)
                    )

                    response.close()
                    return

                response.raise_for_status()

                update_state("STREAM_OPEN")

                event = ""
                lines = []
                size = 0

                for raw in response.iter_lines(chunk_size=1):

                    line = raw.decode(
                        "utf-8", errors="replace"
                    ).rstrip("\r")

                    if line.startswith("event:"):
                        event = line[6:].strip()

                    elif line.startswith("data:"):
                        value = line[5:].strip()
                        size += len(value)

                        if size > 1048576:
                            raise ValueError("SSE buffer limit")

                        lines.append(value)

                    elif line == "":
                        if lines:
                            process_event(
                                event,
                                "\n".join(lines)
                            )

                            delay = 15
                            rate_delay = 120

                        event = ""
                        lines = []
                        size = 0

                raise ConnectionError("Stream closed")

        except Exception as e:
            error = type(e).__name__

            if isinstance(e, requests.HTTPError):
                if e.response is not None:
                    error += " HTTP " + str(
                        e.response.status_code
                    )

            print("OTCharts error:", error, flush=True)

            try:
                update_state(
                    "RECONNECTING",
                    error,
                    time.time() + delay
                )

            except sqlite3.Error:
                print("Database unavailable", flush=True)

            time.sleep(delay)
            delay = min(delay * 2, 300)


@app.route("/")
@app.route("/api/prices")
def market_prices():
    try:
        with database() as db:
            db.execute("BEGIN")

            rows = db.execute(
                "SELECT symbol, price, updated FROM prices"
            ).fetchall()

            state = dict(db.execute(
                "SELECT key, value FROM state"
            ).fetchall())

        now = time.time()

        prices = {
            symbol: {
                "price": price,
                "received_at": updated
            }
            for symbol, price, updated in rows
            if now - updated < 15
        }

        status = state.get("status", "CONNECTING")

        if status == "CONNECTED" and not prices:
            status = "WAITING_FOR_TICKS"

        retry_at = float(state.get("retry_at", 0))

        return jsonify({
            "bot": "HJ GPT Trading",
            "version": "STREAM-FIX-3",
            "mode": "DEMO",
            "status": status,
            "connected": list(prices.keys()),
            "prices": prices,
            "events_received": int(state.get("events", 0)),
            "error": state.get("error") or None,
            "retry_in_seconds": max(
                0, math.ceil(retry_at - now)
            )
        }), 200, {
            "Cache-Control": "no-store"
        }

    except sqlite3.Error:
        return jsonify({
            "bot": "HJ GPT Trading",
            "version": "STREAM-FIX-3",
            "status": "DATABASE_UNAVAILABLE",
            "prices": {},
            "error": "Database temporarily unavailable"
        }), 503


initialize()

threading.Thread(
    target=stream_market,
    daemon=True
).start()
