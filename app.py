
import os
import json
import time
import math
import sqlite3
import threading
import requests

from contextlib import contextmanager
from flask import Flask, jsonify

app = Flask(__name__)

API_KEY = os.environ["OTCHARTS_API_KEY"].strip()
DB = "/tmp/hj_market_v2.sqlite3"

SYMBOLS = [
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
    "AUDUSD_otc",
    "USDCAD_otc"
]

@contextmanager
def database():
    db = sqlite3.connect(DB, timeout=30)
    try:
        db.execute("PRAGMA busy_timeout=30000")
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


def update_state(status, error=""):
    with database() as db:
        db.executemany(
            "INSERT OR REPLACE INTO state VALUES (?, ?)",
            [
                ("status", status),
                ("error", error)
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

            raw = raw.replace("/", "")
            raw = raw.replace("-", "")
            raw = raw.replace("_", "")
            raw = raw.replace(" ", "")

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

        if symbol is not None:
            db.execute("""
                INSERT OR REPLACE INTO prices
                VALUES (?, ?, ?)
            """, (symbol, price, time.time()))

            db.executemany(
                "INSERT OR REPLACE INTO state VALUES (?, ?)",
                [
                    ("status", "CONNECTED"),
                    ("error", "")
                ]
            )


def stream_market():
    delay = 5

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

                response.raise_for_status()
                update_state("STREAM_OPEN")

                print("HTTP:", response.status_code, flush=True)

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
                            delay = 5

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
                update_state("RECONNECTING", error)
            except sqlite3.Error:
                print("Database unavailable", flush=True)

            time.sleep(delay)
            delay = min(delay * 2, 60)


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

        return jsonify({
            "bot": "HJ GPT Trading",
            "version": "SQLITE-WAL-2",
            "mode": "DEMO",
            "status": status,
            "connected": list(prices.keys()),
            "prices": prices,
            "events_received": int(state.get("events", 0)),
            "error": state.get("error") or None
        }), 200, {
            "Cache-Control": "no-store"
        }

    except sqlite3.Error:
        return jsonify({
            "bot": "HJ GPT Trading",
            "version": "SQLITE-WAL-2",
            "status": "DATABASE_UNAVAILABLE",
            "prices": {},
            "error": "Database temporarily unavailable"
        }), 503


initialize()

threading.Thread(
    target=stream_market,
    daemon=True
).start()
