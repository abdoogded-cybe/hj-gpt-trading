import os
import json
import time
import math
import sqlite3
import threading
import requests
from flask import Flask, jsonify

app = Flask(__name__)

API_KEY = os.environ["OTCHARTS_API_KEY"].strip()
DB = "/tmp/hj_market.sqlite3"

SYMBOLS = [
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
    "AUDUSD_otc",
    "USDCAD_otc"
]


def database():
    return sqlite3.connect(DB, timeout=10)


def initialize():
    with database() as db:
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


def set_state(key, value):
    with database() as db:
        db.execute("""
            INSERT OR REPLACE INTO state
            VALUES (?, ?)
        """, (key, str(value)))


def process_event(event, payload):
    try:
        data = json.loads(payload)
    except ValueError:
        return

    if not isinstance(data, dict):
        return

    with database() as db:
        db.execute("""
            INSERT INTO state VALUES ('events', '1')
            ON CONFLICT(key) DO UPDATE SET
            value = CAST(value AS INTEGER) + 1
        """)

    if event == "connected":
        set_state("status", "CONNECTED")
        set_state("error", "")
        return

    if "price" not in data:
        return

    try:
        symbol = str(data["symbol"]).upper()
        symbol = symbol.replace("-", "_")
        symbol = symbol.replace("/", "")

        if symbol.endswith("_OTC"):
            symbol = symbol[:-4] + "_otc"
        elif symbol.endswith("OTC"):
            symbol = symbol[:-3] + "_otc"
        elif symbol + "_otc" in SYMBOLS:
            symbol += "_otc"

        price = float(data["price"])

        if symbol not in SYMBOLS:
            print("Unknown symbol:", symbol, flush=True)
            return

        if not math.isfinite(price) or price <= 0:
            return

        with database() as db:
            db.execute("""
                INSERT OR REPLACE INTO prices
                VALUES (?, ?, ?)
            """, (symbol, price, time.time()))

        set_state("status", "CONNECTED")
        set_state("error", "")

    except (ValueError, KeyError, TypeError):
        return


def stream_market():
    while True:
        try:
            set_state("status", "CONNECTING")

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
                timeout=(15, 60)
            ) as response:

                response.raise_for_status()
                set_state("status", "STREAM_OPEN")

                event = ""
                lines = []
                buffer = b""

                for chunk in response.iter_content(
                    chunk_size=1
                ):
                    if not chunk:
                        continue

                    buffer += chunk

                    if len(buffer) > 1048576:
                        raise ValueError("Buffer limit")

                    if chunk != b"\n":
                        continue

                    line = buffer.decode(
                        "utf-8", errors="replace"
                    ).rstrip("\r\n")

                    buffer = b""

                    if line.startswith("event:"):
                        event = line[6:].strip()

                    elif line.startswith("data:"):
                        lines.append(line[5:].strip())

                    elif line == "":
                        if lines:
                            process_event(
                                event,
                                "\n".join(lines)
                            )

                        event = ""
                        lines = []

                raise ConnectionError("Stream closed")

        except Exception as e:
            error = type(e).__name__
            set_state("status", "RECONNECTING")
            set_state("error", error)
            print("Stream error:", error, flush=True)
            time.sleep(10)


@app.route("/")
@app.route("/api/prices")
def market_prices():
    with database() as db:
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

    return jsonify({
        "bot": "HJ GPT Trading",
        "version": "SQLITE-1",
        "mode": "DEMO",
        "status": state.get("status", "CONNECTING"),
        "connected": list(prices.keys()),
        "prices": prices,
        "events_received": int(state.get("events", 0)),
        "error": state.get("error") or None
    }), 200, {
        "Cache-Control": "no-store"
    }


initialize()

threading.Thread(
    target=stream_market,
    daemon=True
).start()
