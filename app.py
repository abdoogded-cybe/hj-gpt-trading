import os
import json
import time
import math
import threading
import requests

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from flask import Flask, jsonify

app = Flask(__name__)

API_KEY = os.environ["OTCHARTS_API_KEY"].strip()

SYMBOLS = [
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
    "AUDUSD_otc",
    "USDCAD_otc"
]

LOCK = threading.Lock()
PRICES = {}
STATE = {
    "status": "CONNECTING",
    "error": "",
    "retry_at": 0,
    "events": 0
}


def update_state(status, error="", retry_at=0):
    with LOCK:
        STATE.update(
            status=status,
            error=error,
            retry_at=retry_at
        )

        if status != "CONNECTED":
            PRICES.clear()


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

    with LOCK:
        STATE["events"] += 1

        if event == "connected" or symbol is not None:
            STATE.update(
                status="CONNECTED",
                error="",
                retry_at=0
            )

        if symbol is not None:
            PRICES[symbol] = {
                "price": price,
                "received_at": time.time()
            }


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

            update_state(
                "RECONNECTING",
                error,
                time.time() + delay
            )

            time.sleep(delay)
            delay = min(delay * 2, 300)


@app.route("/")
@app.route("/api/prices")
def market_prices():

    with LOCK:
        state = dict(STATE)
        snapshot = {
            symbol: dict(value)
            for symbol, value in PRICES.items()
        }

    now = time.time()

    prices = {
        symbol: value
        for symbol, value in snapshot.items()
        if 0 <= now - value["received_at"] < 15
    }

    status = state.get("status", "CONNECTING")

    if status == "CONNECTED" and not prices:
        status = "WAITING_FOR_TICKS"

    return jsonify({
        "bot": "HJ GPT Trading",
        "version": "MEMORY-FIX-1",
        "mode": "DEMO",
        "status": status,
        "connected": list(prices.keys()),
        "prices": prices,
        "events_received": state["events"],
        "error": state["error"] or None,
        "retry_in_seconds": max(
            0,
            math.ceil(state["retry_at"] - now)
        )
    }), 200, {
        "Cache-Control": "no-store"
    }


threading.Thread(
    target=stream_market,
    daemon=True
).start()
