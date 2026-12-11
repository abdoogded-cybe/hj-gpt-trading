import os
import json
import time
import math
import threading
import requests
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

lock = threading.Lock()
prices = {}
connected = []
status = "CONNECTING"
last_error = None
events_received = 0


def process_event(event, payload):
    global status, connected, last_error, events_received

    try:
        data = json.loads(payload)
    except ValueError:
        return

    if not isinstance(data, dict):
        return

    with lock:
        events_received += 1

        if event == "connected":
            connected = data.get("symbols", [])
            status = "CONNECTED"
            last_error = None

        elif event == "tick" or "price" in data:
            symbol = data.get("symbol")

            try:
                price = float(data["price"])
            except (KeyError, ValueError, TypeError):
                return

            if symbol in SYMBOLS and math.isfinite(price) and price > 0:
                prices[symbol] = {
                    "price": price,
                    "received_at": time.time()
                }

                status = "CONNECTED"
                last_error = None

                if symbol not in connected:
                    connected.append(symbol)


def stream_market():
    global status, connected, last_error

    delay = 10

    while True:
        try:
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
                timeout=(15, 60)
            ) as response:

                response.raise_for_status()

                with lock:
                    status = "STREAM_OPEN"

                print("HTTP:", response.status_code, flush=True)

                buffer = bytearray()
                event = ""
                data_lines = []
                first_lines = 0

                for chunk in response.iter_content(chunk_size=1024):
                    if not chunk:
                        continue

                    buffer.extend(chunk)

                    if len(buffer) > 1048576:
                        raise ValueError("Stream buffer limit")

                    while b"\n" in buffer:
                        raw, _, remaining = buffer.partition(b"\n")
                        buffer = bytearray(remaining)

                        line = raw.decode(
                            "utf-8", errors="replace"
                        ).rstrip("\r")

                        if first_lines < 10:
                            print(
                                "SSE line type:",
                                line.split(":", 1)[0][:30],
                                flush=True
                            )
                            first_lines += 1

                        if line.startswith("event:"):
                            event = line[6:].strip()

                        elif line.startswith("data:"):
                            data_lines.append(line[5:].strip())

                        elif line == "":
                            if data_lines:
                                process_event(
                                    event,
                                    "\n".join(data_lines)
                                )
                                delay = 10

                            event = ""
                            data_lines = []

                raise ConnectionError("Stream closed")

        except Exception as e:
            error = type(e).__name__

            if isinstance(e, requests.HTTPError):
                if e.response is not None:
                    error += " HTTP " + str(e.response.status_code)

            print("OTCharts error:", error, flush=True)

            with lock:
                status = "RECONNECTING"
                last_error = error
                connected = []
                prices.clear()

        time.sleep(delay)
        delay = min(delay * 2, 300)


@app.route("/")
def home():
    return market_prices()


@app.route("/api/prices")
def market_prices():
    with lock:
        now = time.time()

        fresh = {
            symbol: data
            for symbol, data in prices.items()
            if now - data["received_at"] < 15
        }

        return jsonify({
            "bot": "HJ GPT Trading",
            "mode": "DEMO",
            "status": status,
            "connected": connected,
            "prices": fresh,
            "events_received": events_received,
            "error": last_error
        }), 200, {"Cache-Control": "no-store"}


threading.Thread(
    target=stream_market,
    daemon=True
).start()
