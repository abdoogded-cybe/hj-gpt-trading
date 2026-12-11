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

prices = {}
connected = []
lock = threading.Lock()
status = "CONNECTING"
last_error = None

def stream_market():
    global status, connected, last_error

    delay = 10

    while True:
        try:
            print("Connecting to OTCharts...", flush=True)

            with requests.get(
                "https://otcharts.com/v1/stream",
                headers={
                    "Authorization": "Bearer " + API_KEY,
                    "Accept": "text/event-stream"
                },
                params={
                    "venue": "otc",
                    "symbol": ",".join(SYMBOLS)
                },
                stream=True,
                timeout=(15, 60)
            ) as response:

                print(
                    "OTCharts HTTP:",
                    response.status_code,
                    flush=True
                )

                response.raise_for_status()
                response.encoding = "utf-8"

                content_type = response.headers.get(
                    "Content-Type", ""
                )

                if "text/event-stream" not in content_type:
                    raise ValueError("Invalid stream content type")

                event = ""
                lines = []

                for line in response.iter_lines(
                    chunk_size=1,
                    decode_unicode=True
                ):
                    if line.startswith("event:"):
                        event = line[6:].strip()

                    elif line.startswith("data:"):
                        lines.append(line[5:].strip())

                    elif line == "":
                        if not lines:
                            event = ""
                            continue

                        try:
                            data = json.loads("\n".join(lines))
                        except ValueError:
                            event = ""
                            lines = []
                            continue

                        if isinstance(data, dict):
                            with lock:
                                if event == "connected":
                                    connected = data.get(
                                        "symbols", []
                                    )
                                    status = "CONNECTED"
                                    last_error = None
                                    delay = 10

                                    print(
                                        "Connected:", connected,
                                        flush=True
                                    )

                                elif event == "tick":
                                    symbol = data.get("symbol")
                                    try:
                                        price = float(data["price"])
                                    except (KeyError, ValueError, TypeError):
                                        price = 0

                                    if symbol in SYMBOLS and math.isfinite(price) and price > 0:
                                        prices[symbol] = {
                                            "price": price,
                                            "received_at": time.time()
                                        }
                                        status = "CONNECTED"
                                        last_error = None
                                        delay = 10

                        event = ""
                        lines = []

                raise ConnectionError("Stream closed")

        except Exception as e:
            error = type(e).__name__

            if isinstance(e, requests.HTTPError):
                if e.response is not None:
                    error += " HTTP " + str(
                        e.response.status_code
                    )

            print("OTCharts error:", error, flush=True)

            with lock:
                last_error = error
                status = "RECONNECTING"
                connected = []
                prices.clear()

        time.sleep(delay)
        delay = min(delay * 2, 300)


@app.route("/")
def home():
    with lock:
        return jsonify({
            "bot": "HJ GPT Trading",
            "mode": "DEMO",
            "status": status,
            "error": last_error
        })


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
            "status": status,
            "connected": connected,
            "prices": fresh,
            "error": last_error
        })


threading.Thread(
    target=stream_market,
    daemon=True
).start()
