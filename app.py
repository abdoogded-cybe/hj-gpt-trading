import os
import json
import time
import threading
import requests
from flask import Flask, jsonify

app = Flask(__name__)

API_KEY = os.environ["OTCHARTS_API_KEY"]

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

def stream_market():
    global status, connected

    while True:
        try:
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

                response.raise_for_status()
                event = ""
                response.encoding = "utf-8"

                for line in response.iter_lines(
                    chunk_size=1,
                    decode_unicode=True
                ):
                    if not line:
                        event = ""
                        continue

                    if line.startswith("event:"):
                        event = line[6:].strip()

                    elif line.startswith("data:"):
                        try:
                            data = json.loads(line[5:].strip())
                        except ValueError:
                            continue

                        with lock:
                            if event == "connected":
                                connected = data.get("symbols", [])
                                status = "CONNECTED"

                            elif event == "tick":
                                symbol = data.get("symbol")

                                if symbol in SYMBOLS:
                                    prices[symbol] = {
                                        "price": data.get("price"),
                                        "received_at": time.time()
                                    }

        except Exception:
            pass

        with lock:
            status = "RECONNECTING"
            connected = []
            prices.clear()

        time.sleep(10)

@app.route("/")
def home():
    return jsonify({
        "bot": "HJ GPT Trading",
        "mode": "DEMO",
        "status": status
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
            "prices": fresh
        })

threading.Thread(
    target=stream_market,
    daemon=True
).start()
