import os
import json
import time
import math
import sqlite3
import threading
import requests
from contextlib import contextmanager
from flask import Flask, jsonify, send_from_directory

app = Flask(__name__)
API_KEY = os.environ['OTCHARTS_API_KEY'].strip()
DB = '/tmp/hj_fast_scan_v5.sqlite3'
SYMBOLS = ['EURUSD_otc', 'GBPUSD_otc', 'USDJPY_otc', 'AUDUSD_otc', 'USDCAD_otc']
HEADERS = {'Authorization': 'Bearer ' + API_KEY}
lock = threading.Lock()
attempts = {}

@contextmanager
def database():
    db = sqlite3.connect(DB, timeout=10)
    try:
        db.execute('PRAGMA busy_timeout=10000')
        yield db
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

def initialize():
    with database() as db:
        db.execute('PRAGMA journal_mode=WAL')
        db.execute('CREATE TABLE IF NOT EXISTS prices (symbol TEXT PRIMARY KEY, price REAL, updated REAL)')
        db.execute('CREATE TABLE IF NOT EXISTS candles (symbol TEXT, minute INTEGER, close REAL, PRIMARY KEY(symbol, minute))')
        db.execute('CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT)')
        db.execute('DELETE FROM prices')
        db.execute('DELETE FROM state')

def status(value):
    with database() as db:
        db.execute('INSERT OR REPLACE INTO state VALUES (?, ?)', ('status', value))
        if value != 'CONNECTED':
            db.execute('DELETE FROM prices')

def closes(db, symbol, minute):
    rows = db.execute('SELECT minute, close FROM candles WHERE symbol=? AND minute<? ORDER BY minute DESC LIMIT 150', (symbol, minute)).fetchall()
    result = []
    expected = minute - 1
    for stamp, price in rows:
        if stamp != expected:
            break
        result.append(price)
        expected -= 1
    return result[::-1]

def load_history(symbol):
    try:
        r = requests.get('https://otcharts.com/v1/candles', headers=HEADERS, params={'venue': 'otc', 'symbol': symbol, 'tf': 60, 'limit': 150}, timeout=(10, 20))
        r.raise_for_status()
        current = int(time.time() // 60)
        rows = []
        for c in r.json()['candles']:
            stamp = int(c['time']) - 7200
            price = float(c['close'])
            if stamp % 60 == 0 and current - 160 <= stamp // 60 < current and c.get('closed') is not False and math.isfinite(price) and price > 0:
                rows.append((symbol, stamp // 60, price))
        with database() as db:
            db.executemany('INSERT OR REPLACE INTO candles VALUES (?, ?, ?)', rows)
            db.execute('INSERT OR REPLACE INTO state VALUES (?, ?)', ('history_' + symbol, 'OK'))
    except Exception as e:
        with database() as db:
            db.execute('INSERT OR REPLACE INTO state VALUES (?, ?)', ('history_' + symbol, type(e).__name__))

def request_history(symbol):
    with lock:
        now = time.time()
        if now - attempts.get(symbol, 0) < 300:
            return
        attempts[symbol] = now
    threading.Thread(target=load_history, args=(symbol,), daemon=True).start()

def process_event(event, payload):
    try:
        data = json.loads(payload)
        if not isinstance(data, dict):
            return
        if event == 'connected':
            status('CONNECTED')
        raw = str(data['symbol']).upper()
        for char in ['/', '-', '_', ' ']:
            raw = raw.replace(char, '')
        if raw.endswith('OTC'):
            raw = raw[:-3]
        symbol = raw + '_otc'
        price = float(data['price'])
        if symbol not in SYMBOLS or not math.isfinite(price) or price <= 0:
            return
    except (ValueError, KeyError, TypeError):
        return
    now = time.time()
    minute = int(now // 60)
    need_history = False
    with database() as db:
        previous = db.execute('SELECT price, updated FROM prices WHERE symbol=?', (symbol,)).fetchone()
        if previous and int(previous[1] // 60) == minute - 1 and minute * 60 - previous[1] <= 10:
            db.execute('INSERT OR IGNORE INTO candles VALUES (?, ?, ?)', (symbol, minute - 1, previous[0]))
        db.execute('INSERT OR REPLACE INTO prices VALUES (?, ?, ?)', (symbol, price, now))
        db.execute('INSERT OR REPLACE INTO state VALUES (?, ?)', ('status', 'CONNECTED'))
        if not previous or int(previous[1] // 60) != minute:
            db.execute('DELETE FROM candles WHERE symbol=? AND minute<?', (symbol, minute - 160))
            need_history = len(closes(db, symbol, minute)) < 60
    if need_history:
        request_history(symbol)

def stream_market():
    delay = 15
    while True:
        try:
            status('CONNECTING')
            with requests.get('https://otcharts.com/v1/stream', headers={**HEADERS, 'Accept': 'text/event-stream', 'Accept-Encoding': 'identity'}, params={'venue': 'otc', 'symbol': ','.join(SYMBOLS)}, stream=True, timeout=(15, 90)) as response:
                if response.status_code in (401, 403):
                    status('AUTH_ERROR')
                    return
                if response.status_code == 429:
                    status('RATE_LIMITED')
                    try:
                        wait = max(120, int(response.headers.get('Retry-After', '120')))
                    except ValueError:
                        wait = 300
                    response.close()
                    time.sleep(wait)
                    continue
                response.raise_for_status()
                event = ''
                lines = []
                for raw in response.iter_lines(chunk_size=1):
                    line = raw.decode('utf-8', errors='replace').rstrip('\r')
                    if line.startswith('event:'):
                        event = line[6:].strip()
                    elif line.startswith('data:'):
                        lines.append(line[5:].strip())
                        if sum(map(len, lines)) > 1048576:
                            raise ValueError('SSE buffer limit')
                    elif line == '':
                        if lines:
                            process_event(event, '\n'.join(lines))
                            delay = 15
                        event = ''
                        lines = []
                raise ConnectionError('Stream closed')
        except Exception as e:
            print('Stream error:', type(e).__name__, flush=True)
            status('RECONNECTING')
            time.sleep(delay)
            delay = min(delay * 2, 300)

@app.route('/')
def trading_interface():
    return send_from_directory(app.root_path, 'index.html', max_age=0)

@app.route('/api/prices')
def market_prices():
    now = time.time()
    with database() as db:
        db.execute('BEGIN')
        rows = db.execute('SELECT symbol, price, updated FROM prices').fetchall()
        state = dict(db.execute('SELECT key, value FROM state').fetchall())
        candles = {s: closes(db, s, int(now // 60)) for s in SYMBOLS}
    prices = {s: {'price': p, 'received_at': t} for s, p, t in rows if 0 <= now - t < 15}
    current = state.get('status', 'CONNECTING')
    if current == 'CONNECTED' and not prices:
        current = 'WAITING_FOR_TICKS'
    return jsonify({'bot': 'HJ GPT Trading', 'version': 'FAST-SCAN-4', 'mode': 'DEMO', 'status': current, 'prices': prices, 'candles': candles, 'history_status': {s: state.get('history_' + s, 'PENDING') for s in SYMBOLS}}), 200, {'Cache-Control': 'no-store'}

initialize()
threading.Thread(target=stream_market, daemon=True).start()
