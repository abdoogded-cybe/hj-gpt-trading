import os
import json
import time
import math
import threading
import requests
from flask import Flask, jsonify, send_from_directory

app = Flask(__name__)
API_KEY = os.environ.get('OTCHARTS_API_KEY', '').strip()
SYMBOLS = ['EURUSD_otc','GBPUSD_otc','USDJPY_otc','AUDUSD_otc','USDCAD_otc']
HEADERS = {'Authorization': 'Bearer ' + API_KEY}
lock = threading.Lock()
start_lock = threading.Lock()
started = False
prices = {}
bars = {s: {} for s in SYMBOLS}
history_status = {s: 'PENDING' for s in SYMBOLS}
attempts = {}
state = 'CONNECTING'

def status(value):
    global state
    with lock:
        state = value
        if value != 'CONNECTED':
            prices.clear()

def closes(symbol, minute):
    result = []
    for t in range(minute-1, minute-151, -1):
        if t not in bars[symbol]:
            break
        result.append(bars[symbol][t])
    return result[::-1]

def load_history(symbol):
    try:
        r = requests.get('https://otcharts.com/v1/candles', headers=HEADERS,
            params={'venue':'otc','symbol':symbol,'tf':60,'limit':150}, timeout=(10,20))
        r.raise_for_status()
        current = int(time.time()//60)
        rows = {}
        for c in r.json()['candles']:
            stamp = int(c['time'])-7200
            price = float(c['close'])
            if stamp%60 == 0 and current-160 <= stamp//60 < current and math.isfinite(price) and price>0 and c.get('closed') is not False:
                rows[stamp//60] = price
        with lock:
            bars[symbol].update(rows)
            history_status[symbol] = 'OK' if len(closes(symbol,current))>=60 else 'INSUFFICIENT_HISTORY'
    except Exception as e:
        code = getattr(getattr(e,'response',None),'status_code',None)
        with lock:
            history_status[symbol] = 'HTTP '+str(code) if code else type(e).__name__
            if code == 429:
                attempts[symbol] = time.time()+600

def history_worker():
    while True:
        for symbol in SYMBOLS:
            now = time.time()
            with lock:
                current = int(now//60)
                needed = len(closes(symbol,current))<60 and now-attempts.get(symbol,0)>=300
                if needed:
                    attempts[symbol] = now
                    history_status[symbol] = 'LOADING'
            if needed:
                load_history(symbol)
        time.sleep(5)

def process_event(event,payload):
    try:
        data = json.loads(payload)
        if not isinstance(data,dict): return
        raw = str(data['symbol']).upper()
        for char in ['/', '-', '_', ' ']: raw = raw.replace(char,'')
        if raw.endswith('OTC'): raw = raw[:-3]
        symbol = raw+'_otc'
        price = float(data['price'])
        if symbol not in SYMBOLS or not math.isfinite(price) or price<=0: return
    except (ValueError,KeyError,TypeError): return
    global state
    now = time.time()
    minute = int(now//60)
    with lock:
        previous = prices.get(symbol)
        if previous and int(previous['received_at']//60)==minute-1 and minute*60-previous['received_at']<=10:
            bars[symbol].setdefault(minute-1,previous['price'])
        prices[symbol] = {'price':price,'received_at':now}
        state = 'CONNECTED'
        for t in list(bars[symbol]):
            if t<minute-160: del bars[symbol][t]

def stream_market():
    delay = 15
    while True:
        try:
            status('CONNECTING')
            with requests.get('https://otcharts.com/v1/stream',headers={**HEADERS,'Accept':'text/event-stream','Accept-Encoding':'identity'},params={'venue':'otc','symbol':','.join(SYMBOLS)},stream=True,timeout=(15,90)) as response:
                if response.status_code in (401,403):
                    status('AUTH_ERROR'); return
                if response.status_code==429:
                    status('RATE_LIMITED')
                    try: wait=max(120,int(response.headers.get('Retry-After','120')))
                    except ValueError: wait=300
                    response.close(); time.sleep(wait); continue
                response.raise_for_status()
                event=''; lines=[]; size=0
                for raw in response.iter_lines(chunk_size=1):
                    line=raw.decode('utf-8',errors='replace').rstrip('\r')
                    if line.startswith('event:'): event=line[6:].strip()
                    elif line.startswith('data:'):
                        value=line[5:].strip(); size+=len(value)
                        if size>1048576: raise ValueError('SSE buffer limit')
                        lines.append(value)
                    elif line=='':
                        if lines: process_event(event,'\n'.join(lines)); delay=15
                        event=''; lines=[]; size=0
                raise ConnectionError('Stream closed')
        except Exception as e:
            print('Stream error:',type(e).__name__,flush=True)
            status('RECONNECTING'); time.sleep(delay); delay=min(delay*2,300)

def ensure_started():
    global started
    with start_lock:
        if started: return
        started=True
        if not API_KEY:
            status('AUTH_ERROR'); return
        threading.Thread(target=stream_market,daemon=True).start()
        threading.Thread(target=history_worker,daemon=True).start()

@app.route('/')
def trading_interface():
    ensure_started()
    return send_from_directory(app.root_path,'index.html',max_age=0)

@app.route('/api/prices')
def market_prices():
    ensure_started()
    now=time.time()
    with lock:
        live={s:dict(x) for s,x in prices.items() if 0<=now-x['received_at']<15}
        candles={s:closes(s,int(now//60)) for s in SYMBOLS}
        current=state
        histories=dict(history_status)
    if current=='CONNECTED' and not live: current='WAITING_FOR_TICKS'
    return jsonify({'bot':'HJ GPT Trading','version':'FAST-SCAN-4','mode':'DEMO','status':current,'prices':live,'candles':candles,'history_status':histories}),200,{'Cache-Control':'no-store'}
@app.route('/api/diagnostics')
def diagnostics():
    now = time.time()
    with lock:
        result = {}
        for symbol in SYMBOLS:
            tick = prices.get(symbol)
            age = round(now - tick['received_at'], 3) if tick else None

            result[symbol] = {
                'price': tick['price'] if tick else None,
                'data_age_seconds': age,
                'fresh': age is not None and 0 <= age < 3,
                'historical_candles': len(
                    closes(symbol, int(now // 60))
                )
            }

    return jsonify({
        'provider': 'OTCharts',
        'server_time': now,
        'symbols': result
    })
from collections import deque

tick_history = {
    symbol: deque(maxlen=20000)
    for symbol in SYMBOLS
}

original_process_event = process_event

def process_event(event, payload):
    original_process_event(event, payload)

    with lock:
        for symbol, tick in prices.items():
            stamp = tick['received_at']
            records = tick_history[symbol]

            if not records or stamp > records[-1]['time']:
                records.append({
                    'time': stamp,
                    'price': tick['price']
                })

@app.route('/api/ticks')
def get_ticks():
    ensure_started()

    with lock:
        result = {
            symbol: {
                'count': len(records),
                'latest': list(records)[-10:]
            }
            for symbol, records in tick_history.items()
        }

    return jsonify(result)
def build_short_candles(records, tf):
    candles = {}
    now = time.time()

    for tick in records:
        stamp = int(tick['time'] // tf) * tf
        price = tick['price']

        if stamp not in candles:
            candles[stamp] = {
                'time': stamp,
                'open': price,
                'high': price,
                'low': price,
                'close': price,
                'ticks': 1
            }
        else:
            c = candles[stamp]
            c['high'] = max(c['high'], price)
            c['low'] = min(c['low'], price)
            c['close'] = price
            c['ticks'] += 1

    return [
        c for stamp, c in sorted(candles.items())
        if stamp + tf <= now
        and c['ticks'] >= 2
    ][-150:]


@app.route('/api/short-candles')
def short_candles():
    ensure_started()

    with lock:
        snapshots = {
            s: list(tick_history[s])
            for s in SYMBOLS
        }

    result = {}

    for symbol, records in snapshots.items():
        result[symbol] = {}

        for tf in (5, 15, 30, 60):
            candles = build_short_candles(records, tf)

            result[symbol][str(tf)] = {
                'count': len(candles),
                'candles': candles
            }

    return jsonify(result)
