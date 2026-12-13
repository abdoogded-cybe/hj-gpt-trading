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
# V6 experimental analysis engine
V6_FRAMES = {15: (5, 15), 60: (15, 30), 180: (30, 60), 300: (60, 120)}

def v6_bars(records, tf, now):
    groups = {}
    for tick in records:
        t, p = tick['time'], tick['price']
        if not math.isfinite(t) or not math.isfinite(p) or p <= 0:
            continue
        start = int(t // tf) * tf
        if start + tf <= now:
            groups.setdefault(start, []).append((t, p))
    result = []
    start = int(now // tf) * tf - tf
    for _ in range(60):
        g = groups.get(start, [])
        if len(g) < 2 or g[0][0] - start > 2 or start + tf - g[-1][0] > 2 or any(b[0]-a[0] > 2 for a,b in zip(g,g[1:])):
            break
        p = [x[1] for x in g]
        result.append((p[0], max(p), min(p), p[-1]))
        start -= tf
    return result[::-1]

def v6_ema(values, n):
    x = values[0]
    for p in values[1:]:
        x += 2/(n+1)*(p-x)
    return x

def v6_votes(bars):
    c = [b[3] for b in bars]
    def sign(x): return int(x > 0) - int(x < 0)
    trend = sign(v6_ema(c, 5)-v6_ema(c, 12))
    momentum = sign(c[-1]-c[-4])
    o,h,l,p = bars[-1]
    action = sign(p-o) if h>l and abs(p-o)/(h-l)>=0.6 else 0
    breakout = 1 if p>max(b[1] for b in bars[-6:-1]) else -1 if p<min(b[2] for b in bars[-6:-1]) else 0
    return {'trend':trend,'momentum':momentum,'price_action':action,'breakout':breakout}

def v6_analyze(records, duration, now):
    frames = V6_FRAMES[duration]
    bars = [v6_bars(records, tf, now) for tf in frames]
    base = {'duration':duration,'frames':frames,'counts':[len(b) for b in bars], 'direction':'WAIT','elite_candidate':False,'mode':'DEMO'}
    if not records or not 0 <= now-records[-1]['time'] <= 2 or min(map(len,bars))<15:
        return {**base,'reason':'Insufficient fresh, contiguous candles'}
    a,b = map(v6_votes,bars)
    votes = list(a.values())+list(b.values())
    buy,sell = votes.count(1),votes.count(-1)
    direction = 'BUY' if buy>=6 and sell==0 else 'SELL' if sell>=6 and buy==0 else 'WAIT'
    # Agreement is a rule score, not a probability.
    return {**base,'direction':direction,'buy':buy,'sell':sell,'score':round(100*max(buy,sell)/8), 'votes':{str(frames[0]):a,str(frames[1]):b},'elite_candidate':direction!='WAIT' and max(buy,sell)==8,'reason':'Experimental rule agreement'}

@app.route('/api/v6/scan/<symbol>/<int:duration>')
def v6_scan(symbol, duration):
    if symbol not in SYMBOLS or duration not in V6_FRAMES:
        return jsonify({'error':'Unsupported symbol or duration'}),400
    ensure_started()
    with lock:
        records = list(tick_history[symbol])
        connected_now = state == 'CONNECTED'
    if not connected_now:
        return jsonify({'direction':'WAIT','elite_candidate':False,'reason':'Disconnected','mode':'DEMO'})
    return jsonify(v6_analyze(records,duration,time.time())),200,{'Cache-Control':'no-store'}
# V6 demo tracking and automatic elite monitoring
import uuid
from flask import request

v6_lock = threading.Lock()
v6_active = {}
v6_history = deque(maxlen=500)
v6_last = {}
v6_worker_started = False

def v6_settle(t, records, now):
    if now < t['deadline']:
        return None
    before = next((x for x in reversed(records) if x['time'] <= t['deadline']), None)
    after = next((x for x in records if x['time'] >= t['deadline']), None)
    if before and after and t['deadline']-before['time'] <= 1.5 and after['time']-t['deadline'] <= 1.5:
        p = before['price']
        outcome = 'TIE' if p == t['entry'] else 'CORRECT' if (p > t['entry']) == (t['direction'] == 'BUY') else 'INCORRECT'
        return {'result': outcome, 'exit': p, 'exit_time': before['time']}
    if now > t['deadline'] + 2:
        return {'result':'INVALID','exit':None,'exit_time':None}
    return None

def v6_record(symbol, duration, result, tick, kind, now):
    if result.get('direction') not in ('BUY','SELL') or not tick or not 0 <= now-tick['time'] <= 1:
        return None
    key = (symbol, duration, kind)
    with v6_lock:
        if now-v6_last.get(key, 0) < (duration if kind == 'ELITE' else 5) or len(v6_active) >= 100:
            return None
        t = {'id':uuid.uuid4().hex,'asset':symbol,'duration':duration,'direction':result['direction'],'kind':kind,'entry':tick['price'],'entry_time':tick['time'],'deadline':now+duration,'started':now,'score':result.get('score')}
        v6_active[t['id']] = t
        v6_last[key] = now
        return dict(t)

def v6_tracking_loop():
    last_scan = 0
    while True:
        try:
            with lock:
                snapshots = {s:list(tick_history[s]) for s in SYMBOLS}
                live = state == 'CONNECTED'
            now = time.time()
            with v6_lock:
                for key,t in list(v6_active.items()):
                    result = v6_settle(t,snapshots[t['asset']],now)
                    if result is not None:
                        v6_history.appendleft({**t,**result})
                        del v6_active[key]
            if live and now-last_scan >= 5:
                last_scan = now
                for symbol,records in snapshots.items():
                    if not records: continue
                    result = v6_analyze(records,15,now)
                    if result.get('elite_candidate'):
                        v6_record(symbol,15,result,records[-1],'ELITE',time.time())
        except Exception as e:
            print('V6 tracker:',type(e).__name__,flush=True)
        time.sleep(0.5)

def v6_start_tracker():
    global v6_worker_started
    ensure_started()
    with v6_lock:
        if not v6_worker_started:
            v6_worker_started = True
            threading.Thread(target=v6_tracking_loop,daemon=True).start()

@app.route('/api/v6/demo/<symbol>/<int:duration>',methods=['POST'])
def v6_demo_scan(symbol,duration):
    if symbol not in SYMBOLS or duration not in V6_FRAMES:
        return jsonify({'error':'Unsupported symbol or duration'}),400
    v6_start_tracker()
    with lock:
        records = list(tick_history[symbol])
        live = state == 'CONNECTED'
    now = time.time()
    result = v6_analyze(records,duration,now) if live else {'direction':'WAIT','reason':'Disconnected','mode':'DEMO'}
    result['recorded'] = v6_record(symbol,duration,result,records[-1] if records else None,'MANUAL',now)
    return jsonify(result)

@app.route('/api/v6/tracker')
def v6_tracker():
    v6_start_tracker()
    with v6_lock:
        active = list(v6_active.values())
        history = list(v6_history)
    stats = {}
    for kind in ('MANUAL','ELITE'):
        counts = {r:sum(t['kind']==kind and t['result']==r for t in history) for r in ('CORRECT','INCORRECT','TIE','INVALID')}
        n = counts['CORRECT']+counts['INCORRECT']
        counts['accuracy'] = round(100*counts['CORRECT']/n,1) if n else None
        stats[kind] = counts
    return jsonify({'mode':'DEMO','elite_duration':15,'active':active,'history':history,'stats':stats,'server_time':time.time()}),200,{'Cache-Control':'no-store'}
