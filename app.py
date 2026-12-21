import os, time, math, json, threading, uuid
from collections import deque
import requests
from flask import Flask, jsonify, send_from_directory, request
from visitor_stats import record_visit
app=Flask(__name__)
KEY=os.environ.get('OTCHARTS_API_KEY','').strip()
HEADERS={'Authorization':'Bearer '+KEY}
SYMBOLS=['EURUSD_otc','GBPUSD_otc','USDJPY_otc','AUDUSD_otc','USDCAD_otc']
FRAMES={15:(5,15),30:(15,30),60:(15,60),120:(60,120),180:(60,180),300:(60,300)}
TFS=(5,15,30,60,120,180,300)
# Middle demo uses 15s closed bars and 60s context for 15s expiry.
# Expiry is independent of the analysis timeframe. Elite is unchanged.
MIDDLE_FRAMES={**FRAMES,15:(15,60)}
lock=threading.RLock(); started=False; state='CONNECTING'
prices={}; ticks={s:deque(maxlen=20000) for s in SYMBOLS}
cache={s:{f:{} for f in TFS} for s in SYMBOLS}
alerts=deque(maxlen=100); history=deque(maxlen=500); last={}; stats={'CORRECT':0,'INCORRECT':0,'TIE':0,'INVALID':0}
status={s:'PENDING' for s in SYMBOLS}
frame_status={s:{f:'PENDING' for f in (5,15,30,60)} for s in SYMBOLS}
HISTORY_FRAMES=(5,15,30,60)
HISTORY_REFRESH=max(900,int(os.getenv('HJ_HISTORY_REFRESH_SECONDS','900')))
HISTORY_LIMIT=50
HISTORY_DAILY_UNITS=7200
HISTORY_BUDGET_STORE=os.getenv('HJ_HISTORY_BUDGET_STORE','history_budget.json')

def reserve_history():
    # Conservative accounting: reserve the requested candle count even on failure.
    day=time.strftime('%Y-%m-%d',time.gmtime())
    with lock:
        try:
            with open(HISTORY_BUDGET_STORE) as inp: record=json.load(inp)
            if record.get('day')==day: used=int(record['used'])
            else: used=0
            if used<0: return False
        except FileNotFoundError: used=0
        except (OSError,ValueError,TypeError,KeyError,AttributeError): return False
        if used+HISTORY_LIMIT>HISTORY_DAILY_UNITS: return False
        try:
            with open(HISTORY_BUDGET_STORE+'.tmp','w') as out:
                json.dump({'day':day,'used':used+HISTORY_LIMIT},out)
                out.flush(); os.fsync(out.fileno())
            os.replace(HISTORY_BUDGET_STORE+'.tmp',HISTORY_BUDGET_STORE)
        except OSError: return False
        return True
HISTORY_STORE=os.getenv('HJ_CANDLE_STORE','candle_cache.json')
history_pause_until=0
active={}
elite_stats={k:0 for k in stats}
elite_pattern_stats={k:0 for k in stats}
elite_independent_stats={k:0 for k in stats}
elite_pending=None
elite_scan_meta={}
auto_stats={k:0 for k in stats}
pattern_stats={k:0 for k in stats}
pattern_breakdown={}
voting_samples={}
strategy_trials={}
strategy_demo_stats={}
voting_pending={}
used_candles=set()
pattern_signals={}
pattern_scan_meta={}
pattern_context_stats={k:0 for k in stats}
pattern_trials={}
pattern_pending={}
STORE=os.getenv('HJ_DEMO_STORE','demo_history.json')
def persist():
    try:
        with open(STORE+'.tmp','w') as f:
            json.dump({'history':list(history),'active':active,'stats':stats,'elite_stats':elite_stats,'elite_pattern_stats':elite_pattern_stats,'elite_independent_stats':elite_independent_stats,'auto_stats':auto_stats,'pattern_stats':pattern_stats,'pattern_breakdown':pattern_breakdown,'pattern_context_stats':pattern_context_stats,'pattern_trials':pattern_trials,'pattern_pending':pattern_pending,'voting_samples':voting_samples,'strategy_trials':strategy_trials,'strategy_demo_stats':strategy_demo_stats,'voting_pending':voting_pending,'used_candles':sorted(used_candles)},f)
            f.flush(); os.fsync(f.fileno())
        os.replace(STORE+'.tmp',STORE)
    except OSError as e: print('history storage:',str(e),flush=True)
def load_demo_store():
    # A deployment checkpoint is used only if the existing store is absent.
    try:
        with open(STORE) as f:return json.load(f)
    except FileNotFoundError:
        raw=os.environ.get('HJ_DEMO_CHECKPOINT','')
        if not raw:return {}
        import base64,zlib
        saved=json.loads(zlib.decompress(base64.b64decode(raw)))
        if not isinstance(saved,dict):raise ValueError('Invalid demo checkpoint')
        return saved

saved={}
try:
    saved=load_demo_store()
    history.extend(saved.get('history',[])); active.update(saved.get('active',{})); stats.update(saved.get('stats',{})); elite_stats.update(saved.get('elite_stats',{})); auto_stats.update(saved.get('auto_stats',{})); pattern_stats.update(saved.get('pattern_stats',{})); pattern_breakdown.update(saved.get('pattern_breakdown',{})); used_candles.update(saved.get('used_candles',[]))
    elite_pattern_stats.update(saved.get('elite_pattern_stats',{}))
    elite_independent_stats.update(saved.get('elite_independent_stats',{}))
    pattern_context_stats.update(saved.get('pattern_context_stats',{})); pattern_trials.update(saved.get('pattern_trials',{})); pattern_pending.update(saved.get('pattern_pending',{}))
    voting_samples.update(saved.get('voting_samples',{})); strategy_trials.update(saved.get('strategy_trials',{})); strategy_demo_stats.update(saved.get('strategy_demo_stats',{})); voting_pending.update(saved.get('voting_pending',{}))
except (OSError,ValueError,TypeError): pass

# Historical attribution cannot distinguish solo from combined signals.
# Preserve existing totals under an explicit legacy label.
pattern_breakdown={ (k if k.startswith(('SOLO: ','COMBO: ','LEGACY: ')) else 'LEGACY: '+k):v for k,v in pattern_breakdown.items() }
if not os.path.exists(STORE) and os.environ.get('HJ_DEMO_CHECKPOINT') and saved:
    persist()

def settle(pattern_only=False,elite_only=False):
    with lock:
        now=time.time()
        for ident,a in list(active.items()):
            if pattern_only and a['kind']!='PATTERN':continue
            if elite_only and a['kind']!='ELITE':continue
            if now<a['deadline']: continue
            window=2 if a['kind'] in ('AUTO','MANUAL') else 5
            tick=next((x for x in ticks[a['asset']] if a['deadline']<=x['time']<=a['deadline']+window),None)
            if tick is None and now<a['deadline']+10: continue
            p=tick['price'] if tick else None
            result='INVALID' if p is None else 'TIE' if p==a['entry'] else 'CORRECT' if (p>a['entry'])==(a['direction']=='BUY') else 'INCORRECT'
            a.update(result=result,exit=p,closed_at=tick['time'] if tick else now); history.appendleft(a); (elite_stats if a['kind']=='ELITE' else auto_stats if a['kind']=='AUTO' else pattern_stats if a['kind']=='PATTERN' else stats)[result]+=1; del active[ident]
            if a['kind']=='ELITE' and a.get('analysis',{}).get('elite_engine')=='PATTERN_DELAY_2S':
                elite_pattern_stats[result]+=1
            if a['kind']=='ELITE' and a.get('analysis',{}).get('elite_engine')==ELITE_ENGINE:
                elite_independent_stats[result]+=1
            if a['kind']=='AUTO':
                phase=a.get('analysis',{}).get('test_phase','LEGACY_DEMO')
                row=strategy_demo_stats.setdefault(phase,{k:0 for k in stats}); row[result]+=1
            if a['kind']=='PATTERN':
                names=sorted(set(a.get('analysis',{}).get('patterns') or [a.get('analysis',{}).get('pattern','UNKNOWN')]))
                group='SOLO' if len(names)==1 else 'COMBO'
                version=a.get('analysis',{}).get('pattern_engine')
                if version=='CONTEXT': pattern_context_stats[result]+=1
                key=f'{group}: {"CONTEXT · " if version=="CONTEXT" else "SCANNER_15S · " if version==PATTERN_ENGINE else ""}{" + ".join(names)}|{a["asset"]}|{a["duration"]}'
                row=pattern_breakdown.setdefault(key,{k:0 for k in stats}); row[result]+=1
            persist()
        if pattern_only or elite_only:return
        changed=False
        for key,a in list(voting_pending.items()):
            if now<a['deadline']: continue
            tick=next((x for x in ticks[a['asset']] if a['deadline']<=x['time']<=a['deadline']+2),None)
            if tick is None and now<a['deadline']+10: continue
            actual=None if tick is None else 0 if tick['price']==a['entry'] else 1 if tick['price']>a['entry'] else -1
            for name,signal in a['signals'].items():
                if name.startswith('PA1|'):
                    outcome=None if actual is None else 0 if actual==0 else 1 if signal==actual else -1
                    record_trial(strategy_trials.setdefault(name,empty_trial()),outcome)
                    regime=a.get('regime')
                    if regime:
                        record_trial(strategy_trials.setdefault(name+'|'+regime,empty_trial()),outcome)
                elif actual in (-1,1):
                    series=voting_samples.setdefault(name,[])
                    series.append(int(signal==actual))
                    del series[:-120]
            del voting_pending[key]; changed=True
        for key,a in list(pattern_pending.items()):
            if now<a['deadline']: continue
            tick=next((x for x in ticks[a['asset']] if a['deadline']<=x['time']<=a['deadline']+5),None)
            if tick is None and now<a['deadline']+10: continue
            actual=None if tick is None else 0 if tick['price']==a['entry'] else 1 if tick['price']>a['entry'] else -1
            outcome=None if actual is None else 0 if actual==0 else int(actual==a['signal'])*2-1
            for name in a['keys']:
                record_trial(pattern_trials.setdefault(name,empty_trial()),outcome)
            del pattern_pending[key]; changed=True
        if changed: persist()


last_source={}
def fresh_tick(tick,now,limit=2):
    return bool(tick and 0<=now-tick['received_at']<=limit and -1<=now-tick['source_time']<=limit)

def ingest(s,p,t,received):
    with lock:
        if not math.isfinite(t) or t>received+1 or received-t>5: return False
        previous=last_source.get(s)
        if previous and (t<previous[0] or (t==previous[0] and p==previous[1])): return False
        last_source[s]=(t,p)
        prices[s]={'price':p,'received_at':received,'source_time':t}; ticks[s].append({'time':t,'price':p,'received_at':received})
        for f in (5,15,30,60):
            k=int(t//f)*f; c=cache[s][f].get(k)
            if c is None: cache[s][f][k]=[p,p,p,p,t,t,1,0]
            else:
                c[1]=max(c[1],p); c[2]=min(c[2],p); c[3]=p
                c[7]=max(c[7],t-c[5]); c[5]=t; c[6]+=1
            for old in list(cache[s][f]):
                if old<k-180*f: del cache[s][f][old]
        return True

def stream():
    global state
    delay=5
    while True:
        try:
            with lock: state='CONNECTING'; prices.clear()
            with requests.get('https://otcharts.com/v1/stream',headers={**HEADERS,'Accept':'text/event-stream','Accept-Encoding':'identity'},params={'venue':'otc','symbol':','.join(SYMBOLS)},stream=True,timeout=(15,90)) as r:
                if r.status_code in (401,403):
                    with lock: state='AUTH_ERROR'
                    return
                if r.status_code==429:
                    with lock: state='RATE_LIMITED'
                    time.sleep(120); continue
                r.raise_for_status(); lines=[]
                for raw in r.iter_lines(chunk_size=1):
                    line=raw.decode('utf-8',errors='replace').rstrip('\r')
                    if line.startswith('data:'): lines.append(line[5:].strip())
                    elif not line and lines:
                        try:
                            d=json.loads('\n'.join(lines)); s=str(d['symbol']).upper()
                            for ch in '/-_ ': s=s.replace(ch,'')
                            if s.endswith('OTC'): s=s[:-3]
                            s+='_otc'; p=float(d['price'])
                            if s in SYMBOLS and math.isfinite(p) and p>0:
                                t=float(d['time'])+int(os.getenv('OTCHARTS_TIME_OFFSET_SECONDS','0'))
                                if ingest(s,p,t,time.time()):
                                    with lock: state='CONNECTED'
                                    delay=5
                        except (ValueError,TypeError,KeyError): pass
                        finally: lines=[]
                    if sum(map(len,lines))>1048576: raise ValueError('SSE buffer')
                raise ConnectionError('stream closed')
        except Exception as e:
            print('stream:',type(e).__name__,flush=True)
            with lock: state='RECONNECTING'; prices.clear()
            time.sleep(delay); delay=min(120,delay*2)

def load(s, frame=60):
    global history_pause_until
    with lock:
        if time.time()<history_pause_until: return
    # V6 used a fixed -7200 offset. Require explicit configuration if provider timestamps need adjustment.
    offset=int(os.getenv('OTCHARTS_TIME_OFFSET_SECONDS','0'))
    now=time.time(); loaded={}
    if not reserve_history():
        with lock:
            frame_status[s][frame]='LOCAL_HISTORY_BUDGET_LIMIT'
            status[s]=' | '.join(str(f)+'s:'+frame_status[s][f] for f in HISTORY_FRAMES)
        return
    try:
        r=requests.get('https://otcharts.com/v1/candles',headers=HEADERS,params={'venue':'otc','symbol':s,'tf':frame,'limit':HISTORY_LIMIT},timeout=(10,20)); r.raise_for_status()
        raw=r.json()['candles']
        rejected={}; raw_times=[]; fields=set()
        def reject(reason):
            rejected[reason]=rejected.get(reason,0)+1
        for c in raw:
            try:
                fields.update(str(x) for x in c.keys())
                t=int(c['time']); raw_times.append(t)
                k=t+offset
                o,h,l,p=[float(c[x]) for x in ('open','high','low','close')]
                if k%frame: reject('alignment')
                elif k<now-180*frame: reject('too_old')
                elif k+frame>now: reject('future_or_open')
                elif c.get('closed') is False: reject('not_closed')
                elif not all(math.isfinite(x) and x>0 for x in (o,h,l,p)): reject('invalid_price')
                elif not l<=min(o,p)<=max(o,p)<=h: reject('ohlc_order')
                else: loaded[k]=[o,h,l,p,k,k+frame,2,0]
            except (ValueError,KeyError,TypeError,AttributeError,OverflowError):
                reject('malformed')
        ts=sorted(set(raw_times))
        steps=sorted(set(y-x for x,y in zip(ts,ts[1:])))
        print('CANDLE_DIAG '+json.dumps(dict(symbol=s,tf=frame,http=r.status_code,raw_count=len(raw),accepted=len(loaded),rejected=rejected,server_epoch=int(now),offset=offset,first=min(ts) if ts else None,last=max(ts) if ts else None,steps=steps[:12],fields=sorted(fields)[:30])),flush=True)
        with lock:
            cache[s][frame].update(loaded)
            frame_status[s][frame]='OK' if loaded else 'NO_VALID_OHLC'
            status[s]=' | '.join(str(f)+'s:'+frame_status[s][f] for f in HISTORY_FRAMES)
    except Exception as e:
        print('CANDLE_DIAG_ERROR',s,frame,type(e).__name__,getattr(getattr(e,'response',None),'status_code',None),flush=True)
        with lock:
            code=getattr(getattr(e,'response',None),'status_code',None)
            frame_status[s][frame]=str(code or type(e).__name__)
            status[s]=' | '.join(str(f)+'s:'+frame_status[s][f] for f in HISTORY_FRAMES)
            if code==429: history_pause_until=max(history_pause_until,time.time()+300)
            elif code in (401,403): history_pause_until=max(history_pause_until,time.time()+300)

def save_candles():
    try:
        now=time.time()
        with lock:
            data={s:{str(f):{str(k):v[:] for k,v in cache[s][f].items() if now-180*f<=k and k+f<=now and v[6]>=2 and v[4]-k<=2 and k+f-v[5]<=2 and v[7]<=2} for f in HISTORY_FRAMES} for s in SYMBOLS}
        with open(HISTORY_STORE+'.tmp','w') as out: json.dump(data,out)
        os.replace(HISTORY_STORE+'.tmp',HISTORY_STORE)
    except OSError as e: print('candle storage:',str(e),flush=True)

def restore_candles():
    try:
        with open(HISTORY_STORE) as inp: data=json.load(inp)
        now=time.time()
        with lock:
            for s in SYMBOLS:
                for f in HISTORY_FRAMES:
                    for key,v in data.get(s,{}).get(str(f),{}).items():
                        k=int(key)
                        if k%f==0 and now-180*f<=k and k+f<=now and len(v)==8 and all(isinstance(x,(int,float)) and math.isfinite(x) for x in v) and 0<v[2]<=min(v[0],v[3])<=max(v[0],v[3])<=v[1] and v[6]>=2 and v[4]-k<=2 and k+f-v[5]<=2 and v[7]<=2:
                            cache[s][f].setdefault(k,v)
    except (OSError,ValueError,TypeError,AttributeError): pass

def valid_bar(c,k,f):
    return c is not None and c[6]>=2 and c[4]-k<=2 and k+f-c[5]<=2 and c[7]<=2

def repair_from_lower(s,f,k):
    direct=cache[s][f].get(k)
    if valid_bar(direct,k,f): return direct
    # Reconstruct only from complete, contiguous, real lower-frame OHLC bars.
    for step in (30,15,5):
        if step>=f or f%step: continue
        parts=[repair_from_lower(s,step,i) for i in range(k,k+f,step)]
        if any(x is None for x in parts): continue
        merged=[parts[0][0],max(x[1] for x in parts),min(x[2] for x in parts),parts[-1][3],parts[0][4],parts[-1][5],sum(x[6] for x in parts),max([x[7] for x in parts]+[b[4]-a[5] for a,b in zip(parts,parts[1:])])]
        if valid_bar(merged,k,f):
            cache[s][f][k]=merged
            return merged
    return None

def closed(s,f,now):
    # Require real, consecutive closed bars; never skip or fabricate a gap.
    step=f if f<=60 else 60
    k=int(now//f)*f-f; out=[]
    for _ in range(60):
        g=[repair_from_lower(s,step,i) for i in range(k,k+f,step)]
        if any(x is None for x in g): break
        out.append((g[0][0],max(x[1] for x in g),min(x[2] for x in g),g[-1][3])); k-=f
    return out[::-1]

def historical():
    restore_candles()
    last_attempt={}
    # First warm up the cache, then repair only missing recent sequences.
    while True:
        for f in (5,15,60,30):
            for s in SYMBOLS:
                now=time.time()
                with lock:
                    paused=now<history_pause_until
                    tick=prices.get(s)
                    ready=len(closed(s,f,now))>=35
                    key=(s,f)
                    due=now-last_attempt.get(key,0)>=max(300,HISTORY_REFRESH//3)
                    connected=state=='CONNECTED' and fresh_tick(tick,now,5)
                    first=key not in last_attempt
                if not paused and not ready and due and (first or connected):
                    last_attempt[key]=now
                    load(s,f)
                    time.sleep(.5)
        save_candles()
        time.sleep(20)

def ema(values,n):
    a=values[0]
    for v in values[1:]: a+=2/(n+1)*(v-a)
    return a

def features(b):
    c=[x[3] for x in b]
    o,h,l,p=b[-1]
    tr=[max(x[1]-x[2],abs(x[1]-b[i-1][3]),abs(x[2]-b[i-1][3])) for i,x in enumerate(b) if i]
    atr=sum(tr[-14:])/14
    changes=[y-x for x,y in zip(c,c[1:])][-14:]
    gain=sum(max(x,0) for x in changes)
    loss=sum(max(-x,0) for x in changes)
    rsi=100*gain/(gain+loss) if gain+loss else 50
    fast,slow=ema(c,9),ema(c,21)
    macd=ema(c,12)-ema(c,26)
    macds=[ema(c[:i],12)-ema(c[:i],26) for i in range(26,len(c)+1)]
    hist=macd-ema(macds,9)
    up=[]; down=[]
    for a,z in zip(b,b[1:]):
        u=z[1]-a[1]; d=a[2]-z[2]
        up.append(u if u>max(d,0) else 0)
        down.append(d if d>max(u,0) else 0)
    dx=[]
    for i in range(14,len(up)+1):
        u=sum(up[i-14:i]); d=sum(down[i-14:i])
        dx.append(100*abs(u-d)/(u+d) if u+d else 0)
    adx=sum(dx[-14:])/14
    mean=sum(c[-20:])/20
    sd=math.sqrt(sum((x-mean)**2 for x in c[-20:])/20)
    prior=b[-11:-1]
    return dict(ema_gap=(fast-slow)/p,macd_hist=hist/p,rsi=rsi,atr_pct=atr/p,adx=adx,roc=(p/c[-5]-1),band_z=(p-mean)/sd if sd else 0,body=(p-o)/(h-l) if h>l else 0,structure=1 if p>max(x[1] for x in prior) else -1 if p<min(x[2] for x in prior) else 0)

def votes(x):
    sign=lambda v:int(v>0)-int(v<0)
    return {'trend':sign(x['ema_gap']), 'momentum':sign(x['macd_hist']), 'rsi':1 if 52<x['rsi']<72 else -1 if 28<x['rsi']<48 else 0, 'roc':sign(x['roc']), 'price_action':sign(x['body']) if abs(x['body'])>=.5 else 0, 'structure':x['structure']}

def experimental_strategies(bs, fs, trend):
    # Closed candles only. Research labels, not probabilities or broker orders.
    short, long = bs
    x, y = list(fs.values())
    prev = features(short[:-1])
    o,h,l,p = short[-1]
    result={'TREND':trend,'REVERSAL':'WAIT','RANGE':'WAIT'}
    if min(x['atr_pct'],y['atr_pct'])<=0:
        return result
    # Reversal: prior excursion and re-entry with improving momentum.
    if max(x['adx'],y['adx'])<30:
        if prev['band_z']<=-2 and prev['rsi']<=35 and x['band_z']>-2 and x['rsi']>prev['rsi'] and x['macd_hist']>prev['macd_hist'] and x['body']>=0.35 and y['band_z']<0:
            result['REVERSAL']='BUY'
        elif prev['band_z']>=2 and prev['rsi']>=65 and x['band_z']<2 and x['rsi']<prev['rsi'] and x['macd_hist']<prev['macd_hist'] and x['body']<=-0.35 and y['band_z']>0:
            result['REVERSAL']='SELL'
    # Range: rejection of recent boundary in weak-trend conditions.
    lo=min(b[2] for b in short[-21:-1]); hi=max(b[1] for b in short[-21:-1])
    width=hi-lo
    if max(x['adx'],y['adx'])<20 and width>0 and width>=3*x['atr_pct']*p:
        pos=(p-lo)/width
        if l<=lo+0.15*width and 0<=pos<=0.35 and p>o and x['rsi']>prev['rsi'] and y['band_z']<=0:
            result['RANGE']='BUY'
        elif h>=hi-0.15*width and 0.65<=pos<=1 and p<o and x['rsi']<prev['rsi'] and y['band_z']>=0:
            result['RANGE']='SELL'
    return result

ELITE_SYMBOL='AUDUSD_otc'
elite_scans={}
def elite_second_scanner(short,long,tick,direction):
    # Independent candle geometry and price-location check (not another EMA/MACD/RSI vote).
    o,h,l,c=short[-1]
    span=h-l
    atr=sum(max(z[1]-z[2],abs(z[1]-p[3]),abs(z[2]-p[3])) for p,z in zip(short[-15:-1],short[-14:]))/14
    if atr<=0 or span<=0:return False,'No usable price range'
    sign=1 if direction=='BUY' else -1
    if sign*(c-o)<=0 or abs(c-o)<.15*atr:return False,'No directional closed candle'
    if span>2.2*atr:return False,'Overextended candle'
    drift=sign*(tick['price']-c)
    if drift<-.25*atr or drift>.4*atr:return False,'Price moved away from confirmation'
    prior=long[-10:-1]
    ceiling=max(z[1] for z in prior)
    floor=min(z[2] for z in prior)
    # Avoid chasing a large overshoot of the previous price range.
    if direction=='BUY' and tick['price']>ceiling+1.25*atr or direction=='SELL' and tick['price']<floor-1.25*atr:
        return False,'Price beyond recent range'
    return True,'Closed candle and price location confirmed'

def analyze(s,d,now):
    frames=FRAMES[d]
    result=dict(duration=d,frames=frames,counts=[],required_candles=35,direction='WAIT',elite_candidate=False,mode='DEMO',strategy='ELITE_3_SCAN',scanner1='WAIT',scanner2='WAIT',scanner2_reason='Awaiting first scanner',votes={},buy=0,sell=0,score=0,selected_strategies=[])
    if s!=ELITE_SYMBOL:return dict(result,reason='Elite monitors AUD/USD OTC only')
    with lock:
        now=time.time()  # capture wall time under the same lock as prices/candles
        bs=[closed(s,f,now) for f in frames]; tick=prices.get(s); live=state=='CONNECTED'
    result['counts']=[len(b) for b in bs]
    if not live or not fresh_tick(tick,now):return dict(result,reason='Waiting for fresh source price')
    if min(map(len,bs))<35:return dict(result,reason='Waiting for 35 contiguous closed candles per frame')
    fs={str(f):features(b) for f,b in zip(frames,bs)}
    x=fs[str(frames[0])]
    v={'EMA':1 if x['ema_gap']>0 else -1 if x['ema_gap']<0 else 0,'MACD':1 if x['macd_hist']>0 else -1 if x['macd_hist']<0 else 0,'RSI':1 if 52<x['rsi']<72 else -1 if 28<x['rsi']<48 else 0}
    buy=list(v.values()).count(1); sell=list(v.values()).count(-1)
    first='BUY' if buy==3 else 'SELL' if sell==3 else 'WAIT'
    result.update(votes=v,features=fs,buy=buy,sell=sell,score=round(100*max(buy,sell)/3),scanner1=first)
    if first=='WAIT':return dict(result,reason='No unanimous three-of-three agreement')
    ok,reason=elite_second_scanner(bs[0],bs[1],tick,first)
    result.update(scanner2=first if ok else 'WAIT',scanner2_reason=reason)
    if not ok:return dict(result,reason='Scanner 2: '+reason)
    return dict(result,direction=first,elite_candidate=True,selected_strategies=['ELITE_3_SCAN'],strategies={'ELITE_3_SCAN':first},reason='3/3 indicator agreement + independent scanner; demo only')

def analyze_indicators(s,d,now):
    # Middle only: regime-adaptive four-tool demo, closed candles.
    frames=MIDDLE_FRAMES[d]
    with lock:
        now=time.time()  # capture wall time under the same lock as prices/candles
        bars={str(f):closed(s,f,now) for f in frames}
        tick=prices.get(s); live=state=='CONNECTED'
    counts=[len(bars[str(f)]) for f in frames]
    r=dict(duration=d,frames=frames,counts=counts,required_candles=35,direction='WAIT',elite_candidate=False,mode='DEMO',strategy='ADAPTIVE3_DEMO',selected_strategies=[],buy=0,sell=0,score=0,votes={},features={},tools=[],regime='LOADING')
    if not live or not fresh_tick(tick,now): return dict(r,reason='Waiting for fresh source price')
    if min(counts)<35: return dict(r,reason='Waiting for 35 consecutive closed candles per frame')
    def sign(v): return int(v>0)-int(v<0)
    def assess(b):
        x=features(b); prev=features(b[:-1]); c=[z[3] for z in b]
        o,h,l,p=b[-1]; span=h-l
        lo=min(z[2] for z in b[-21:-1]); hi=max(z[1] for z in b[-21:-1])
        width=hi-lo
        pos=(p-lo)/width if width>0 else .5
        wick=((min(o,p)-l)-(h-max(o,p)))/span if span>0 else 0
        pressure=sum((z[3]-z[0])/(z[1]-z[2]) if z[1]>z[2] else 0 for z in b[-5:])/5
        stlo=min(z[2] for z in b[-14:]); sthi=max(z[1] for z in b[-14:])
        st=100*(p-stlo)/(sthi-stlo) if sthi>stlo else 50
        typical=[sum(z[1:4])/3 for z in b[-20:]]; mean=sum(typical)/20
        dev=sum(abs(v-mean) for v in typical)/20
        cci=(typical[-1]-mean)/(.015*dev) if dev else 0
        return x, {
            'EMA':(sign(x['ema_gap']),x['ema_gap']*100),
            'MACD':(sign(x['macd_hist']),x['macd_hist']*100),
            'ROC':(sign(x['roc']),x['roc']*100),
            'RSI':(1 if x['rsi']<40 and x['rsi']>prev['rsi'] else -1 if x['rsi']>60 and x['rsi']<prev['rsi'] else 0,x['rsi']),
            'Stochastic':(1 if st<30 and p>c[-2] else -1 if st>70 and p<c[-2] else 0,st),
            'Bollinger':(1 if prev['band_z']<-1.5 and x['band_z']>prev['band_z'] else -1 if prev['band_z']>1.5 and x['band_z']<prev['band_z'] else 0,x['band_z']),
            'CCI':(1 if cci<-80 and p>c[-2] else -1 if cci>80 and p<c[-2] else 0,cci),
            'Support / Resistance':(1 if pos<=.25 and p>o else -1 if pos>=.75 and p<o else 0,pos*100),
            'Wick rejection':(sign(wick) if abs(wick)>.3 else 0,wick*100),
            'Candle pressure':(sign(pressure) if abs(pressure)>.2 else 0,pressure*100),
            'Breakout':(x['structure'],x['structure']),
            'Candle body':(sign(x['body']) if abs(x['body'])>.4 else 0,x['body']*100)
        }
    data={f:assess(b) for f,b in bars.items()}
    short,long=map(str,(frames[0],frames[-1]))
    x=data[short][0]; y=data[long][0]
    if min(x['atr_pct'],y['atr_pct'])<=0: return dict(r,reason='No price movement')
    if abs(x['band_z'])>=1.8 and x['adx']<25:
        regime='REVERSAL'; names=['RSI','Bollinger','Wick rejection','Support / Resistance']
    elif x['adx']>=25 and y['adx']>=20:
        regime='TREND'; names=['EMA','MACD','Candle pressure','Breakout']
    elif x['adx']<20:
        regime='RANGE'; names=['Stochastic','CCI','Support / Resistance','Wick rejection']
    else:
        regime='TRANSITION'; names=['ROC','Candle body','Candle pressure','EMA']
    q=data[short][1]; z=data[long][1]
    # Middle-only research: compare every tool in the same regime.
    candidates={
        'REVERSAL': ['RSI','Bollinger','Wick rejection','Support / Resistance','Stochastic','CCI'],
        'TREND': ['EMA','MACD','Candle pressure','Breakout','ROC','Candle body'],
        'RANGE': ['Stochastic','CCI','Support / Resistance','Wick rejection','RSI','Bollinger'],
        'TRANSITION': ['ROC','Candle body','Candle pressure','EMA','Wick rejection','Breakout']
    }[regime]
    def sample_key(k): return f'{s}|{d}|ADAPTIVE3|{regime}|IND:{k}'
    with lock:
        samples={k:list(voting_samples.get(sample_key(k),[])) for k in candidates}
    # Compare every directional tool independently, even when the ensemble abstains.
    # Do not let a rarely-triggered candidate prevent all others from being evaluated.
    eligible=[k for k in candidates if len(samples[k])>=40]
    def rank(k):
        a=samples[k][-60:]
        n=len(a)
        if not n: return 0
        # Wilson lower bound, a conservative ranking, not a probability forecast.
        p=sum(a)/n; z=1.96
        return (p+z*z/(2*n)-z*math.sqrt((p*(1-p)+z*z/(4*n))/n))/(1+z*z/n)
    if len(eligible)>=4:
        names=sorted(eligible,key=rank,reverse=True)[:4]
    # The longer frame provides context, not a duplicated requirement for every tool.
    v={k:q[k][0] for k in names}
    buy=list(v.values()).count(1); sell=list(v.values()).count(-1)
    direction=1 if buy>=3 and not sell else -1 if sell>=3 and not buy else 0
    context=sum(z[k][0] for k in names)
    reason='No 3-of-4 directional agreement'
    if direction:
        if direction*context<0:
            direction=0; reason='Opposing context'
        else:
            reason='Directional agreement; context not opposing'
    p=bars[short][-1][3]; span=bars[short][-1][1]-bars[short][-1][2]
    if direction and (span<=0 or abs(tick['price']-p)>.5*span or direction*(tick['price']-p)<-.25*span):
        direction=0; reason='Price moved away from closed candle'
    label='BUY' if direction>0 else 'SELL' if direction<0 else 'WAIT'
    tools=[dict(name=k,value=round(q[k][1],5),context_value=round(z[k][1],5),vote=v[k],samples=len(samples[k]),wins=sum(samples[k])) for k in names]
    signals={sample_key(k):q[k][0] for k in candidates if q[k][0]}
    research=[dict(name=k,n=len(samples[k]),wins=sum(samples[k])) for k in candidates]
    r.update(source_time=tick['source_time'],direction=label,regime=regime,tools=tools,buy=buy,sell=sell,score=25*max(buy,sell),votes={short:{k:q[k][0] for k in names},long:{k:z[k][0] for k in names}},features={f:t[0] for f,t in data.items()},shadow_signals=signals,research=research,selected_strategies=[regime] if direction else [],reason=regime+' | '+reason)
    return r

# Fixed experimental models. Calibration and validation are chronological and
# immutable. No use of future candles, broker orders or claimed win probabilities.
PA_MODELS=('Pullback','Rejection','Breakout','Continuation')
PA_CAL=40
PA_VAL=60

def empty_trial():
    return dict(cal_n=0,cal_w=0,val_n=0,val_w=0,monitor_n=0,monitor_w=0,ties=0,invalid=0)

def trial_key(s,d,name):
    return f'PA1|{s}|{d}|{name}'

def lower_bound(w,n):
    if not n:return 0
    z=1.96; p=w/n
    return (p+z*z/(2*n)-z*math.sqrt((p*(1-p)+z*z/(4*n))/n))/(1+z*z/n)

def is_validated(a):
    return (a['cal_n']>=PA_CAL and a['val_n']>=PA_VAL and
            lower_bound(a['cal_w'],a['cal_n'])>.5 and
            lower_bound(a['val_w'],a['val_n'])>.5 and
            (a['monitor_n']<40 or a['monitor_w']/a['monitor_n']>.5))

def record_trial(a,outcome):
    if outcome is None:a['invalid']+=1;return
    if outcome==0:a['ties']+=1;return
    # Calibration evidence is frozen before prospective validation starts.
    phase='cal' if a['cal_n']<PA_CAL else 'val' if a['val_n']<PA_VAL else 'monitor'
    a[phase+'_n']+=1; a[phase+'_w']+=int(outcome==1)

def price_action_models(short,long):
    # OHLC tuples in source time; last row is a completed candle.
    def atr(b):
        return sum(max(q[1]-q[2],abs(q[1]-p[3]),abs(q[2]-p[3]))
                   for p,q in zip(b[-15:-1],b[-14:]))/14
    scale=atr(short); context_scale=atr(long)
    signals={k:0 for k in PA_MODELS}
    if min(scale,context_scale)<=0:return 'FLAT',signals,scale
    o,h,l,c=short[-1]; span=h-l
    if span<=0:return 'FLAT',signals,scale
    prev=short[-2]; prior=short[-13:-1]
    lo=min(x[2] for x in prior); hi=max(x[1] for x in prior); width=hi-lo
    drift=(long[-1][3]-long[-9][3])/context_scale
    context=1 if drift>=1.5 else -1 if drift<=-1.5 else 0
    regime='UPTREND' if context==1 else 'DOWNTREND' if context==-1 else 'RANGE'
    body=(c-o)/span
    lower=(min(o,c)-l)/span; upper=(h-max(o,c))/span
    local=(short[-4][3]-short[-9][3])/scale
    # Predefined hypotheses, not live trade recommendations.
    if context==1 and local>0 and prev[3]<prev[0] and body>=.4 and c>prev[3]:
        signals['Pullback']=1
    elif context==-1 and local<0 and prev[3]>prev[0] and body<=-.4 and c<prev[3]:
        signals['Pullback']=-1
    if context==0 and width>=2*scale:
        if l<=lo+.15*width and c>lo+.1*width and lower>=.35 and c>o:signals['Rejection']=1
        elif h>=hi-.15*width and c<hi-.1*width and upper>=.35 and c<o:signals['Rejection']=-1
    if span<=2.5*scale:
        if c>hi and body>=.55 and context>=0:signals['Breakout']=1
        elif c<lo and body<=-.55 and context<=0:signals['Breakout']=-1
    move=(c-short[-4][3])/scale
    if context==1 and .45<=body and prev[3]>prev[0] and c>prev[3] and 0<move<=2.5:
        signals['Continuation']=1
    elif context==-1 and body<=-.45 and prev[3]<prev[0] and c<prev[3] and -2.5<=move<0:
        signals['Continuation']=-1
    return regime,signals,scale

def analyze_basic(s,d,now):
    # Middle only. The older indicator ensemble runs in shadow as a frozen
    # benchmark; the four independent models are assessed without forcing agreement.
    frames=MIDDLE_FRAMES[d]
    with lock:
        now=time.time()  # capture wall time under the same lock as prices/candles
        bs=[closed(s,f,now) for f in frames]; tick=prices.get(s); live=state=='CONNECTED'
        trial_rows={name:dict(strategy_trials.get(trial_key(s,d,name),empty_trial())) for name in (*PA_MODELS,'Indicator baseline')}
    r=dict(duration=d,frames=frames,counts=[len(b) for b in bs],required_candles=35,direction='WAIT',elite_candidate=False,mode='DEMO',strategy='PRICE_ACTION_RESEARCH',selected_strategies=[],buy=0,sell=0,score=0,votes={},features={},tools=[],research=[],regime='LOADING',test_phase='RESEARCH')
    if not live or not fresh_tick(tick,now):return dict(r,reason='Waiting for fresh source price')
    if min(map(len,bs))<35:return dict(r,reason='Waiting for 35 consecutive closed candles per frame')
    regime,signals,scale=price_action_models(*bs)
    # Reject a stale entry for the experimental models, but still score other
    # eligible independent hypotheses from the exact entry snapshot.
    last=bs[0][-1]; delta=tick['price']-last[3]
    for name,v in list(signals.items()):
        if scale<=0 or abs(delta)>.5*scale or v*delta<-.25*scale:signals[name]=0
    baseline=analyze_indicators(s,d,now)
    benchmark=(1 if baseline['direction']=='BUY' else -1 if baseline['direction']=='SELL' else 0) if baseline.get('source_time')==tick['source_time'] else 0
    # Blue display-only fallback: preserve actual technical votes from the same price snapshot.
    r['blue_technical_tools']=[dict(name=x['name'],vote=x['vote'],value='BUY' if x['vote']==1 else 'SELL' if x['vote']==-1 else 'WAIT',context_value=x['value']) for x in baseline.get('tools',[]) if baseline.get('source_time')==tick['source_time']]
    research=[dict(name=k,**v,validated=is_validated(v)) for k,v in trial_rows.items()]
    active_signals={k:v for k,v in signals.items() if v}
    validated={k:v for k,v in active_signals.items() if is_validated(trial_rows[k])}
    # Exploration is strictly simulated. Validated means historical lower
    # bound above a directional 50% reference in both frozen splits, not profit.
    chosen=validated or active_signals
    dirs=set(chosen.values())
    direction=next(iter(dirs)) if len(dirs)==1 else 0
    phase='VALIDATED_DEMO' if validated and direction else 'EXPLORATION_DEMO' if direction else 'RESEARCH'
    reason='No eligible price-action setup' if not chosen else 'Conflicting model signals' if not direction else phase.replace('_',' ')+' | '+', '.join(chosen)
    tools=[]
    for name,v in signals.items():
        a=trial_rows[name]
        tools.append(dict(name=name,value='BUY' if v==1 else 'SELL' if v==-1 else 'WAIT',
                          context_value=regime,vote=v,samples=a['cal_n']+a['val_n']+a['monitor_n'],wins=a['cal_w']+a['val_w']+a['monitor_w']))
    shadow={trial_key(s,d,k):v for k,v in signals.items() if v}
    if benchmark:shadow[trial_key(s,d,'Indicator baseline')]=benchmark
    buy=list(signals.values()).count(1); sell=list(signals.values()).count(-1)
    r.update(source_time=tick['source_time'],regime=regime,tools=tools,research=research,
             direction='BUY' if direction==1 else 'SELL' if direction==-1 else 'WAIT',
             buy=buy,sell=sell,score=25*max(buy,sell),votes={str(frames[0]):signals},
             shadow_signals=shadow,reason=reason,test_phase=phase,
             selected_strategies=list(chosen) if direction else [])
    return r

def voting_observe(s,d,r):
    with lock:
        now=time.time()
        tick=prices.get(s)
        if not r.get('shadow_signals') or not entry_ready(s,d,'AUTO',tick,now): return
        if r.get('source_time')!=tick['source_time']: return
        if any(a['asset']==s and a.get('duration')==d for a in voting_pending.values()): return
        key=f'{s}|{d}|{int(tick["source_time"]//d)*d}'
        marker='VOTING_SHADOW|'+key
        if marker in used_candles or key in voting_pending: return
        if len(voting_pending)>=500: return
        cutoff=now-86400
        used_candles.intersection_update(k for k in list(used_candles) if int(k.rsplit('|',1)[1])>=cutoff)
        used_candles.add(marker)
        voting_pending[key]=dict(asset=s,duration=d,regime=r.get('regime'),deadline=tick['source_time']+d,entry=tick['price'],signals=r['shadow_signals'])
        persist()

def candle_key(s,d,kind,now):
    system='AUTO' if kind in ('MANUAL','AUTO') else kind
    return f'{system}|{s}|{d}|{int(now//d)*d}'

def reserve_demo(s,d,kind,now):
    key=candle_key(s,d,kind,now)
    # Keep keys for the last day, including settled and cleared trades.
    cutoff=now-86400
    used_candles.intersection_update(k for k in list(used_candles) if int(k.rsplit('|',1)[1])>=cutoff)
    if key in used_candles: return False
    if any(candle_key(a['asset'],a['duration'],a['kind'],a['created'])==key for a in list(active.values())+list(history)): return False
    used_candles.add(key)
    return True

# Pattern AI: frozen, simulation-only 15-second prospective experiment.
PATTERN_FRAME=15
PATTERN_TARGET=100
PATTERN_ENGINE='SCANNER_15S'
ELITE_DELAY=2.0
ELITE_FRAME=15
ELITE_TARGET=100
ELITE_ENGINE='ELITE_INDEPENDENT_2S'

def pattern_scan_stats():
    totals={k:0 for k in stats}
    for key,row in pattern_breakdown.items():
        if key.startswith('SOLO: SCANNER_15S · '):
            for k in totals: totals[k]+=row.get(k,0)
    n=totals['CORRECT']+totals['INCORRECT']
    return dict(totals,accuracy=round(100*totals['CORRECT']/n,1) if n else None,
                completed=sum(totals.values()),target=PATTERN_TARGET)

def pattern_analysis(s,d,now):
    with lock:
        now=time.time()
        b=closed(s,d,now); tick=prices.get(s); live=state=='CONNECTED'
    r=dict(direction='WAIT',duration=d,pattern='NONE',patterns=[],neutral=[],count=len(b),
           pattern_engine=PATTERN_ENGINE,regime='LOADING',last_candle='UNKNOWN',quality='NONE',
           score=0,reason='Waiting for 35 consecutive closed candles and fresh prices',
           pattern_candle=int(now//d)*d-d)
    if d!=PATTERN_FRAME:return r
    if not live or not fresh_tick(tick,now):return dict(r,reason='Waiting for fresh source price')
    if len(b)<35:return dict(r,reason='Waiting for 35 consecutive closed candles')
    o,h,l,c=b[-1]; po,ph,pl,pc=b[-2]
    span=h-l; body=abs(c-o)
    scale=sum(x[1]-x[2] for x in b[-15:-1])/14
    prior=[x[3] for x in b[:-1]]
    fast,slow=ema(prior,8),ema(prior,21)
    trend=1 if fast-slow>.15*scale and prior[-1]>prior[-5] else -1 if slow-fast>.15*scale and prior[-1]<prior[-5] else 0
    r.update(regime='UPTREND' if trend==1 else 'DOWNTREND' if trend==-1 else 'RANGE',
             last_candle='NEUTRAL' if span<=0 or body<=.1*span else 'BULLISH' if c>o else 'BEARISH',
             reason='No qualifying candle pattern')
    if scale<=0 or span<=0:return r
    if body<=.1*span:
        return dict(r,pattern='DOJI',neutral=['DOJI'],quality='LOW',reason='Doji: indecision; no demo entry')
    sign=1 if c>o else -1
    lower=min(o,c)-l; upper=h-max(o,c)
    engulf=(sign*(pc-po)<0 and min(o,c)<=min(po,pc) and max(o,c)>=max(po,pc)
            and body>=1.15*abs(pc-po) and body>=.55*span)
    pin=(lower>=.60*span and upper<=.20*span and sign==1 or
         upper>=.60*span and lower<=.20*span and sign==-1) and body<=.35*span
    if not (engulf or pin):return r
    name='ENGULFING' if engulf else 'PIN_BAR'
    r.update(pattern=name,patterns=[name],quality='LOW')
    if trend!=sign:return dict(r,reason='Pattern, candle and trend do not agree')
    if not .5*scale<=span<=2.5*scale:return dict(r,reason='Candle range outside demo filter')
    if abs(tick['price']-c)>.5*scale or sign*(tick['price']-c)<-.25*scale:
        return dict(r,reason='Entry price drift')
    # A rule-strength score, not a calibrated probability of winning.
    score=min(100,round((62 if engulf else 55)+min(18,abs(fast-slow)/scale*10)+
                       min(12,(body if engulf else max(lower,upper))/span*15)))
    r.update(score=score,quality='HIGH' if score>=80 else 'MEDIUM' if score>=65 else 'LOW')
    if score<65:return dict(r,reason='Pattern quality below demo threshold')
    if now%d>6:return dict(r,reason='Entry window expired')
    return dict(r,direction='BUY' if sign==1 else 'SELL',reason='Closed candle, pattern and trend agree')

def scan_pattern(source='AUTO'):
    # Both manual and automatic requests share the same lock, dedup and limits.
    with lock:
        now=time.time()
        rows=[dict(pattern_analysis(s,PATTERN_FRAME,now),asset=s) for s in SYMBOLS]
        pattern_signals.clear()
        candidates=[r for r in rows if r['direction'] in ('BUY','SELL')]
        best=max(candidates,key=lambda r:r['score'],default=None)
        for r in rows:
            r['selected']=r is best
            pattern_signals[f"{r['asset']}|{PATTERN_FRAME}"]=r
        trade=None
        if pattern_scan_stats()['completed']>=PATTERN_TARGET:
            note='100-demo experiment complete'
        elif any(a['kind']=='PATTERN' for a in active.values()):
            note='Existing Pattern demo active'
        elif not best:
            note='WAIT: no eligible setup across five pairs'
        else:
            trade=open_system_demo(best['asset'],PATTERN_FRAME,best,'PATTERN')
            note='Demo opened' if trade else 'Entry blocked: duplicate candle, freshness or signal changed'
        result=dict(source=source,at=time.time(),note=note,
                    selected=best['asset'] if best else None,trade_id=trade['id'] if trade else None)
        pattern_scan_meta.update(result)
        return dict(result,rows=rows)

def elite_analysis(s,d,now):
    # Elite owns its calculations and parameters; it never reads Pattern signals or decisions.
    if s!=ELITE_SYMBOL or d!=ELITE_FRAME:
        return dict(direction='WAIT',duration=d,reason='Elite monitors AUD/USD only',patterns=[],count=0,score=0)
    with lock:
        now=time.time()
        b=closed(s,d,now); tick=prices.get(s); live=state=='CONNECTED'
    r=dict(direction='WAIT',duration=d,pattern='NONE',patterns=[],neutral=[],count=len(b),
           elite_engine=ELITE_ENGINE,regime='LOADING',last_candle='UNKNOWN',quality='NONE',
           score=0,reason='Waiting for 35 consecutive closed candles and fresh prices',
           pattern_candle=int(now//d)*d-d)
    if d!=ELITE_FRAME:return r
    if not live or not fresh_tick(tick,now):return dict(r,reason='Waiting for fresh source price')
    if len(b)<35:return dict(r,reason='Waiting for 35 consecutive closed candles')
    o,h,l,c=b[-1]; po,ph,pl,pc=b[-2]
    span=h-l; body=abs(c-o)
    scale=sum(x[1]-x[2] for x in b[-15:-1])/14
    prior=[x[3] for x in b[:-1]]
    fast,slow=ema(prior,8),ema(prior,21)
    trend=1 if fast-slow>.15*scale and prior[-1]>prior[-5] else -1 if slow-fast>.15*scale and prior[-1]<prior[-5] else 0
    r.update(regime='UPTREND' if trend==1 else 'DOWNTREND' if trend==-1 else 'RANGE',
             last_candle='NEUTRAL' if span<=0 or body<=.1*span else 'BULLISH' if c>o else 'BEARISH',
             reason='No qualifying candle pattern')
    if scale<=0 or span<=0:return r
    if body<=.1*span:
        return dict(r,pattern='DOJI',neutral=['DOJI'],quality='LOW',reason='Doji: indecision; no demo entry')
    sign=1 if c>o else -1
    lower=min(o,c)-l; upper=h-max(o,c)
    engulf=(sign*(pc-po)<0 and min(o,c)<=min(po,pc) and max(o,c)>=max(po,pc)
            and body>=1.15*abs(pc-po) and body>=.55*span)
    pin=(lower>=.60*span and upper<=.20*span and sign==1 or
         upper>=.60*span and lower<=.20*span and sign==-1) and body<=.35*span
    if not (engulf or pin):return r
    name='ENGULFING' if engulf else 'PIN_BAR'
    r.update(pattern=name,patterns=[name],quality='LOW')
    if trend!=sign:return dict(r,reason='Pattern, candle and trend do not agree')
    if not .5*scale<=span<=2.5*scale:return dict(r,reason='Candle range outside demo filter')
    if abs(tick['price']-c)>.5*scale or sign*(tick['price']-c)<-.25*scale:
        return dict(r,reason='Entry price drift')
    # A rule-strength score, not a calibrated probability of winning.
    score=min(100,round((62 if engulf else 55)+min(18,abs(fast-slow)/scale*10)+
                       min(12,(body if engulf else max(lower,upper))/span*15)))
    r.update(score=score,quality='HIGH' if score>=80 else 'MEDIUM' if score>=65 else 'LOW')
    if score<65:return dict(r,reason='Elite quality below demo threshold')
    if now%d>6:return dict(r,reason='Entry window expired')
    return dict(r,direction='BUY' if sign==1 else 'SELL',reason='Closed candle, pattern and trend agree')

def elite_scan_stats():
    n=elite_independent_stats['CORRECT']+elite_independent_stats['INCORRECT']
    return dict(elite_independent_stats,accuracy=round(100*elite_independent_stats['CORRECT']/n,1) if n else None,
                completed=sum(elite_independent_stats.values()),target=ELITE_TARGET)

def elite_signature(r):
    return (r['asset'],r['direction'],r['pattern_candle'],tuple(r['patterns']))

def scan_elite(source='AUTO'):
    # Independent single-pair demo scanner; no Pattern decisions or scan state are read.
    global elite_pending
    with lock:
        now=time.time(); clock=time.monotonic()
        row=dict(elite_analysis(ELITE_SYMBOL,ELITE_FRAME,now),asset=ELITE_SYMBOL)
        rows=[row]
        best=row if row['direction'] in ('BUY','SELL') else None
        elite_scans.clear()
        for r in rows:
            r['selected']=r is best
            elite_scans[r['asset']]=r
        trade=None
        if elite_scan_stats()['completed']>=ELITE_TARGET:
            elite_pending=None; note='100-demo experiment complete'
        elif any(a['kind']=='ELITE' for a in active.values()):
            elite_pending=None; note='Existing Elite demo active'
        elif not best:
            elite_pending=None; note='WAIT: no eligible AUD/USD setup'
        elif f'ELITE_SCAN|{ELITE_FRAME}|{best["pattern_candle"]+ELITE_FRAME}' in used_candles:
            elite_pending=None; note='WAIT: candle already traded'
        else:
            signature=elite_signature(best)
            tick=prices[best['asset']]
            if not elite_pending or elite_pending['signature']!=signature:
                elite_pending=dict(signature=signature,clock=clock,confirmed_at=now,source_time=tick['source_time'])
            elapsed=clock-elite_pending['clock']
            if elapsed<ELITE_DELAY:
                note='Confirmed · waiting 2 seconds'
            elif tick['received_at']<elite_pending['confirmed_at']+ELITE_DELAY or tick['source_time']<elite_pending['source_time']+ELITE_DELAY:
                note='Waiting for new post-delay price'
            else:
                trade=open_system_demo(best['asset'],ELITE_FRAME,best,'ELITE',confirmation=elite_pending)
                note='Demo opened' if trade else 'Entry blocked: duplicate, freshness or signal changed'
                elite_pending=None
                if trade:
                    alerts.appendleft(dict(trade['analysis'],id=trade['id'],asset=trade['asset'],created=trade['created'],deadline=trade['deadline'],kind='ELITE'))
        result=dict(source=source,at=time.time(),note=note,selected=best['asset'] if best else None,
                    remaining=max(0,ELITE_DELAY-(clock-elite_pending['clock'])) if elite_pending else 0,
                    trade_id=trade['id'] if trade else None)
        elite_scan_meta.update(result)
        return dict(result,rows=rows)

def elite_monitor():
    while True:
        try:
            settle(elite_only=True)
            scan_elite()
        except Exception as e: print('elite scan:',type(e).__name__,flush=True)
        time.sleep(.25)

@app.route('/api/elite/scan',methods=['POST'])
def manual_elite_scan():
    ensure()
    settle(elite_only=True)
    return jsonify(mode='DEMO',**scan_elite('MANUAL'))

def pattern_monitor():
    # Pattern cadence no longer depends on the middle/Elite research loop.
    while True:
        try:
            settle(pattern_only=True)
            scan_pattern()
        except Exception as e: print('pattern scan:',type(e).__name__,flush=True)
        time.sleep(1)

@app.route('/api/pattern/scan',methods=['POST'])
def manual_pattern_scan():
    ensure()
    settle(pattern_only=True)
    return jsonify(mode='DEMO',**scan_pattern('MANUAL'))

def entry_ready(s,d,kind,tick,now):
    # Called under lock, use source clock and never bypass closed-bar readiness.
    if state!='CONNECTED' or not fresh_tick(tick,now): return False
    frames=(d,) if kind in ('PATTERN','ELITE') else MIDDLE_FRAMES[d] if kind in ('AUTO','MANUAL') else FRAMES[d]
    return all(int(tick['source_time']//f)==int(now//f) and len(closed(s,f,tick['source_time']))>=35 for f in frames)

def open_system_demo(s,d,r,kind,confirmation=None):
    with lock:
        now=time.time()
        tick=prices.get(s)
        if not entry_ready(s,d,kind,tick,now) or r['direction'] not in ('BUY','SELL'):return None
        # Recheck the same strategy on the current candle snapshot.
        if kind=='ELITE' and (s!=ELITE_SYMBOL or d!=ELITE_FRAME):return None
        current=elite_analysis(s,d,now) if kind=='ELITE' else pattern_analysis(s,d,now) if kind=='PATTERN' else analyze(s,d,now)
        if current['direction']!=r['direction']: return None
        if kind in ('PATTERN','ELITE'):
            if d!=(ELITE_FRAME if kind=='ELITE' else PATTERN_FRAME) or current.get('pattern_candle')!=r.get('pattern_candle') or current.get('patterns')!=r.get('patterns'):return None
            if any(a['kind']==kind for a in active.values()):return None
            if kind=='PATTERN' and pattern_scan_stats()['completed']>=PATTERN_TARGET:return None
            if kind=='ELITE':
                if elite_scan_stats()['completed']>=ELITE_TARGET or not confirmation:return None
                if confirmation['signature']!=elite_signature(dict(current,asset=s)):return None
                if time.monotonic()-confirmation['clock']<ELITE_DELAY or tick['received_at']<confirmation['confirmed_at']+ELITE_DELAY or tick['source_time']<confirmation['source_time']+ELITE_DELAY:return None
                current=dict(current,elite_engine=ELITE_ENGINE,confirmed_at=confirmation['confirmed_at'],confirmation_source_time=confirmation['source_time'],delay_seconds=round(now-confirmation['confirmed_at'],3))
            marker=f'{kind}_SCAN|{d}|{int(tick["source_time"]//d)*d}'
            if marker in used_candles:return None
        r=current
        if kind=='ELITE' and any(a['kind']=='ELITE' for a in active.values()):return None
        if not reserve_demo(s,d,kind,tick['source_time']):return None
        if kind in ('PATTERN','ELITE'):used_candles.add(marker)
        a=dict(id=uuid.uuid4().hex,asset=s,duration=d,direction=r['direction'],created=tick['source_time'],deadline=tick['source_time']+d,entry=tick['price'],kind=kind,result='PENDING',analysis=r,entry_received_at=tick['received_at'],entry_source_time=tick['source_time'])
        active[a['id']]=a; persist()
        return a

def open_auto_demo(s,d,first,second):
    with lock:
        now=time.time()
        tick=prices.get(s)
        if not entry_ready(s,d,'AUTO',tick,now): return
        current=analyze_basic(s,d,now)
        if first['direction']!=second['direction'] or second['direction'] not in ('BUY','SELL') or current['direction']!=second['direction']: return
        common=set(first.get('selected_strategies',[])) & set(second.get('selected_strategies',[])) & set(current.get('selected_strategies',[]))
        if not common: return
        # Unvalidated single-model signals are still recorded in shadow research,
        # but are not enough to auto-open an exploration demo.
        if current.get('test_phase')!='VALIDATED_DEMO' and len(common)<2: return
        if first.get('test_phase')!=second.get('test_phase') or current.get('test_phase')!=second.get('test_phase'): return
        second=dict(current,first_scan=first['direction'],second_scan=second['direction'],confirmed=True,entry_check=current)
        if not reserve_demo(s,d,'AUTO',tick['source_time']): return
        a=dict(id=uuid.uuid4().hex,asset=s,duration=d,direction=second['direction'],created=tick['source_time'],deadline=tick['source_time']+d,entry=tick['price'],kind='AUTO',result='PENDING',analysis=second,entry_received_at=tick['received_at'],entry_source_time=tick['source_time'])
        active[a['id']]=a; persist()
        return a

def monitor():
    while True:
        try:
            settle()
            for s in SYMBOLS:
                for d in (15,60):
                    try: voting_observe(s,d,analyze_basic(s,d,time.time()))
                    except Exception as e: print('middle research:',type(e).__name__,flush=True)
        except Exception as e: print('monitor:',type(e).__name__,flush=True)
        time.sleep(5)

def ensure():
    global started,state
    with lock:
        if started:return
        started=True
        if not KEY: state='AUTH_ERROR'; return
        for f in (stream,historical,monitor,pattern_monitor,elite_monitor): threading.Thread(target=f,daemon=True).start()

@app.route('/')
def home():
    ensure(); return send_from_directory(app.root_path,'index.html',max_age=0)

visitor_log_lock=threading.Lock()
visitor_last_log=0
@app.route('/api/visitors/heartbeat',methods=['POST'])
def visitor_heartbeat():
    global visitor_last_log
    data=request.get_json(silent=True)
    if not isinstance(data,dict): return jsonify(error='Invalid session'),400
    try:
        counts=record_visit(data.get('session'))
    except ValueError:
        return jsonify(error='Invalid session'),400
    except Exception as e:
        print('VISITOR_COUNTER_ERROR',type(e).__name__,flush=True)
        return jsonify(error='Visitor count unavailable'),503
    now=time.time()
    with visitor_log_lock:
        if now-visitor_last_log>=60:
            visitor_last_log=now
            print('VISITOR_COUNTS total=%d today=%d active=%d' % (counts['total'],counts['today'],counts['active']),flush=True)
    response=jsonify(total=counts['total'])
    response.headers['Cache-Control']='no-store'
    return response

@app.route('/api/prices')
def market():
    ensure()
    with lock:
        now=time.time()
        live={s:p for s,p in prices.items() if fresh_tick(p,now,15)}
        return jsonify(bot='HJ GPT Trading',version='V8',mode='DEMO',status=state if live or state!='CONNECTED' else 'WAITING_FOR_TICKS',prices=live,history_status=status,candles={s:[b[3] for b in closed(s,60,now)] for s in SYMBOLS})
def blue_candidate(first,second,confirmed,new_tick):
    # Display-only assessment. Never changes the existing confirmed signal or opens orders.
    def majority(row):
        if not row.get('source_time'): return ('WAIT',0,0,'NONE',[])
        primary=row.get('tools',[])
        technical=row.get('blue_technical_tools',[])
        buy=sum(x.get('vote')==1 for x in primary); sell=sum(x.get('vote')==-1 for x in primary)
        source='PRICE ACTION'; tools=primary
        if not buy and not sell:
            source='TECHNICAL'; tools=technical
            buy=sum(x.get('vote')==1 for x in tools); sell=sum(x.get('vote')==-1 for x in tools)
        if buy==sell: return ('WAIT',buy,sell,source,tools)
        return ('BUY' if buy>sell else 'SELL',buy,sell,source,tools)
    direction,buy,sell,source,tools=majority(second)
    prev,_,_,prev_source,_=majority(first)
    if direction=='WAIT':
        return dict(blue_direction='WAIT',blue_points=0,blue_buy=buy,blue_sell=sell,blue_source=source,blue_display_tools=tools,blue_review='NO CLEAR DIRECTION',blue_first=prev)
    net=abs(buy-sell)
    stable=new_tick and prev==direction and prev_source==source
    verified=confirmed and direction==second.get('direction') and source=='PRICE ACTION'
    # Three points require strong confirmed agreement; preliminary results remain visible.
    cap=3 if stable and verified else 2 if stable else 1
    if source=='TECHNICAL': cap=min(cap,2)
    points=min(net,cap)
    label='CONFIRMED' if verified else 'TWO-SCAN BIAS' if stable else 'PRELIMINARY'
    return dict(blue_direction=direction,blue_points=points,blue_buy=buy,blue_sell=sell,blue_source=source,blue_display_tools=tools,blue_review=label,blue_first=prev)

@app.route('/api/v6/scan/<s>/<int:d>')
def scan(s,d):
    ensure()
    if s not in SYMBOLS or d not in FRAMES:return jsonify(error='Unsupported symbol or duration'),400
    with lock:
        before=prices.get(s,{}).get('source_time',0)
        first=analyze_basic(s,d,time.time())
    end=time.monotonic()+2.5
    time.sleep(1)
    while True:
        with lock:
            after=prices.get(s,{}).get('source_time',0)
            if after>before or time.monotonic()>=end or first['direction']=='WAIT':
                second=analyze_basic(s,d,time.time())
                break
        time.sleep(.15)
    voting_observe(s,d,second)
    confirmed=(second['direction'] in ('BUY','SELL') and first['direction']==second['direction'] and after>before
               and first.get('test_phase')==second.get('test_phase')
               and bool(set(first.get('selected_strategies',[])) & set(second.get('selected_strategies',[]))))
    second.update(blue_candidate(first,second,confirmed,after>before))
    second.update(first_scan=first['direction'],second_scan=second['direction'],confirmed=confirmed,new_tick=after>before)
    if not confirmed:
        why='No new source tick' if after<=before else 'Double scan not confirmed'
        second.update(direction='WAIT',elite_candidate=False,selected_strategies=[],reason=why+': '+second['reason'])
    if request.args.get('auto_demo')=='1':
        second.update(auto_demo_opened=False,demo_note='Manual-only mode: use DEMO BUY or DEMO SELL')
    return jsonify(second)
@app.route('/api/v6/demo/<s>/<int:d>',methods=['POST'])
def demo(s,d):
    ensure(); direction=request.args.get('direction','').upper()
    if s not in SYMBOLS or d not in FRAMES or direction not in ('BUY','SELL'): return jsonify(error='Invalid manual demo request'),400
    with lock:
        now=time.time()
        tick=prices.get(s)
        if state!='CONNECTED' or not fresh_tick(tick,now,5): return jsonify(error='No fresh market price'),409
        alert_id=request.args.get('elite_id')
        source=next((x for x in alerts if x['id']==alert_id and x['asset']==s and x['duration']==d and x['deadline']>now),None) if alert_id else None
        if alert_id: return jsonify(error='Elite demos use the automatic two-second confirmation scanner'),409
        if not entry_ready(s,d,'ELITE' if source else 'MANUAL',tick,now): return jsonify(error='Waiting for 35 consecutive closed candles per frame'),409
        snapshot=analyze(s,d,now) if source else analyze_basic(s,d,now)
        if source and (s!=ELITE_SYMBOL or direction!=source['direction'] or not snapshot['elite_candidate'] or snapshot['direction']!=direction): return jsonify(error='Elite scanners no longer confirm this direction'),409
        if source and any(a['kind']=='ELITE' for a in active.values()): return jsonify(error='Elite demo already active'),409
        if not reserve_demo(s,d,'ELITE' if source else 'MANUAL',tick['source_time']): return jsonify(error='One demo trade per system, pair and candle'),409
        a=dict(id=uuid.uuid4().hex,asset=s,duration=d,direction=direction,created=tick['source_time'],deadline=tick['source_time']+d,entry=tick['price'],kind='ELITE' if source else 'MANUAL',result='PENDING')
        a.update(analysis=snapshot,entry_received_at=tick['received_at'],entry_source_time=tick['source_time'],strategy_labels=[k for k,v in snapshot.get('strategies',{}).items() if v==direction])
        if source: a.update(elite_id=alert_id,signal_direction=source['direction'],elite_analysis=source)
        active[a['id']]=a; persist()
        return jsonify(a)
@app.route('/api/v6/tracker')
def tracker():
    ensure(); settle()
    with lock:
        now=time.time()
        compact=request.args.get('compact')=='1'
        # The dashboard uses only these fields. Preserve the full tracker for export/research.
        fields=('id','asset','kind','direction','duration','created','deadline','entry','exit','result','closed_at')
        brief=lambda a:{k:a[k] for k in fields if k in a}
        rows=lambda items:[brief(a) for a in items] if compact else list(items)
        n=stats['CORRECT']+stats['INCORRECT']; accuracy=round(100*stats['CORRECT']/n,1) if n else None
        en=elite_stats['CORRECT']+elite_stats['INCORRECT']; ea=round(100*elite_stats['CORRECT']/en,1) if en else None
        return jsonify(mode='DEMO',elite_symbol=ELITE_SYMBOL,elite_scans=list(elite_scans.values()),elite_scan_meta=dict(elite_scan_meta),elite_scan_stats=elite_scan_stats(),elite_previous_scan_stats=dict(elite_pattern_stats),pattern_signals=list(pattern_signals.values()),pattern_scan_meta=dict(pattern_scan_meta),pattern_breakdown=pattern_breakdown,pattern_scan_stats=pattern_scan_stats(),pattern_context_stats=dict(pattern_context_stats,accuracy=round(100*pattern_context_stats['CORRECT']/(pattern_context_stats['CORRECT']+pattern_context_stats['INCORRECT']),1) if pattern_context_stats['CORRECT']+pattern_context_stats['INCORRECT'] else None),pattern_trials=pattern_trials,strategy_trials=strategy_trials,strategy_demo_stats=strategy_demo_stats,voting_research={k:{'n':len(v),'wins':sum(v),'recent_n':min(30,len(v)),'recent_wins':sum(v[-30:])} for k,v in voting_samples.items()},pattern_stats=dict(pattern_stats,accuracy=round(100*pattern_stats['CORRECT']/(pattern_stats['CORRECT']+pattern_stats['INCORRECT']),1) if pattern_stats['CORRECT']+pattern_stats['INCORRECT'] else None),alerts=[a for a in alerts if a['deadline']>now],active=rows(active.values()),history=rows(history),server_time=now,stats={'MANUAL':dict(stats,accuracy=accuracy),'ELITE':dict(elite_stats,accuracy=ea),'AUTO':dict(auto_stats,accuracy=round(100*auto_stats['CORRECT']/(auto_stats['CORRECT']+auto_stats['INCORRECT']),1) if auto_stats['CORRECT']+auto_stats['INCORRECT'] else None)},elite_duration=ELITE_FRAME)
@app.route('/api/v7/clear',methods=['POST'])
def clear():
    with lock:
        history.clear()
        pattern_breakdown.clear()
        for k in elite_pattern_stats:elite_pattern_stats[k]=0; elite_independent_stats[k]=0
        for k in pattern_context_stats:pattern_context_stats[k]=0
        strategy_demo_stats.clear()
        for k in stats: stats[k]=0; elite_stats[k]=0; auto_stats[k]=0; pattern_stats[k]=0
        persist()
    return jsonify(ok=True)
@app.route('/api/v7/reset',methods=['POST'])
def reset():
    with lock:
        pattern_breakdown.clear()
        for k in elite_pattern_stats:elite_pattern_stats[k]=0; elite_independent_stats[k]=0
        for k in pattern_context_stats:pattern_context_stats[k]=0
        strategy_demo_stats.clear()
        for k in stats:stats[k]=0; elite_stats[k]=0; auto_stats[k]=0; pattern_stats[k]=0
        persist()
    return jsonify(ok=True)
@app.route('/api/diagnostics')
def diag():
    ensure()
    with lock:
        now=time.time()
        return jsonify(provider='OTCharts',server_time=now,symbols={s:{'data_age_seconds':now-prices[s]['source_time'] if s in prices else None,'receive_age_seconds':now-prices[s]['received_at'] if s in prices else None,'source_delay_seconds':prices[s]['received_at']-prices[s]['source_time'] if s in prices else None,'frames':{f:len(closed(s,f,now)) for f in TFS},'history_status':status[s],'history_by_frame':frame_status[s]} for s in SYMBOLS})
@app.route('/api/ticks')
def tick_api():
    ensure()
    with lock:return jsonify({s:{'count':len(ticks[s]),'latest':list(ticks[s])[-10:]} for s in SYMBOLS})
@app.route('/api/blue-candles/<s>/<int:d>')
def blue_candles(s,d):
    ensure()
    if s not in SYMBOLS or d not in FRAMES: return jsonify(error='Unsupported symbol or duration'),400
    with lock:
        now=time.time()
        end=int(now//d)*d
        bars=closed(s,d,now)[-45:]
        rows=[dict(time=end-(len(bars)-n)*d,open=b[0],high=b[1],low=b[2],close=b[3],closed=True) for n,b in enumerate(bars)]
        tick=prices.get(s)
        partial=cache[s][d].get(end)
        if partial and fresh_tick(tick,now,15):
            rows.append(dict(time=end,open=partial[0],high=partial[1],low=partial[2],close=partial[3],closed=False))
        return jsonify(asset=s,frame=d,closed_count=len(bars),candles=rows,server_time=now,connected=bool(state=='CONNECTED' and fresh_tick(tick,now,15)))

@app.route('/api/short-candles')
def short_api():
    ensure()
    with lock:
        now=time.time()
        return jsonify({s:{str(f):{'count':len(closed(s,f,now)),'candles':[dict(zip(('open','high','low','close'),b)) for b in closed(s,f,now)]} for f in TFS} for s in SYMBOLS})
if __name__=='__main__':app.run(host='0.0.0.0',port=int(os.getenv('PORT','10000')))





