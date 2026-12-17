"""Offline demo-only regression tests; never starts provider threads."""
import os, tempfile, unittest, importlib
from unittest.mock import patch
from collections import deque
tmp=tempfile.TemporaryDirectory()
os.environ['HJ_DEMO_STORE']=os.path.join(tmp.name,'demo.json')
os.environ.pop('OTCHARTS_API_KEY',None)
import app as a
class PatternTests(unittest.TestCase):
    def setUp(self):
        for v in (a.active,a.history,a.pattern_breakdown,a.used_candles,a.pattern_signals,a.prices):v.clear()
        for v in (a.stats,a.elite_stats,a.auto_stats,a.pattern_stats,a.pattern_context_stats):
            for k in v:v[k]=0
        for v in a.ticks.values():v.clear()
        a.state='CONNECTED'; self.now=15002; self.s=a.SYMBOLS[0]
    def bars(self,sign=1,kind='ENGULFING'):
        b=[(100+i*.2,100+i*.2+.2,100+i*.2-.2,100+i*.2+.1) for i in range(33)]
        b += [(106.8,106.9,106.4,106.5),(106.4,107.1,106.3,107)]
        if kind=='PIN_BAR':b[-1]=(106.8,107.05,106.1,107)
        if kind=='DOJI':b[-1]=(106.8,107.1,106.4,106.8)
        return b if sign==1 else [(200-o,200-l,200-h,200-c) for o,h,l,c in b]
    def setup_scan(self,b):
        for s in a.SYMBOLS:a.prices[s]=dict(price=b[-1][3],source_time=self.now,received_at=self.now)
        return patch.multiple(a,closed=lambda s,d,n:b)
    def test_patterns(self):
        for sign,kind,expect in [(1,'ENGULFING','BUY'),(-1,'ENGULFING','SELL'),(1,'PIN_BAR','BUY'),(-1,'PIN_BAR','SELL'),(1,'DOJI','WAIT')]:
            with self.subTest(sign=sign,kind=kind),patch.object(a.time,'time',return_value=self.now),self.setup_scan(self.bars(sign,kind)):
                r=a.pattern_analysis(self.s,15,self.now); self.assertEqual(r['pattern'],kind); self.assertEqual(r['direction'],expect,r)
    def test_incomplete_stale_expired(self):
        with patch.object(a.time,'time',return_value=self.now),self.setup_scan(self.bars()[:-1]):
            self.assertEqual(a.pattern_analysis(self.s,15,self.now)['direction'],'WAIT')
        with patch.object(a.time,'time',return_value=self.now),self.setup_scan(self.bars()):
            a.prices[self.s]['source_time']-=5
            self.assertEqual(a.pattern_analysis(self.s,15,self.now)['direction'],'WAIT')
        self.now=15008
        with patch.object(a.time,'time',return_value=self.now),self.setup_scan(self.bars()):
            self.assertEqual(a.pattern_analysis(self.s,15,self.now)['direction'],'WAIT')
    def test_entry_settle_and_restore(self):
        with patch.object(a.time,'time',return_value=self.now),self.setup_scan(self.bars()):
            a.scan_pattern(); a.scan_pattern()
            self.assertEqual(len(a.pattern_signals),5); self.assertEqual(len(a.active),1)
            t=next(iter(a.active.values())); self.assertEqual(t['duration'],15)
            self.assertEqual(t['direction'],'BUY')
        a.ticks[t['asset']].append(dict(time=t['deadline'],price=t['entry']+.1))
        with patch.object(a.time,'time',return_value=t['deadline']+1):
            a.settle(); a.settle()
        self.assertEqual(a.pattern_scan_stats()['CORRECT'],1)
        self.assertEqual(len(a.history),1); self.assertEqual(len(a.active),0)
        self.assertEqual(a.elite_stats['CORRECT'],0); self.assertEqual(a.auto_stats['CORRECT'],0)
        with open(a.STORE) as f: saved=__import__('json').load(f)
        self.assertEqual(saved['history'][0]['result'],'CORRECT')
        self.assertEqual(saved['pattern_stats']['CORRECT'],1)
        self.assertEqual(saved['active'],{})
        self.assertTrue(any(k.startswith('PATTERN_SCAN|') for k in saved['used_candles']))
    def test_best_and_limit(self):
        b=self.bars()
        with patch.object(a.time,'time',return_value=self.now),self.setup_scan(b):
            original=a.pattern_analysis
            def scan(s,d,n):
                r=original(s,d,n); r['score']=80+a.SYMBOLS.index(s);return r
            with patch.object(a,'pattern_analysis',side_effect=scan):
                a.scan_pattern()
            self.assertEqual(next(iter(a.active.values()))['asset'],a.SYMBOLS[-1])
            a.active.clear(); a.scan_pattern(); self.assertFalse(a.active)
            a.used_candles.clear()
            a.pattern_breakdown['SOLO: SCANNER_15S · PIN_BAR|X|15']={'CORRECT':100}
            a.scan_pattern(); self.assertFalse(a.active)
    def test_tracker_contract(self):
        with patch.object(a,'started',True),patch.object(a.time,'time',return_value=self.now),self.setup_scan(self.bars()):
            a.scan_pattern()
            response=a.app.test_client().get('/api/v6/tracker?compact=1')
            self.assertEqual(response.status_code,200)
            data=response.get_json()
            self.assertEqual(data['mode'],'DEMO')
            self.assertEqual(data['pattern_scan_stats']['target'],100)
            self.assertEqual(len(data['pattern_signals']),5)
            self.assertEqual(sum(r['selected'] for r in data['pattern_signals']),1)
    def test_manual_scan_shared_dedup(self):
        with patch.object(a,'started',True),patch.object(a.time,'time',return_value=self.now),self.setup_scan(self.bars()):
            client=a.app.test_client()
            r=client.post('/api/pattern/scan')
            self.assertEqual(r.status_code,200)
            result=r.get_json()
            self.assertEqual(result['mode'],'DEMO')
            self.assertEqual(result['source'],'MANUAL')
            self.assertEqual(len(result['rows']),5)
            self.assertTrue(result['trade_id'])
            self.assertIsNone(a.scan_pattern()['trade_id'])
            self.assertEqual(len(a.active),1)
            self.assertIsNone(client.post('/api/pattern/scan').get_json()['trade_id'])
    def test_pattern_only_settlement(self):
        with patch.object(a.time,'time',return_value=self.now),self.setup_scan(self.bars()):
            a.scan_pattern()
        t=next(iter(a.active.values()))
        other=dict(t,id='elite-test',kind='ELITE');a.active[other['id']]=other
        a.ticks[t['asset']].append(dict(time=t['deadline'],price=t['entry']+.1))
        with patch.object(a.time,'time',return_value=t['deadline']+1):
            a.settle(pattern_only=True)
        self.assertIn('elite-test',a.active)
        self.assertEqual(a.pattern_scan_stats()['CORRECT'],1)
        self.assertEqual(a.elite_stats['CORRECT'],0)
    def test_checkpoint_only_when_store_missing(self):
        import base64,zlib,json
        alt=os.path.join(tmp.name,'restore-test.json')
        data={'history':[{'id':'checkpoint'}],'stats':{'CORRECT':7}}
        raw=base64.b64encode(zlib.compress(json.dumps(data).encode())).decode()
        with patch.object(a,'STORE',alt),patch.dict(os.environ,{'HJ_DEMO_CHECKPOINT':raw}):
            self.assertEqual(a.load_demo_store(),data)
            with open(alt,'w') as f:json.dump({'history':[]},f)
            self.assertEqual(a.load_demo_store(),{'history':[]})
        os.remove(alt)
    def test_sell_tie_invalid(self):
        for result,delta in [('CORRECT',-.1),('INCORRECT',.1),('TIE',0),('INVALID',None)]:
            self.now+=30
            with patch.object(a.time,'time',return_value=self.now),self.setup_scan(self.bars(-1)):
                a.scan_pattern(); t=next(iter(a.active.values()))
            if delta is not None:a.ticks[t['asset']].append(dict(time=t['deadline'],price=t['entry']+delta))
            with patch.object(a.time,'time',return_value=t['deadline']+11):a.settle()
            self.assertEqual(a.history[0]['result'],result)
        self.assertEqual(a.pattern_scan_stats()['completed'],4)
if __name__=='__main__':unittest.main()

