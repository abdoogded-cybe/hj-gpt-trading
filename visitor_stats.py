"""Aggregate visit sessions only; no IP, user agent, cookies or device fingerprints."""
import hashlib
import os
import sqlite3
import time
from datetime import datetime
from zoneinfo import ZoneInfo

ACTIVE_WINDOW=70
SESSION_RETENTION=24*3600
DB_PATH=os.environ.get('HJ_VISITOR_DB','visitor_counts.sqlite3')

def record_visit(token, now=None, db_path=None):
    if not isinstance(token,str) or len(token)!=32 or any(ch not in '0123456789abcdef' for ch in token):
        raise ValueError('Invalid anonymous session')
    now=time.time() if now is None else float(now)
    day=datetime.fromtimestamp(now,ZoneInfo('Europe/Berlin')).date().isoformat()
    key=hashlib.sha256(token.encode('ascii')).hexdigest()
    db_path=db_path or DB_PATH
    with sqlite3.connect(db_path,timeout=5) as conn:
        conn.execute('CREATE TABLE IF NOT EXISTS visit_sessions (id TEXT PRIMARY KEY, last_seen REAL NOT NULL, last_day TEXT NOT NULL)')
        conn.execute('CREATE TABLE IF NOT EXISTS visit_totals (id INTEGER PRIMARY KEY CHECK(id=1), total INTEGER NOT NULL)')
        conn.execute('CREATE TABLE IF NOT EXISTS visit_days (day TEXT PRIMARY KEY, total INTEGER NOT NULL)')
        conn.execute('BEGIN IMMEDIATE')
        conn.execute('INSERT OR IGNORE INTO visit_totals VALUES (1,0)')
        conn.execute('DELETE FROM visit_sessions WHERE last_seen < ?', (now-SESSION_RETENTION,))
        row=conn.execute('SELECT last_day FROM visit_sessions WHERE id=?',(key,)).fetchone()
        if row is None:
            conn.execute('INSERT INTO visit_sessions VALUES (?,?,?)',(key,now,day))
            conn.execute('UPDATE visit_totals SET total=total+1 WHERE id=1')
        else:
            conn.execute('UPDATE visit_sessions SET last_seen=?,last_day=? WHERE id=?',(now,day,key))
        if row is None or row[0]!=day:
            conn.execute('INSERT INTO visit_days VALUES (?,1) ON CONFLICT(day) DO UPDATE SET total=total+1',(day,))
        total=conn.execute('SELECT total FROM visit_totals WHERE id=1').fetchone()[0]
        today=conn.execute('SELECT total FROM visit_days WHERE day=?',(day,)).fetchone()
        active=conn.execute('SELECT COUNT(*) FROM visit_sessions WHERE last_seen>=?',(now-ACTIVE_WINDOW,)).fetchone()[0]
        return dict(total=total,today=today[0] if today else 0,active=active)
