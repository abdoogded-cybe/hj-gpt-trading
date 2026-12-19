"""Independent, opt-in anonymous visitor analytics for HJ GPT Trading."""
import hashlib
import hmac
import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta
from html import escape
from zoneinfo import ZoneInfo

ZONE = ZoneInfo("Europe/Berlin")
SCHEMA = """
CREATE TABLE IF NOT EXISTS visitors (id TEXT PRIMARY KEY, first_seen REAL NOT NULL, last_seen REAL NOT NULL);
CREATE TABLE IF NOT EXISTS daily (day TEXT NOT NULL, id TEXT NOT NULL, visits INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(day,id));
CREATE TABLE IF NOT EXISTS page_views (id TEXT PRIMARY KEY, day TEXT NOT NULL);
"""

@contextmanager
def db(path):
    c = sqlite3.connect(path, timeout=2)
    try:
        c.executescript(SCHEMA)
        yield c
        c.commit()
    finally:
        c.close()

def day_at(now):
    return datetime.fromtimestamp(now, ZONE).date().isoformat()

def record(path, visitor, view, now):
    day = day_at(now)
    with db(path) as c:
        c.execute("INSERT INTO visitors VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET last_seen=MAX(last_seen, excluded.last_seen)", (visitor, now, now))
        c.execute("INSERT OR IGNORE INTO daily VALUES (?, ?, 0)", (day, visitor))
        # One page load per view ID, even when heartbeats retry or cross midnight.
        if c.execute("INSERT OR IGNORE INTO page_views VALUES (?, ?)", (view, day)).rowcount:
            c.execute("UPDATE daily SET visits=visits+1 WHERE day=? AND id=?", (day, visitor))

def stats(path, now):
    today = day_at(now)
    begin = (datetime.fromtimestamp(now, ZONE).date()-timedelta(days=13)).isoformat()
    with db(path) as c:
        total = c.execute("SELECT COUNT(*) FROM visitors").fetchone()[0]
        online = c.execute("SELECT COUNT(*) FROM visitors WHERE last_seen>=?", (now-90,)).fetchone()[0]
        first = c.execute("SELECT MIN(first_seen) FROM visitors").fetchone()[0]
        rows = c.execute("SELECT day, COUNT(*), SUM(visits) FROM daily WHERE day>=? GROUP BY day ORDER BY day DESC", (begin,)).fetchall()
        daily = {row[0]:row[1:] for row in rows}
        today_count, today_visits = daily.get(today, (0,0))
        result = []
        for i in range(14):
            day = (datetime.fromtimestamp(now, ZONE).date()-timedelta(days=i)).isoformat()
            result.append((day, *daily.get(day, (0,0))))
        return dict(total=total, online=online, today=today_count, visits=today_visits, first=first, days=result)

def valid_uuid(value):
    try:
        parsed = uuid.UUID(value)
        return parsed.version==4 and str(parsed)==value
    except (ValueError, TypeError, AttributeError):
        return False

def install_visitor_admin(app):
    from flask import Response, request, send_from_directory
    path = os.getenv("HJ_VISITOR_DB", os.path.join(app.instance_path, "visitors.sqlite3"))
    password = os.getenv("HJ_VISITOR_ADMIN_PASSWORD", "")
    admin_user = "admin"

    def private(response):
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Robots-Tag"] = "noindex, nofollow"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        return response

    @app.get("/visitor-analytics.js")
    def visitor_script():
        if len(password)<16:
            return Response("// Analytics disabled until configured.", mimetype="application/javascript")
        return send_from_directory(app.root_path, "visitor_analytics.js", max_age=0)

    @app.post("/api/visitor/heartbeat")
    def visitor_heartbeat():
        if len(password)<16:
            return private(Response(status=503))
        if request.headers.get("Sec-Fetch-Site") not in (None, "same-origin"):
            return private(Response(status=403))
        if request.content_length is None or request.content_length>512:
            return private(Response(status=400))
        data = request.get_json(silent=True)
        if not isinstance(data, dict) or not valid_uuid(data.get("visitor")) or not valid_uuid(data.get("view")):
            return private(Response(status=400))
        # The client supplies random identifiers only, never email, device fingerprint or IP.
        # Hash again before writing to disk.
        visitor = hashlib.sha256(("visitor:"+data["visitor"]).encode()).hexdigest()
        view = hashlib.sha256(("view:"+data["view"]).encode()).hexdigest()
        try:
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
            record(path, visitor, view, time.time())
        except (OSError, sqlite3.Error):
            return private(Response(status=503))
        return private(Response(status=204))

    @app.get("/admin/visitors")
    def visitor_admin():
        if len(password)<16:
            return private(Response("Visitor admin is not configured.", status=503))
        auth = request.authorization
        name = (auth.username or "") if auth and auth.type=="basic" else ""
        supplied = (auth.password or "") if auth and auth.type=="basic" else ""
        user_ok = hmac.compare_digest(name.encode(), admin_user.encode())
        pass_ok = hmac.compare_digest(supplied.encode(), password.encode())
        if not (user_ok and pass_ok):
            return private(Response("Authentication required.", status=401, headers={"WWW-Authenticate": 'Basic realm="HJ Visitor Admin", charset="UTF-8"'}))
        try:
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
            s = stats(path, time.time())
        except (OSError, sqlite3.Error):
            return private(Response("Analytics unavailable.", status=503))
        first = datetime.fromtimestamp(s["first"], ZONE).strftime("%d.%m.%Y %H:%M") if s["first"] else "لا يوجد بعد"
        updated = datetime.now(ZONE).strftime("%d.%m.%Y %H:%M:%S")
        cards = "".join(f'<div class="metric"><span>{label}</span><strong>{s[key]}</strong></div>' for label,key in (("متصلون الآن","online"),("زوار اليوم","today"),("إجمالي المتصفحات","total"),("زيارات اليوم","visits")))
        rows = "".join(f"<tr><td>{escape(day)}</td><td>{unique}</td><td>{visits}</td></tr>" for day,unique,visits in s["days"])
        page = f"""<!doctype html><html lang="ar" dir="rtl"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><meta http-equiv="refresh" content="30"><title>HJ GPT Trading | إدارة الزوار</title><style>
*{{box-sizing:border-box}}body{{margin:0;background:#0c1320;color:#e8eef8;font:16px system-ui,Arial,sans-serif}}main{{max-width:980px;margin:auto;padding:28px 18px}}h1{{font-size:clamp(23px,4vw,36px);margin:8px 0}}p{{color:#a7b6c8;line-height:1.75}}.mark{{color:#80e6af;font-weight:650}}.cards{{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin:24px 0}}.metric{{background:#162234;border:1px solid #29394e;padding:22px;border-radius:14px}}.metric span{{color:#aec0d2}}.metric strong{{display:block;font-size:38px;margin-top:8px;font-variant-numeric:tabular-nums}}.metric:first-child strong{{color:#80e6af}}table{{width:100%;border-collapse:collapse;background:#162234;border-radius:12px;overflow:hidden}}th,td{{padding:13px;text-align:right;border-bottom:1px solid #29394e}}th{{color:#aec0d2}}a{{color:#80e6af}}small{{color:#a7b6c8}}</style><main><div class="mark">HJ GPT Trading</div><h1>إحصائيات الزوار</h1><p>آخر تحديث: {updated} — توقيت ألمانيا · تحديث كل 30 ثانية</p><div class="cards">{cards}</div><h2>آخر 14 يوم</h2><table><thead><tr><th>التاريخ</th><th>زوار فريدون</th><th>مرات فتح الصفحة</th></tr></thead><tbody>{rows}</tbody></table><p>بداية السجل: {first}. الإحصائيات تخص المتصفحات التي وافقت على الإحصائيات المجهولة، وليست عدداً مؤكداً للأشخاص. المتصل الآن هو متصفح أرسل نبضة خلال آخر 90 ثانية. الحفظ المحلي قد يُفقد إذا لم يكن المسار على قرص دائم.</p><a href="/">العودة للبوت</a></main></html>"""
        response = private(Response(page, mimetype="text/html"))
        response.headers["Content-Security-Policy"] = "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'"
        return response
