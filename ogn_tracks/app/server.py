"""OGN Track Recorder: stores glider positions from the Open Glider Network
APRS feed in SQLite and serves them over a small HTTP API.

Stdlib only, so the add-on needs nothing beyond python3.
"""
import gzip, json, math, os, re, socket, sqlite3, ssl, threading, time, traceback
import urllib.request
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

VERSION = "0.2.2"
OPTS_FILE = os.environ.get("OGN_OPTIONS", "/data/options.json")
DATA = os.environ.get("OGN_DATA", "/data")
APRS_HOST = os.environ.get("OGN_APRS_HOST", "aprs.glidernet.org")
APRS_PORT = int(os.environ.get("OGN_APRS_PORT", "14580"))
DDB_URL = os.environ.get("OGN_DDB_URL", "https://ddb.glidernet.org/download/?j=1&t=1")
HTTP_PORT = int(os.environ.get("OGN_HTTP_PORT", "8099"))
DB = os.path.join(DATA, "tracks.db")

DEFAULTS = {"regions": ["-23.43,18.27,500", "51.0,4.8,300"], "aircraft_types": [1, 2],
            "min_interval_s": 4, "retention_days": 30, "cors_origin": "*",
            "ssl": False, "certfile": "fullchain.pem", "keyfile": "privkey.pem",
            "convek_key": "", "convek_region": "de", "convek_bbox": "5.25,7.0,50.2,52.6",
            "convek_fields": ["wstar_ms", "cloudbase_agl_ft", "convergence_ms"],
            "convek_times_utc": ["10:00", "12:00", "14:00"], "convek_refresh_utc": ["05:30", "10:30"]}


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


def load_opts():
    o = dict(DEFAULTS)
    try:
        with open(OPTS_FILE) as f:
            o.update(json.load(f))
    except FileNotFoundError:
        log("no options file, using defaults")
    regs = []
    for r in o["regions"]:
        la, lo, km = (float(x) for x in str(r).split(","))
        regs.append((la, lo, km))
    o["regions"] = regs
    o["aircraft_types"] = set(int(x) for x in o["aircraft_types"])
    return o


OPT = load_opts()
STATE = {"connected": False, "since": None, "lines": 0, "positions": 0, "stored": 0,
         "last_rx": None, "ddb_devices": 0, "errors": 0}

# ---------------- storage ----------------

def db_connect():
    c = sqlite3.connect(DB, timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    return c


def db_init():
    os.makedirs(DATA, exist_ok=True)
    c = db_connect()
    c.executescript("""
    CREATE TABLE IF NOT EXISTS pts(dev TEXT NOT NULL, t INTEGER NOT NULL, lat INTEGER NOT NULL,
        lon INTEGER NOT NULL, alt INTEGER NOT NULL, PRIMARY KEY(dev, t)) WITHOUT ROWID;
    CREATE INDEX IF NOT EXISTS pts_t ON pts(t);
    CREATE TABLE IF NOT EXISTS ac(dev TEXT PRIMARY KEY, typ INTEGER, last INTEGER);
    CREATE TABLE IF NOT EXISTS ddb(dev TEXT PRIMARY KEY, reg TEXT, cn TEXT, model TEXT,
        tracked INTEGER, identified INTEGER);
    """)
    c.commit()
    c.close()


BUF, BUF_LOCK = [], threading.Lock()
ACT = {}          # dev -> type (pending upsert)
LAST = {}         # dev -> (t, lat, lon) last stored
NOTRACK = set()   # devices that opted out in the DDB
DDB = {}          # dev -> (reg, cn, model, identified)


def flusher():
    c = db_connect()
    last_purge = 0
    while True:
        time.sleep(15)
        try:
            with BUF_LOCK:
                rows, BUF[:] = BUF[:], []
                acs = dict(ACT)
                ACT.clear()
            if rows:
                c.executemany("INSERT OR IGNORE INTO pts VALUES(?,?,?,?,?)", rows)
                STATE["stored"] += len(rows)
            if acs:
                now = int(time.time() * 1000)
                c.executemany("INSERT INTO ac VALUES(?,?,?) ON CONFLICT(dev) DO UPDATE SET typ=excluded.typ,last=excluded.last",
                              [(d, ty, now) for d, ty in acs.items()])
            c.commit()
            if time.time() - last_purge > 3600:
                cut = int((time.time() - OPT["retention_days"] * 86400) * 1000)
                n = c.execute("DELETE FROM pts WHERE t<?", (cut,)).rowcount
                c.commit()
                if n:
                    log(f"retention: removed {n} old points")
                last_purge = time.time()
        except Exception:
            STATE["errors"] += 1
            traceback.print_exc()

# ---------------- OGN device database ----------------

def ddb_loop():
    while True:
        try:
            with urllib.request.urlopen(DDB_URL, timeout=60) as r:
                d = json.load(r)
            rows = []
            for x in d.get("devices", []):
                dev = x.get("device_id", "").upper()
                if not dev:
                    continue
                rows.append((dev, x.get("registration", ""), x.get("cn", ""), x.get("aircraft_model", ""),
                             1 if x.get("tracked", "Y") == "Y" else 0, 1 if x.get("identified", "Y") == "Y" else 0))
            c = db_connect()
            c.execute("DELETE FROM ddb")
            c.executemany("INSERT OR REPLACE INTO ddb VALUES(?,?,?,?,?,?)", rows)
            c.commit()
            c.close()
            ddb_reload()
            log(f"device database: {len(rows)} devices")
            time.sleep(86400)
        except Exception as e:
            log("device database download failed:", e)
            ddb_reload()
            time.sleep(1800)


def ddb_reload():
    c = db_connect()
    nt, dd = set(), {}
    for dev, reg, cn, model, tr, ide in c.execute("SELECT * FROM ddb"):
        if not tr:
            nt.add(dev)
        dd[dev] = (reg, cn, model, ide)
    c.close()
    NOTRACK.clear(); NOTRACK.update(nt)
    DDB.clear(); DDB.update(dd)
    STATE["ddb_devices"] = len(dd)

# ---------------- APRS ----------------

POS = re.compile(r"^([A-Za-z0-9-]+)>([A-Za-z0-9-]+),[^:]*:[/@](\d{6})h(\d{2})(\d{2}\.\d{2})([NS]).(\d{3})(\d{2}\.\d{2})([EW]).(?:(\d{3})/(\d{3}))?/A=(-?\d{6})(.*)$")
IDT = re.compile(r"\bid([0-9A-Fa-f]{2})([0-9A-Fa-f]{6})\b")
PREC = re.compile(r"!W(\d)(\d)!")
CLIMB = re.compile(r"([+-]\d+)fpm")


def parse(line):
    """Return (dev, t_ms, lat, lon, alt_m, type, track, speed_kmh, climb_ms) or None."""
    m = POS.match(line)
    if not m:
        return None
    rest = m.group(13)
    idm = IDT.search(rest)
    if not idm:
        return None
    flags = int(idm.group(1), 16)
    if flags & 0x40:            # no-tracking flag set by the pilot
        return None
    dev = idm.group(2).upper()
    typ = (flags >> 2) & 0x0F
    lam, lom = float(m.group(5)), float(m.group(8))
    p = PREC.search(rest)
    if p:
        lam += int(p.group(1)) / 1000
        lom += int(p.group(2)) / 1000
    lat = int(m.group(4)) + lam / 60
    lon = int(m.group(7)) + lom / 60
    if m.group(6) == "S":
        lat = -lat
    if m.group(9) == "W":
        lon = -lon
    hh, mm, ss = int(m.group(3)[:2]), int(m.group(3)[2:4]), int(m.group(3)[4:])
    now = time.time()
    day = int(now // 86400) * 86400
    t = day + hh * 3600 + mm * 60 + ss
    if t > now + 3600:
        t -= 86400
    elif t < now - 23 * 3600:
        t += 86400
    alt = int(m.group(12)) * 0.3048
    trk = int(m.group(10)) if m.group(10) else 0
    spd = int(m.group(11)) * 1.852 if m.group(11) else 0
    cl = CLIMB.search(rest)
    climb = int(cl.group(1)) * 0.00508 if cl else 0.0
    return dev, int(t * 1000), lat, lon, alt, typ, trk, spd, climb


def in_regions(lat, lon):
    for la, lo, km in OPT["regions"]:
        if hav(lat, lon, la, lo) <= km:
            return True
    return False


def hav(a, b, c, d):
    r = math.pi / 180
    s = math.sin((c - a) * r / 2) ** 2 + math.cos(a * r) * math.cos(c * r) * math.sin((d - b) * r / 2) ** 2
    return 12742 * math.asin(math.sqrt(s))


def handle(line):
    STATE["lines"] += 1
    if line.startswith("#"):
        return
    p = parse(line)
    if not p:
        return
    dev, t, lat, lon, alt, typ, trk, spd, climb = p
    STATE["positions"] += 1
    STATE["last_rx"] = int(time.time() * 1000)
    if typ not in OPT["aircraft_types"] or dev in NOTRACK:
        return
    if not in_regions(lat, lon):
        return
    la, lo = round(lat * 1e5), round(lon * 1e5)
    l = LAST.get(dev)
    if l and (t - l[0] < OPT["min_interval_s"] * 1000 or (l[1] == la and l[2] == lo)):
        return
    LAST[dev] = (t, la, lo)
    with BUF_LOCK:
        BUF.append((dev, t, la, lo, round(alt)))
        ACT[dev] = typ


def aprs_loop():
    flt = " ".join(f"r/{la:.3f}/{lo:.3f}/{km:.0f}" for la, lo, km in OPT["regions"])
    delay = 5
    while True:
        try:
            log(f"connecting to {APRS_HOST}:{APRS_PORT} filter {flt}")
            s = socket.create_connection((APRS_HOST, APRS_PORT), timeout=60)
            call = f"HAOGN{os.getpid() % 10000:04d}"
            s.sendall(f"user {call} pass -1 vers ogn-ha-tracks {VERSION} filter {flt}\r\n".encode())
            STATE["connected"], STATE["since"] = True, int(time.time() * 1000)
            delay = 5
            f = s.makefile("rb")
            last_ka = time.time()
            s.settimeout(90)
            for raw in f:
                handle(raw.decode("latin-1").rstrip("\r\n"))
                if time.time() - last_ka > 240:
                    s.sendall(b"#keepalive\r\n")
                    last_ka = time.time()
            log("APRS connection closed")
        except Exception as e:
            log("APRS error:", e)
        STATE["connected"] = False
        time.sleep(delay)
        delay = min(delay * 2, 300)

# ---------------- HTTP API ----------------

def qint(q, k, d=None):
    v = q.get(k, [None])[0]
    try:
        return int(float(v)) if v is not None else d
    except ValueError:
        return d


def track_query(c, devs, frm, to, since, step):
    out = {}
    for dev in devs:
        rows = c.execute("SELECT t,lat,lon,alt FROM pts WHERE dev=? AND t>=? AND t<=? AND t>? ORDER BY t",
                         (dev, frm, to, since)).fetchall()
        if not rows:
            continue
        pts, lt = [], -10 ** 15
        for i, (t, la, lo, al) in enumerate(rows):
            if step and t - lt < step * 1000 and i != len(rows) - 1:
                continue
            pts.append([t, la / 1e5, lo / 1e5, al])
            lt = t
        typ = c.execute("SELECT typ FROM ac WHERE dev=?", (dev,)).fetchone()
        d = DDB.get(dev)
        rec = {"y": typ[0] if typ else None, "p": pts}
        if d and d[3]:
            rec.update(r=d[0], c=d[1], m=d[2])
        out[dev] = rec
    return out


def igc(dev, rec):
    lines = ["AXXXOGNTRK", f"HFDTE{time.strftime('%d%m%y', time.gmtime(rec['p'][0][0] / 1000))}",
             f"HFGIDGLIDERID:{rec.get('r', dev)}", f"HFCIDCOMPETITIONID:{rec.get('c', '')}",
             "HFFTYFRTYPE:OGN live tracking (not a flight recorder)", f"LOGNDEVICE{dev}"]
    for t, la, lo, al in rec["p"]:
        tm = time.gmtime(t / 1000)
        a, o = abs(la), abs(lo)
        lam = round((a - int(a)) * 60000)
        lom = round((o - int(o)) * 60000)
        lines.append(f"B{tm.tm_hour:02d}{tm.tm_min:02d}{tm.tm_sec:02d}{int(a):02d}{lam:05d}{'N' if la >= 0 else 'S'}"
                     f"{int(o):03d}{lom:05d}{'E' if lo >= 0 else 'W'}A{max(al, 0):05d}{max(al, 0):05d}")
    return "\r\n".join(lines) + "\r\n"


STATUS_HTML = """<!doctype html><meta name=viewport content="width=device-width"><title>OGN Track Recorder</title>
<style>body{font:15px system-ui;margin:2em;max-width:40em}td{padding:.2em 1em .2em 0}</style>
<h1>OGN Track Recorder</h1><table id=t></table>
<script>fetch('api/status').then(r=>r.json()).then(s=>{document.getElementById('t').innerHTML=Object.entries(s).map(([k,v])=>`<tr><td>${k}<td>${typeof v==='object'?JSON.stringify(v):v}`).join('')})</script>"""


class H(BaseHTTPRequestHandler):
    server_version = "ogn-tracks/" + VERSION

    def log_message(self, *a):
        pass

    def send(self, code, body, ctype="application/json", extra=None):
        if isinstance(body, (dict, list)):
            body = json.dumps(body, separators=(",", ":"))
        if isinstance(body, str):
            body = body.encode()
        gz = "gzip" in self.headers.get("Accept-Encoding", "") and len(body) > 1000
        if gz:
            body = gzip.compress(body, 5)
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Access-Control-Allow-Origin", OPT["cors_origin"])
        self.send_header("Cache-Control", "no-store")
        if gz:
            self.send_header("Content-Encoding", "gzip")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", OPT["cors_origin"])
        self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
        self.send_header("Access-Control-Max-Age", "86400")
        self.end_headers()

    def do_GET(self):
        try:
            u = urlparse(self.path)
            q = parse_qs(u.query)
            path = u.path.rstrip("/") or "/"
            now = int(time.time() * 1000)
            frm, to, since = qint(q, "from", now - 86400000), qint(q, "to", now + 3600000), qint(q, "since", -1)
            step = qint(q, "step", 0)
            if path == "/":
                return self.send(200, STATUS_HTML, "text/html; charset=utf-8")
            c = db_connect()
            try:
                if path == "/api/status":
                    day0 = now - 86400000
                    n_ac, n_pts = c.execute("SELECT COUNT(DISTINCT dev), COUNT(*) FROM pts WHERE t>?", (day0,)).fetchone()
                    return self.send(200, dict(STATE, ok=True, version=VERSION, now=now,
                                               regions=[list(r) for r in OPT["regions"]],
                                               aircraft_24h=n_ac, points_24h=n_pts,
                                               db_mb=round(os.path.getsize(DB) / 1e6, 1) if os.path.exists(DB) else 0))
                if path == "/api/convek":
                    with CVK_LOCK:
                        return self.send(200, CVK if CVK.get("fields") else {"ok": False, "errors": CVK.get("errors", []), "bbox": OPT["convek_bbox"],
                                                                             "reason": "no forecast yet" if OPT["convek_key"] else "no API key configured"})
                if path == "/api/tracks":
                    ids = [x.strip().upper() for x in q.get("ids", [""])[0].split(",") if x.strip()]
                    if not ids:
                        rows = c.execute("SELECT DISTINCT dev FROM pts WHERE t>=? AND t<=?", (max(frm, since), to)).fetchall()
                        ids = [r[0] for r in rows]
                    ids = ids[:300]
                    bb = q.get("bbox", [None])[0]
                    out = track_query(c, ids, frm, to, since, step)
                    if bb:
                        s, w, n, e = (float(x) for x in bb.split(","))
                        out = {k: v for k, v in out.items() if any(s <= p[1] <= n and w <= p[2] <= e for p in v["p"])}
                    return self.send(200, {"now": now, "ac": out})
                m = re.match(r"^/api/(track|igc)/([0-9A-Fa-f]{6})$", path)
                if m:
                    dev = m.group(2).upper()
                    out = track_query(c, [dev], frm, to, since, step)
                    if m.group(1) == "track":
                        return self.send(200, {"now": now, "ac": out})
                    if dev not in out:
                        return self.send(404, {"error": "no track"})
                    return self.send(200, igc(dev, out[dev]), "text/plain",
                                     {"Content-Disposition": f'attachment; filename="{dev}.igc"'})
                return self.send(404, {"error": "not found"})
            finally:
                c.close()
        except Exception as e:
            traceback.print_exc()
            try:
                self.send(500, {"error": str(e)})
            except Exception:
                pass


# ---------------- Convek soaring forecast (optional) ----------------
CVK_FILE = os.path.join(DATA, "convek.json")
CVK = {"ok": False}
CVK_LOCK = threading.Lock()
RND = {"wstar_ms": 1, "convergence_ms": 2, "cloudbase_agl_ft": -1, "cloudbase_msl_m": -1, "boundary_layer_m": -1}


def cvk_get(params):
    url = "https://api.convek.dev/v1/grid?" + "&".join(f"{k}={v}" for k, v in params.items())
    req = urllib.request.Request(url, headers={"Authorization": "Bearer " + OPT["convek_key"], "User-Agent": "glidar-ogn-tracks/" + VERSION})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        try:
            body = json.loads(e.read().decode())
            msg = body.get("message") or body.get("error") or str(body)
        except Exception:
            msg = ""
        raise RuntimeError(f"HTTP {e.code} {msg}".strip()) from None


def cvk_fetch(slot):
    w, e, s_, n = (x.strip() for x in OPT["convek_bbox"].split(","))
    day = time.strftime("%Y-%m-%d", time.gmtime())
    sandbox = OPT["convek_key"].startswith("cvk_sandbox_")
    if sandbox:   # sandbox keys only serve a few archived days: ask once which ones and use the first
        try:
            cvk_get(dict(region=OPT["convek_region"], resolution="4km", field="wstar_ms", date=day, time="12:00",
                         west=w, east=e, south=s_, north=n))
        except Exception as ex:
            m = re.search(r"Available dates: (\d{4}-\d{2}-\d{2})", str(ex))
            if m:
                day = m.group(1)
    out = {"ok": True, "slot": slot, "fetched": int(time.time() * 1000), "date": day, "region": OPT["convek_region"],
           "sandbox": sandbox, "fields": {}, "errors": []}
    for f in OPT["convek_fields"]:
        for t in OPT["convek_times_utc"]:
            try:
                g = cvk_get(dict(region=OPT["convek_region"], resolution="4km", field=f, date=day, time=t,
                                 west=w, east=e, south=s_, north=n))
            except Exception as ex:
                out["errors"].append(f"{f} {t}: {ex}")
                log("convek", f, t, ex)
                if "HTTP 4" in str(ex):   # request problem (bounds, key, quota): stop, don't burn the daily quota
                    out["ok"] = False
                    return out
                continue
            if "lat" not in out:
                out["lat"] = [[round(v, 4) for v in row] for row in g.get("grid_lat", [])]
                out["lon"] = [[round(v, 4) for v in row] for row in g.get("grid_lon", [])]
                out["model"] = g.get("rasp_model")
            d = RND.get(f, 2)
            data = [[(None if v is None else (round(v, d) if isinstance(v, (int, float)) and d >= 0 else (int(round(v, d)) if isinstance(v, (int, float)) else v))) for v in row] for row in g.get("data", [])]
            fo = out["fields"].setdefault(f, {"units": g.get("units"), "t": {}})
            fo["t"][g.get("valid_time", t)] = data
    out["ok"] = bool(out["fields"])
    return out


def convek_loop():
    global CVK
    try:
        with open(CVK_FILE) as fh:
            CVK = json.load(fh)
    except Exception:
        pass
    if not OPT["convek_key"]:
        log("convek: no API key set, forecast disabled")
        return
    per = len(OPT["convek_fields"]) * len(OPT["convek_times_utc"])
    if per * len(OPT["convek_refresh_utc"]) > 25:
        log(f"convek: {per * len(OPT['convek_refresh_utc'])} requests/day exceeds the free 25; using only the first refresh time")
        OPT["convek_refresh_utc"] = OPT["convek_refresh_utc"][:1]
    while True:
        now = time.gmtime()
        hm = time.strftime("%H:%M", now)
        due = [r for r in sorted(OPT["convek_refresh_utc"]) if r <= hm]
        slot = time.strftime("%Y-%m-%d ", now) + (due[-1] if due else "prev")
        if due and CVK.get("slot") != slot:
            log("convek: fetching", slot)
            res = cvk_fetch(slot)
            if res["ok"]:
                with CVK_LOCK:
                    CVK = res
                with open(CVK_FILE, "w") as fh:
                    json.dump(res, fh, separators=(",", ":"))
                log(f"convek: ok, {sum(len(v['t']) for v in res['fields'].values())} grids, {len(res['errors'])} errors")
            else:
                with CVK_LOCK:
                    CVK = dict(CVK, slot=slot, errors=res["errors"])
        time.sleep(120)


def main():
    log(f"OGN Track Recorder {VERSION}; regions {OPT['regions']}; types {sorted(OPT['aircraft_types'])}")
    db_init()
    ddb_reload()
    for fn in (flusher, ddb_loop, aprs_loop, convek_loop):
        threading.Thread(target=fn, daemon=True).start()
    srv = ThreadingHTTPServer(("0.0.0.0", HTTP_PORT), H)
    if OPT["ssl"]:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(os.path.join("/ssl", OPT["certfile"]), os.path.join("/ssl", OPT["keyfile"]))
        srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    log(f"HTTP{'S' if OPT['ssl'] else ''} API on port {HTTP_PORT}")
    srv.serve_forever()


if __name__ == "__main__":
    main()
