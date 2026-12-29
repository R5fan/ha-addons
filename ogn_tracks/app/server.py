"""OGN Track Recorder: stores glider positions from the Open Glider Network
APRS feed in SQLite and serves them over a small HTTP API.

Stdlib only, so the add-on needs nothing beyond python3.
"""
import base64, bisect, calendar, gzip, hashlib, json, math, os, queue, re, resource, socket, sqlite3, ssl, struct, sys, threading, time, traceback, zlib
import xml.etree.ElementTree as ET
try:
    import numpy as np
except Exception:
    np = None
try:
    import sat as SAT          # needs numpy and Pillow; without them Glidar loads clouds straight from EUMETSAT
except Exception as _e:
    SAT = None
    _SAT_ERR = str(_e)
try:
    import netto as NETTO     # netto map, also numpy and Pillow
except Exception:
    NETTO = None
try:
    import heat as HEAT       # thermal heatmap, added up here; needs numpy
except Exception:
    HEAT = None
import photo as PHOTO       # hi-res photo tiles kept on this server
import urllib.request
import urllib.error
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

VERSION = "0.9.75"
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
            "convek_times_utc": ["10:00", "12:00", "14:00"], "convek_refresh_utc": ["05:30", "10:30"],
            "mapshare": [], "mapshare_poll_s": 120, "mapshare_max": 50,
            "ha_sensors": True, "snapshots": True, "glidar_url": "https://glidar.org",
            "adsb": True, "adsb_poll_s": 30, "adsb_key": "", "phone": True, "phone_key": "", "admin_key": "", "receiver": True, "receiver_url": "", "adsb_url": "https://api.adsb.lol/v2/point/{lat}/{lon}/{nm}",
            "sat": True, "sat_regions": ["-23.43,18.27,650", "50.8,4.6,330"], "photo": True, "photo_max_mb": 4000}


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
         "last_rx": None, "ddb_devices": 0, "errors": 0,
         "adsb_polls": 0, "adsb_points": 0, "adsb_gliders_now": 0, "adsb_error": None,
         "receiver_ok": False, "receiver_aircraft": 0, "receiver_t": None, "receiver_error": None}

# ---------------- storage ----------------

def db_connect():
    c = sqlite3.connect(DB, timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    return c


# A small pool of shared connections for the web API and the background jobs. Opening and closing a
# connection per request leaks file descriptors: SQLite keeps the descriptor of a closed connection
# open while another connection in the process holds a lock on the same file, and with the recorder's
# long-lived connections that is always the case. The pool also caps how many requests query at once.
POOL_N = 8
POOL = queue.LifoQueue()
POOL_MADE = [0]
POOL_LOCK = threading.Lock()


def pool_get(wait=30):
    try:
        return POOL.get_nowait()
    except queue.Empty:
        pass
    with POOL_LOCK:
        if POOL_MADE[0] < POOL_N:
            POOL_MADE[0] += 1
            make = True
        else:
            make = False
    if make:
        try:
            c = sqlite3.connect(DB, timeout=30, check_same_thread=False)
            c.execute("PRAGMA synchronous=NORMAL")
            return c
        except Exception:
            with POOL_LOCK:
                POOL_MADE[0] -= 1
            raise
    return POOL.get(timeout=wait)


def pool_put(c):
    try:
        if c.in_transaction:
            c.rollback()
        POOL.put(c)
    except Exception:
        try:
            c.close()
        except Exception:
            pass
        with POOL_LOCK:
            POOL_MADE[0] -= 1


def db_init():
    os.makedirs(DATA, exist_ok=True)
    c = db_connect()
    c.executescript("""
    CREATE TABLE IF NOT EXISTS pts(dev TEXT NOT NULL, t INTEGER NOT NULL, lat INTEGER NOT NULL,
        lon INTEGER NOT NULL, alt INTEGER NOT NULL, PRIMARY KEY(dev, t)) WITHOUT ROWID;
    CREATE INDEX IF NOT EXISTS pts_t ON pts(t);
    CREATE TABLE IF NOT EXISTS ac(dev TEXT PRIMARY KEY, typ INTEGER, last INTEGER);
    CREATE TABLE IF NOT EXISTS adsb_alias(hx TEXT PRIMARY KEY, dev TEXT);
    CREATE TABLE IF NOT EXISTS ddb(dev TEXT PRIMARY KEY, reg TEXT, cn TEXT, model TEXT,
        tracked INTEGER, identified INTEGER);
    CREATE TABLE IF NOT EXISTS stat_days(day TEXT PRIMARY KEY, flights INTEGER, done INTEGER);
    CREATE TABLE IF NOT EXISTS stat_climbs(day TEXT, fh TEXT, ph TEXT, t INTEGER, lat REAL, lon REAL,
        a0 INTEGER, a1 INTEGER, rate REAL, gain INTEGER, dur INTEGER, we REAL, wn REAL);
    CREATE INDEX IF NOT EXISTS stat_climbs_ll ON stat_climbs(lat, lon);
    CREATE INDEX IF NOT EXISTS stat_climbs_day ON stat_climbs(day);
    CREATE TABLE IF NOT EXISTS stat_visits(day TEXT, ci INTEGER, cj INTEGER, n INTEGER, PRIMARY KEY(day, ci, cj));
    CREATE TABLE IF NOT EXISTS stat_vis2(day TEXT, ci INTEGER, cj INTEGER, m INTEGER, n INTEGER, PRIMARY KEY(day, ci, cj, m));
    CREATE TABLE IF NOT EXISTS shares(name TEXT PRIMARY KEY, pw TEXT, dev TEXT, label TEXT, model TEXT,
        added INTEGER, last_t INTEGER, last_poll INTEGER, err TEXT);
    CREATE TABLE IF NOT EXISTS phones(id TEXT PRIMARY KEY, dev TEXT, label TEXT, first INTEGER, last_t INTEGER, n INTEGER);
    """)
    # where each position came from (0 OGN, 1 ADS-B transponder, 2 Traccar/phone, 3 inReach/SPOT), for the glider card
    if "src" not in [r[1] for r in c.execute("PRAGMA table_info(pts)")]:
        c.execute("ALTER TABLE pts ADD COLUMN src INTEGER NOT NULL DEFAULT 0")
        c.commit()
    # 0.5.0: visits gained local half-hour masks. Recompute days whose points are still stored,
    # keep older days as all-day only (m=0).
    if c.execute("SELECT 1 FROM stat_visits LIMIT 1").fetchone():
        for (day,) in c.execute("SELECT DISTINCT day FROM stat_visits").fetchall():
            t0 = calendar.timegm(time.strptime(day, "%Y-%m-%d")) * 1000
            if c.execute("SELECT 1 FROM pts WHERE t>=? AND t<? LIMIT 1", (t0, t0 + 86400000)).fetchone():
                c.execute("DELETE FROM stat_days WHERE day=?", (day,))
            else:
                c.execute("INSERT OR REPLACE INTO stat_vis2 SELECT day,ci,cj,0,n FROM stat_visits WHERE day=?", (day,))
        c.execute("DELETE FROM stat_visits")
    try:
        c.execute("ALTER TABLE shares ADD COLUMN reg TEXT")    # 0.8.0: glider registration a tracker belongs to
    except sqlite3.OperationalError:
        pass
    try:
        c.execute("ALTER TABLE shares ADD COLUMN tok TEXT")    # 0.8.1: lets the browser that added a tracker remove it again
    except sqlite3.OperationalError:
        pass
    for col in ("pilot TEXT", "hide INTEGER"):    # 0.9.67: who really flies with it (instead of the name on the Garmin page), and no name at all
        try:
            c.execute("ALTER TABLE shares ADD COLUMN " + col)
        except sqlite3.OperationalError:
            pass
    try:
        c.execute("ALTER TABLE ddb ADD COLUMN atype INTEGER")   # 0.6.0: aircraft type, to recognise gliders in ADS-B
    except sqlite3.OperationalError:
        pass
    c.commit()
    c.close()


def tz_off(t, lat):
    """Local UTC offset in seconds: Namibia UTC+2, Europe CET/CEST (last Sunday of March/October, 01:00 UTC)."""
    if lat < 0:
        return 7200
    y = time.gmtime(t).tm_year
    def last_sun(m):
        d = calendar.timegm((y, m, 31, 1, 0, 0, 0, 0, 0))
        return d - ((time.gmtime(d).tm_wday + 1) % 7) * 86400
    return 7200 if last_sun(3) <= t < last_sun(10) else 3600


BUF, BUF_LOCK = [], threading.Lock()
ACT = {}          # dev -> type (pending upsert)
LAST = {}         # dev -> (t, lat, lon) last stored
LASTALT = {}      # dev -> altitude (m) of that last OGN position
NOTRACK = set()   # devices that opted out in the DDB
DDB = {}          # dev -> (reg, cn, model, identified)
GLIDERS = set()   # devices the DDB lists as glider / motor glider (aircraft_type 1)
NONGL = set()     # devices the DDB lists as something else (plane, ultralight, helicopter, drone, other)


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
                c.executemany("INSERT OR IGNORE INTO pts(dev,t,lat,lon,alt,src) VALUES(?,?,?,?,?,?)", [r if len(r) == 6 else r + (0,) for r in rows])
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
                try:
                    at = int(x.get("aircraft_type") or 0)
                except (TypeError, ValueError):
                    at = 0
                rows.append((dev, x.get("registration", ""), x.get("cn", ""), x.get("aircraft_model", ""),
                             1 if x.get("tracked", "Y") == "Y" else 0, 1 if x.get("identified", "Y") == "Y" else 0, at))
            c = pool_get()
            try:
                c.execute("DELETE FROM ddb")
                c.executemany("INSERT OR REPLACE INTO ddb(dev,reg,cn,model,tracked,identified,atype) VALUES(?,?,?,?,?,?,?)", rows)
                c.commit()
            finally:
                pool_put(c)
            ddb_reload()
            log(f"device database: {len(rows)} devices")
            time.sleep(86400)
        except Exception as e:
            log("device database download failed:", e)
            ddb_reload()
            time.sleep(1800)


def ddb_reload():
    c = pool_get()
    nt, dd, gl, ng = set(), {}, set(), set()
    try:
        for dev, reg, cn, model, tr, ide, at in c.execute("SELECT dev,reg,cn,model,tracked,identified,atype FROM ddb").fetchall():
            if not tr:
                nt.add(dev)
            if at == 1:
                gl.add(dev)
            elif at and at > 1:
                ng.add(dev)
            dd[dev] = (reg, cn, model, ide)
    finally:
        pool_put(c)
    NOTRACK.clear(); NOTRACK.update(nt)
    DDB.clear(); DDB.update(dd)
    GLIDERS.clear(); GLIDERS.update(gl)
    NONGL.clear(); NONGL.update(ng)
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


# SeeYou Navigator positions (OGN tocall OGNAV*, received via NAVITER): only counted for now, to see who uses it
NAVI = {}


def nav_seen(hd, dev, t, lat, lon, alt, typ):
    if not in_regions(lat, lon):
        STATE["nav_outside"] = STATE.get("nav_outside", 0) + 1
        return
    n = NAVI.get(dev) or {"dev": dev, "n": 0, "first": t}
    n.update(n=n["n"] + 1, t=t, lat=round(lat, 3), lon=round(lon, 3), alt=round(alt), typ=typ,
             call=hd.split(">")[0], via=hd.split(",")[-1])
    NAVI[dev] = n
    STATE["nav_positions"] = STATE.get("nav_positions", 0) + 1
    if len(NAVI) > 500:
        for k in sorted(NAVI, key=lambda k: NAVI[k]["t"])[:100]:
            NAVI.pop(k, None)


def handle(line):
    STATE["lines"] += 1
    if line.startswith("#"):
        return
    hd0 = line.split(":", 1)[0]
    if ">OGNAV" in hd0 or "NAVITER" in hd0.upper():
        STATE["nav_lines"] = STATE.get("nav_lines", 0) + 1   # every Navigator packet, worldwide, even ones parse() can't read
    p = parse(line)
    if not p:
        return
    dev, t, lat, lon, alt, typ, trk, spd, climb = p
    STATE["positions"] += 1
    STATE["last_rx"] = int(time.time() * 1000)
    hd = line.split(":", 1)[0]
    if ">OGNAV" in hd or "NAVITER" in hd.upper():
        nav_seen(hd, dev, t, lat, lon, alt, typ)
    if typ not in OPT["aircraft_types"] or dev in NOTRACK:
        return
    if not in_regions(lat, lon):
        return
    la, lo = round(lat * 1e5), round(lon * 1e5)
    l = LAST.get(dev)
    if l and (t - l[0] < OPT["min_interval_s"] * 1000 or (l[1] == la and l[2] == lo)):
        return
    LAST[dev] = (t, la, lo)
    LASTALT[dev] = alt
    with BUF_LOCK:
        BUF.append((dev, t, la, lo, round(alt)))
        ACT[dev] = typ


REGION_GEN = [0]      # goes up when the regions change (a backup taking them from the main server): reconnect with them


STALE_S = 600   # seconds without a single position before the APRS connection counts as stale


def aprs_loop():
    delay = 5
    while True:
        flt = " ".join(f"r/{la:.3f}/{lo:.3f}/{km:.0f}" for la, lo, km in OPT["regions"])
        gen = REGION_GEN[0]
        try:
            log(f"connecting to {APRS_HOST}:{APRS_PORT} filter {flt}")
            s = socket.create_connection((APRS_HOST, APRS_PORT), timeout=60)
            call = f"HAOGN{os.getpid() % 10000:04d}"
            s.sendall(f"user {call} pass -1 vers ogn-ha-tracks {VERSION} filter {flt}\r\n".encode())
            STATE["connected"], STATE["since"] = True, int(time.time() * 1000)
            delay = 5
            f = s.makefile("rb")
            last_ka = t_conn = time.time()
            s.settimeout(90)
            for raw in f:
                if REGION_GEN[0] != gen:
                    log("regions changed: reconnecting with the new filter")
                    delay = 1
                    break
                handle(raw.decode("latin-1").rstrip("\r\n"))
                # a connection that only brings the server's own keepalive lines and no positions has gone stale on the
                # OGN side (seen: an hour without positions while connected); start over, possibly on another APRS server
                lp = (STATE["last_rx"] or 0) / 1000
                if time.time() - max(lp, t_conn) > STALE_S:
                    log(f"no positions for {STALE_S // 60} min while connected: reconnecting")
                    STATE["stale_reconnects"] = STATE.get("stale_reconnects", 0) + 1
                    delay = 1
                    break
                if time.time() - last_ka > 240:
                    s.sendall(b"#keepalive\r\n")
                    last_ka = time.time()
            log("APRS connection closed")
        except Exception as e:
            log("APRS error:", e)
        finally:
            for x in (locals().get("f"), locals().get("s")):
                try:
                    x and x.close()
                except Exception:
                    pass
            f = s = None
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


def region_of(la, lo):
    """index of the nearest recorded region (lat/lon in degrees)"""
    return min(range(len(OPT["regions"])), key=lambda i: hav(la, lo, OPT["regions"][i][0], OPT["regions"][i][1]))


def one_region(rows, near):
    """The same device ID can be heard in two regions at once (two gliders sharing a FLARM ID, one in Namibia and one
    in Europe): keep only the points within 2500 km of the place asked about (near), else of the region with most points"""
    if len(OPT["regions"]) < 2 or not rows:
        return rows
    lat = [r[1] for r in rows]
    if max(lat) - min(lat) < 9e5 and max(r[2] for r in rows) - min(r[2] for r in rows) < 9e5:
        return rows                                    # all within about 1000 km
    if not near:
        reg = [region_of(r[1] / 1e5, r[2] / 1e5) for r in rows]
        g = max(set(reg), key=reg.count)
        near = OPT["regions"][g][:2]
    return [r for r in rows if hav(r[1] / 1e5, r[2] / 1e5, near[0], near[1]) < 2500]


def garbled(rows, sc=1e5):
    """a transmitter that sends broken positions (seen: one ID whose longitude jumps between 15° and 19° E every few
    seconds, 'flying' at 90,000 km/h): many steps no aircraft can fly. rows: (t ms, lat 1e5, lon 1e5, ...)"""
    if len(rows) < 30:
        return False
    bad = n = 0
    for a, b in zip(rows, rows[1:]):
        dt = (b[0] - a[0]) / 3.6e6
        if dt <= 0:
            continue
        n += 1
        if _km((0, a[1] / sc, a[2] / sc), (0, b[1] / sc, b[2] / sc)) / dt > 400:
            bad += 1
    return bad >= 8 and bad > 0.04 * n


def drop_fast_adsb(rows, sc=1e5):
    """Some gliders are in the OGN database under the transponder address of another aircraft (seen: D-5241, an ASW 24, under
    the address of a Citation jet). When the ADS-B points (src 1) of a device fly faster than a glider can, three times or
    more, they all belong to that other aircraft: only the rest is kept. rows: (t ms, lat, lon, alt, src)"""
    fast, a = 0, None
    for b in rows:
        if b[4] != 1:
            continue
        if a and 20000 <= b[0] - a[0] <= 300000 and _km((0, a[1] / sc, a[2] / sc), (0, b[1] / sc, b[2] / sc)) / ((b[0] - a[0]) / 3.6e6) > 400:
            fast += 1
            if fast >= 3:
                return [r for r in rows if r[4] != 1]
        a = b
    return rows


def track_query(c, devs, frm, to, since, step, near=None):
    out = {}
    for dev in devs:
        rows = c.execute("SELECT t,lat,lon,alt,src FROM pts WHERE dev=? AND t>=? AND t<=? AND t>? ORDER BY t",
                         (dev, frm, to, since)).fetchall()
        rows = drop_fast_adsb(one_region(rows, near))
        if not rows or garbled(rows):
            continue
        pts, lt = [], -10 ** 15
        for i, (t, la, lo, al, sc) in enumerate(rows):
            if step and t - lt < step * 1000 and i != len(rows) - 1 and not sc:
                continue
            pts.append([t, la / 1e5, lo / 1e5, al, sc] if sc else [t, la / 1e5, lo / 1e5, al])
            lt = t
        typ = c.execute("SELECT typ FROM ac WHERE dev=?", (dev,)).fetchone()
        d = DDB.get(dev)
        rec = {"y": typ[0] if typ else None, "p": pts}
        if d and d[3]:
            rec.update(r=d[0], c=d[1], m=d[2])
        elif dev in ADSB_META and ADSB_META[dev][0]:
            rec.update(r=ADSB_META[dev][0], m=ADSB_META[dev][1])
        sm = SHARE_META.get(dev)
        if sm:
            rec.update(y=1, r=sm[0], m=sm[1], src="inreach")
        pm = PHONE_META.get(dev)
        if pm and not (d and d[3]):
            rec.update(y=1, r=pm, m="Phone", src="phone")
        out[dev] = rec
    return out


def igc(dev, rec):
    lines = ["AXXXOGNTRK", f"HFDTE{time.strftime('%d%m%y', time.gmtime(rec['p'][0][0] / 1000))}",
             f"HFGIDGLIDERID:{rec.get('r', dev)}", f"HFCIDCOMPETITIONID:{rec.get('c', '')}",
             "HFFTYFRTYPE:OGN live tracking (not a flight recorder)", f"LOGNDEVICE{dev}"]
    for t, la, lo, al, *_ in rec["p"]:
        tm = time.gmtime(t / 1000)
        a, o = abs(la), abs(lo)
        lam = round((a - int(a)) * 60000)
        lom = round((o - int(o)) * 60000)
        lines.append(f"B{tm.tm_hour:02d}{tm.tm_min:02d}{tm.tm_sec:02d}{int(a):02d}{lam:05d}{'N' if la >= 0 else 'S'}"
                     f"{int(o):03d}{lom:05d}{'E' if lo >= 0 else 'W'}A{max(al, 0):05d}{max(al, 0):05d}")
    return "\r\n".join(lines) + "\r\n"


STATUS_HTML = """<!doctype html><meta name=viewport content="width=device-width"><title>Glidar server</title>
<style>body{font:15px system-ui;margin:2em;max-width:40em}td{padding:.2em 1em .2em 0}</style>
<h1>Glidar server</h1><p><a href="/admin">Trackers (inReach, SPOT, phones)</a> · <a href="/phone">Phone setup guide</a></p><table id=t></table>
<script>fetch('api/status').then(r=>r.json()).then(s=>{document.getElementById('t').innerHTML=Object.entries(s).map(([k,v])=>`<tr><td>${k}<td>${typeof v==='object'?JSON.stringify(v):v}`).join('')})</script>"""


PHONE_HTML = """<!doctype html><html lang=en><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><title>Track your glider with your phone</title>
<style>body{font:16px/1.5 system-ui,sans-serif;margin:0 auto;padding:1.2em;max-width:38em;color:#13242e}h1{font-size:1.4em;margin:.2em 0 .6em}h2{font-size:1.1em;margin:1.4em 0 .3em}
code{background:#eef2f4;padding:.15em .4em;border-radius:5px;word-break:break-all}table{border-collapse:collapse;width:100%}td{padding:.45em .5em;border-bottom:1px solid #dde3e6;vertical-align:top}td:first-child{color:#55646c;width:42%}
.note{background:#fff7e0;border-radius:8px;padding:.7em .9em;margin:1em 0}button{font:inherit;padding:.3em .8em;margin-left:.4em;border-radius:6px;border:1px solid #9aa8af;background:#fff}</style>
<h1>Track your glider with your phone</h1>
<p>Where OGN has no receivers, your phone can fill the gaps. The free <b>Traccar Client</b> app sends your position in the background and keeps it while you have no mobile reception, sending it as soon as you do. Your track then shows on Glidar like an OGN track.</p>
<h2>1. Install Traccar Client</h2>
<p><a href="https://play.google.com/store/apps/details?id=org.traccar.client">Android (Google Play)</a> · <a href="https://apps.apple.com/app/traccar-client/id843156974">iPhone (App Store)</a></p>
<h2>2. Enter these settings</h2>
<table>
<tr><td>Server URL</td><td><code id=u></code><button id=cp>Copy</button></td></tr>
<tr><td>Device identifier</td><td>Your glider's <b>registration</b>, e.g. <code>D-KDTS</code>, or its FLARM ID. Then your phone's points join your glider's OGN track.</td></tr>
<tr><td>Location accuracy</td><td>High</td></tr>
<tr><td>Frequency (interval)</td><td><code>10</code> seconds</td></tr>
<tr><td>Distance / angle</td><td><code>0</code></td></tr>
<tr><td>Offline buffering</td><td>On</td></tr>
<tr><td>Wake lock</td><td>On (Android)</td></tr>
</table>
<h2>3. Allow it to run in the background</h2>
<p><b>Android:</b> location permission <i>Allow all the time</i>, and in the phone's battery settings set Traccar Client to <i>Unrestricted</i> (not optimised), or Android may stop it during the flight.</p>
<p><b>iPhone:</b> location permission <i>Always</i> with <i>Precise location</i> on.</p>
<p>Switch the service on before take-off and off after landing.</p>
<div class=note>Positions are only kept inside the areas this server records, for the same time as OGN tracks. Use about 1 MB of mobile data per flight hour; a power bank helps on long flights.</div>
<script>const u=location.origin+'/api/phone'+(KEY?'?key=…':'');document.getElementById('u').textContent=u;document.getElementById('cp').onclick=()=>navigator.clipboard&&navigator.clipboard.writeText(u)</script>
"""


ADMIN_HTML = """<!doctype html><html lang=en><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><title>Trackers · Glidar</title>
<style>body{font:15px/1.45 system-ui,sans-serif;margin:0 auto;padding:1em;max-width:60em;color:#13242e;background:#fbfaf3}h1{font-size:1.35em;margin:.2em 0 .2em}h2{font-size:1.1em;margin:1.4em 0 .4em}
.sub{color:#5c6b73;margin:0 0 1em}.card{background:#fff;border:1px solid #dde3e6;border-radius:12px;padding:.8em 1em;margin:.6em 0}
.row{display:flex;flex-wrap:wrap;gap:.4em 1em;align-items:center;justify-content:space-between}.nm{font-weight:700;font-size:1.05em}.k{font-size:.8em;font-weight:700;color:#fff;background:#0b7285;border-radius:6px;padding:1px 7px;margin-left:.4em}.k.sp{background:#c2410c}.k.ph{background:#6d28d9}
.m{color:#5c6b73;font-size:.9em}.err{color:#b91c1c}.ok{color:#15803d}input{font:inherit;padding:.35em .55em;border:1px solid #b8c4ca;border-radius:8px;width:9em}input.w{width:100%;box-sizing:border-box;max-width:28em}
button{font:inherit;font-weight:600;padding:.35em .8em;border-radius:8px;border:1px solid #9aa8af;background:#fff;cursor:pointer}button.dg{color:#b91c1c;border-color:#e3a3a3}button.pr{background:#0b7285;color:#fff;border-color:#0b7285}
.gl{display:flex;gap:.4em;align-items:center;flex-wrap:wrap}a{color:#0b57d0}#msg{position:sticky;top:0;background:#13242e;color:#fff;border-radius:8px;padding:.5em .8em;display:none}
.top{display:flex;justify-content:space-between;align-items:center;gap:1em}.lng button{padding:.2em .5em;font-size:.85em;margin-left:.2em}.lng button[aria-pressed=true]{background:#13242e;color:#fff;border-color:#13242e}</style>
<div class=top><h1 data-t>Trackers</h1><span class=lng id=lng></span></div>
<p class=sub><span data-t>Satellite trackers (Garmin inReach, SPOT) and phones that send positions to this track server. Everyone on Glidar sees them wherever OGN has nothing newer.</span> <a href="/" data-t>Server status</a> · <a href="/phone" data-t>Phone setup guide</a></p>
<div id=msg></div>
<form id=login class=card hidden autocomplete=on onsubmit="return false"><b data-t>Admin key</b><p class=m style="margin:.3em 0 .6em" data-t>This page is protected. Enter the admin key set in the add-on.</p>
<input name=username autocomplete=username value="glidar-admin" hidden><div class=gl><input class=w type=password name=password id=lk autocomplete=current-password data-ph="Admin key"><button class=pr id=lgo data-t>Sign in</button></div>
<label class=m style="display:flex;gap:.4em;align-items:center;margin-top:.6em"><input type=checkbox id=lrem style="width:auto" checked><span data-t>Remember on this device</span></label></form>
<p class=m id=lout hidden><span data-t>Signed in.</span> <a href="#" id=lfg data-t>Forget the saved key</a></p>
<h2 data-t>Add a satellite tracker</h2><div class=card><p class=m style="margin-top:0" data-t>Garmin MapShare link (e.g. https://share.garmin.com/PilotName) or SPOT XML feed ID. The pilot doesn't need Glidar; the server checks the tracker by itself from now on.</p>
<div class=gl><input class=w id=nl data-ph="MapShare link or SPOT feed ID"><input id=np data-ph="Password (if any)"><input id=nr data-ph="Glider registration"><button class=pr id=add data-t>Add</button></div></div>
<h2><span data-t>Satellite trackers</span> <span class=m id=cnt></span></h2><div id=sh></div>
<h2 data-t>Phones</h2><p class=m data-t>Phones appear here by themselves once Traccar Client sends a position. The device identifier decides the glider.</p><div id=ph></div><div id=rj></div>
<script>
const TR={
nl:{"Pilot":"Piloot","Name":"Naam","name hidden":"naam verborgen","Hide the name on Glidar":"Naam op Glidar verbergen","position from":"positie van","catching up":"loopt achter","same position again (no new GPS fix)":"zelfde positie opnieuw (geen nieuwe GPS-fix)","too far from the glider's previous position":"te ver van de vorige positie van het zweefvliegtuig","OGN has the glider then":"OGN had het zweefvliegtuig toen","Last contact":"Laatste contact","received":"ontvangen","kept":"bewaard","not GPS accuracy":"geen GPS-nauwkeurigheid","time off (phone clock?)":"tijd klopt niet (klok telefoon?)","outside the recorded areas":"buiten de opgenomen gebieden","no usable position":"geen bruikbare positie","Sign in":"Inloggen","This page is protected. Enter the admin key set in the add-on.":"Deze pagina is beveiligd. Vul de beheerderssleutel in die in de add-on is ingesteld.","Remember on this device":"Onthouden op dit toestel","Signed in.":"Ingelogd.","Forget the saved key":"Opgeslagen sleutel vergeten","Wrong admin key":"Verkeerde beheerderssleutel","Admin key needed":"Beheerderssleutel nodig","Trackers":"Trackers","Satellite trackers (Garmin inReach, SPOT) and phones that send positions to this track server. Everyone on Glidar sees them wherever OGN has nothing newer.":"Satelliettrackers (Garmin inReach, SPOT) en telefoons die posities naar deze trackserver sturen. Iedereen op Glidar ziet ze waar OGN niets recenters heeft.","Server status":"Serverstatus","Phone setup guide":"Handleiding telefoon","Add a satellite tracker":"Satelliettracker toevoegen","Garmin MapShare link (e.g. https://share.garmin.com/PilotName) or SPOT XML feed ID. The pilot doesn't need Glidar; the server checks the tracker by itself from now on.":"Garmin MapShare-link (bv. https://share.garmin.com/PilootNaam) of SPOT XML-feed-ID. De piloot heeft Glidar niet nodig; de server controleert de tracker voortaan zelf.","MapShare link or SPOT feed ID":"MapShare-link of SPOT-feed-ID","Password (if any)":"Wachtwoord (indien nodig)","Glider registration":"Registratie zweefvliegtuig","Add":"Toevoegen","Satellite trackers":"Satelliettrackers","Phones":"Telefoons","Phones appear here by themselves once Traccar Client sends a position. The device identifier decides the glider.":"Telefoons verschijnen hier vanzelf zodra Traccar Client een positie stuurt. Het apparaat-ID bepaalt het zweefvliegtuig.","of max":"van max.","added":"toegevoegd","Remove":"Verwijderen","Last position":"Laatste positie","checked":"gecontroleerd","Glider":"Zweefvliegtuig","Registration":"Registratie","Save":"Opslaan","joined to the OGN track of":"gekoppeld aan het OGN-spoor van","shown as":"getoond als","(not in the OGN database)":"(niet in de OGN-database)","shown on its own under its name":"apart getoond onder zijn naam","No satellite trackers yet.":"Nog geen satelliettrackers.","its own track":"eigen spoor","positions":"posities","last":"laatst","Forget":"Vergeten","No phones yet.":"Nog geen telefoons.","never":"nooit","just now":"zonet","min ago":"min geleden","h ago":"u geleden","days ago":"dagen geleden","Removed":"Verwijderd","Saved":"Opgeslagen","Joined to the glider's OGN track":"Gekoppeld aan het OGN-spoor van het zweefvliegtuig","Added":"Toegevoegd","positions from the last 24 h":"posities van de laatste 24 u","Admin key":"Beheerderssleutel","Remove {x}? Its positions stay in the stored tracks.":"{x} verwijderen? De posities blijven in de opgeslagen sporen.","Forget this phone? Its positions stay; it reappears if it sends again.":"Deze telefoon vergeten? De posities blijven; hij verschijnt opnieuw als hij weer stuurt.","feed":"feed"},
de:{"Pilot":"Pilot","Name":"Name","name hidden":"Name verborgen","Hide the name on Glidar":"Namen auf Glidar ausblenden","position from":"Position von","catching up":"hinkt hinterher","same position again (no new GPS fix)":"gleiche Position erneut (kein neuer GPS-Fix)","too far from the glider's previous position":"zu weit von der vorigen Position des Segelflugzeugs","OGN has the glider then":"OGN hatte das Segelflugzeug da","Last contact":"Letzter Kontakt","received":"empfangen","kept":"behalten","not GPS accuracy":"keine GPS-Genauigkeit","time off (phone clock?)":"Zeit falsch (Handy-Uhr?)","outside the recorded areas":"außerhalb der aufgezeichneten Gebiete","no usable position":"keine brauchbare Position","Sign in":"Anmelden","This page is protected. Enter the admin key set in the add-on.":"Diese Seite ist geschützt. Gib den im Add-on festgelegten Admin-Schlüssel ein.","Remember on this device":"Auf diesem Gerät merken","Signed in.":"Angemeldet.","Forget the saved key":"Gespeicherten Schlüssel vergessen","Wrong admin key":"Falscher Admin-Schlüssel","Admin key needed":"Admin-Schlüssel nötig","Trackers":"Tracker","Satellite trackers (Garmin inReach, SPOT) and phones that send positions to this track server. Everyone on Glidar sees them wherever OGN has nothing newer.":"Satelliten-Tracker (Garmin inReach, SPOT) und Handys, die Positionen an diesen Track-Server senden. Alle auf Glidar sehen sie, wo OGN nichts Neueres hat.","Server status":"Serverstatus","Phone setup guide":"Anleitung Handy","Add a satellite tracker":"Satelliten-Tracker hinzufügen","Garmin MapShare link (e.g. https://share.garmin.com/PilotName) or SPOT XML feed ID. The pilot doesn't need Glidar; the server checks the tracker by itself from now on.":"Garmin-MapShare-Link (z. B. https://share.garmin.com/PilotName) oder SPOT-XML-Feed-ID. Der Pilot braucht Glidar nicht; der Server prüft den Tracker ab jetzt selbst.","MapShare link or SPOT feed ID":"MapShare-Link oder SPOT-Feed-ID","Password (if any)":"Passwort (falls nötig)","Glider registration":"Kennzeichen Segelflugzeug","Add":"Hinzufügen","Satellite trackers":"Satelliten-Tracker","Phones":"Handys","Phones appear here by themselves once Traccar Client sends a position. The device identifier decides the glider.":"Handys erscheinen hier von selbst, sobald Traccar Client eine Position sendet. Die Gerätekennung bestimmt das Segelflugzeug.","of max":"von max.","added":"hinzugefügt","Remove":"Entfernen","Last position":"Letzte Position","checked":"geprüft","Glider":"Segelflugzeug","Registration":"Kennzeichen","Save":"Speichern","joined to the OGN track of":"verbunden mit dem OGN-Track von","shown as":"angezeigt als","(not in the OGN database)":"(nicht in der OGN-Datenbank)","shown on its own under its name":"eigenständig unter seinem Namen","No satellite trackers yet.":"Noch keine Satelliten-Tracker.","its own track":"eigener Track","positions":"Positionen","last":"zuletzt","Forget":"Vergessen","No phones yet.":"Noch keine Handys.","never":"nie","just now":"gerade eben","min ago":"Min. her","h ago":"Std. her","days ago":"Tage her","Removed":"Entfernt","Saved":"Gespeichert","Joined to the glider's OGN track":"Mit dem OGN-Track des Segelflugzeugs verbunden","Added":"Hinzugefügt","positions from the last 24 h":"Positionen der letzten 24 h","Admin key":"Admin-Schlüssel","Remove {x}? Its positions stay in the stored tracks.":"{x} entfernen? Die Positionen bleiben in den gespeicherten Tracks.","Forget this phone? Its positions stay; it reappears if it sends again.":"Dieses Handy vergessen? Die Positionen bleiben; es erscheint wieder, wenn es erneut sendet.","feed":"Feed"},
fr:{"Pilot":"Pilote","Name":"Nom","name hidden":"nom masqué","Hide the name on Glidar":"Masquer le nom sur Glidar","position from":"position d’il y a","catching up":"en retard","same position again (no new GPS fix)":"même position à nouveau (pas de nouveau fix GPS)","too far from the glider's previous position":"trop loin de la position précédente du planeur","OGN has the glider then":"OGN avait le planeur à ce moment","Last contact":"Dernier contact","received":"reçues","kept":"gardées","not GPS accuracy":"précision non GPS","time off (phone clock?)":"heure fausse (horloge du téléphone ?)","outside the recorded areas":"hors des zones enregistrées","no usable position":"pas de position utilisable","Sign in":"Se connecter","This page is protected. Enter the admin key set in the add-on.":"Cette page est protégée. Saisissez la clé d’administration définie dans l’add-on.","Remember on this device":"Mémoriser sur cet appareil","Signed in.":"Connecté.","Forget the saved key":"Oublier la clé enregistrée","Wrong admin key":"Clé d’administration incorrecte","Admin key needed":"Clé d’administration requise","Trackers":"Balises","Satellite trackers (Garmin inReach, SPOT) and phones that send positions to this track server. Everyone on Glidar sees them wherever OGN has nothing newer.":"Balises satellite (Garmin inReach, SPOT) et téléphones qui envoient des positions à ce serveur. Tout le monde sur Glidar les voit là où OGN n’a rien de plus récent.","Server status":"État du serveur","Phone setup guide":"Guide téléphone","Add a satellite tracker":"Ajouter une balise satellite","Garmin MapShare link (e.g. https://share.garmin.com/PilotName) or SPOT XML feed ID. The pilot doesn't need Glidar; the server checks the tracker by itself from now on.":"Lien Garmin MapShare (p. ex. https://share.garmin.com/NomPilote) ou ID de flux XML SPOT. Le pilote n’a pas besoin de Glidar ; le serveur consulte la balise lui-même désormais.","MapShare link or SPOT feed ID":"Lien MapShare ou ID de flux SPOT","Password (if any)":"Mot de passe (si besoin)","Glider registration":"Immatriculation du planeur","Add":"Ajouter","Satellite trackers":"Balises satellite","Phones":"Téléphones","Phones appear here by themselves once Traccar Client sends a position. The device identifier decides the glider.":"Les téléphones apparaissent ici d’eux-mêmes dès que Traccar Client envoie une position. L’identifiant de l’appareil détermine le planeur.","of max":"sur max.","added":"ajoutée","Remove":"Retirer","Last position":"Dernière position","checked":"consultée","Glider":"Planeur","Registration":"Immatriculation","Save":"Enregistrer","joined to the OGN track of":"rattachée à la trace OGN de","shown as":"affichée comme","(not in the OGN database)":"(absente de la base OGN)","shown on its own under its name":"affichée seule sous son nom","No satellite trackers yet.":"Pas encore de balise satellite.","its own track":"sa propre trace","positions":"positions","last":"dernière","Forget":"Oublier","No phones yet.":"Pas encore de téléphone.","never":"jamais","just now":"à l’instant","min ago":"min","h ago":"h","days ago":"jours","Removed":"Retirée","Saved":"Enregistré","Joined to the glider's OGN track":"Rattachée à la trace OGN du planeur","Added":"Ajoutée","positions from the last 24 h":"positions des dernières 24 h","Admin key":"Clé d’administration","Remove {x}? Its positions stay in the stored tracks.":"Retirer {x} ? Ses positions restent dans les traces enregistrées.","Forget this phone? Its positions stay; it reappears if it sends again.":"Oublier ce téléphone ? Ses positions restent ; il réapparaît s’il envoie à nouveau.","feed":"flux"}};
let LANG=new URLSearchParams(location.search).get('lang')||localStorage.getItem('glidar_lang')||(navigator.language||'en').slice(0,2);if(!TR[LANG])LANG='en';
const t=(s,x)=>((TR[LANG]&&TR[LANG][s])||s).replace('{x}',x==null?'':x);
function i18n(){document.documentElement.lang=LANG;for(const e of document.querySelectorAll('[data-t]')){if(!e.dataset.en)e.dataset.en=e.textContent;e.textContent=t(e.dataset.en)}for(const e of document.querySelectorAll('[data-ph]'))e.placeholder=t(e.dataset.ph);
 $('lng').innerHTML=['en','nl','de','fr'].map(l=>`<button data-l=${l} aria-pressed=${l===LANG}>${l.toUpperCase()}</button>`).join('');for(const b of $('lng').querySelectorAll('button'))b.onclick=()=>{LANG=b.dataset.l;localStorage.setItem('glidar_lang',LANG);i18n();load()}}
let KEY=localStorage.getItem('glidar_admin_key')||sessionStorage.getItem('glidar_admin_key')||'';const $=i=>document.getElementById(i),esc=s=>String(s==null?'':s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const ago=v=>{if(!v)return t('never');const m=(Date.now()-v)/60000;return m<1?t('just now'):m<90?Math.round(m)+' '+t('min ago'):m<2880?Math.round(m/60)+' '+t('h ago'):Math.round(m/1440)+' '+t('days ago')};
const say=(s,bad)=>{const m=$('msg');m.textContent=s;m.style.display='block';m.style.background=bad?'#b91c1c':'#13242e';clearTimeout(say.t);say.t=setTimeout(()=>m.style.display='none',4000)};
async function api(path,body){const r=await fetch(path+(body?'':(KEY?'?key='+encodeURIComponent(KEY):'')),body?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(Object.assign({key:KEY},body))}:{cache:'no-store'});
 const j=await r.json().catch(()=>({}));if(r.status===403){needKey();throw new Error(KEY?t('Wrong admin key'):t('Admin key needed'))}if(!r.ok)throw new Error(j.error||r.status);return j}
async function load(){try{const j=await api('/api/admin');$('cnt').textContent='('+j.shares.length+' '+t('of max')+' '+j.max+')';
 $('sh').innerHTML=j.shares.length?j.shares.map(s=>`<div class=card><div class=row><div><span class=nm>${esc(s.pilot||s.label||s.name)}</span>${s.hide?`<span class=k>${t('name hidden')}</span>`:''}<span class="k ${s.kind==='SPOT'?'sp':''}">${s.kind}</span><div class=m>${esc(s.model||'')} · ${esc(s.kind==='SPOT'?t('feed')+' '+s.name.slice(5,13)+'…':s.name)} · ${t('added')} ${ago(s.added)}</div></div>
  <button class=dg data-rm="${esc(s.name)}">${t('Remove')}</button></div>
  <div class=m style="margin:.4em 0">${t('Last position')}: <b>${ago(s.last_t)}</b>${s.last?` (${s.last[1].toFixed(4)}, ${s.last[2].toFixed(4)}${s.last[3]>0?', '+Math.round(s.last[3])+' m':''})`:''} · ${t('checked')} ${ago(s.last_poll)} ${s.err?`<span class=err>· ${esc(s.err)}</span>`:'<span class=ok>· OK</span>'}</div>
  <div class=gl><span class=m>${t('Glider')}:</span><input data-reg="${esc(s.name)}" value="${esc(s.reg||'')}" placeholder="${t('Registration')}"><button data-save="${esc(s.name)}">${t('Save')}</button><span class=m>${s.joined?t('joined to the OGN track of')+' <b>'+esc(s.glider)+'</b>':s.reg?t('shown as')+' '+esc(s.reg)+' '+t('(not in the OGN database)'):t('shown on its own under its name')}</span></div>
  <div class=gl style="margin-top:.4em"><span class=m>${t('Pilot')}:</span><input data-pil="${esc(s.name)}" value="${esc(s.pilot)}" placeholder="${esc(s.label||t('Name'))}" maxlength=40><label class=m style="display:flex;gap:.3em;align-items:center"><input type=checkbox style="width:auto" data-hid="${esc(s.name)}"${s.hide?' checked':''}>${t('Hide the name on Glidar')}</label><button data-spil="${esc(s.name)}">${t('Save')}</button></div></div>`).join(''):'<p class=m>'+t('No satellite trackers yet.')+'</p>';
 $('ph').innerHTML=j.phones.length?j.phones.map(p=>`<div class=card><div class=row><div><span class=nm>${esc(p.label)}</span><span class="k ph">${t('Phones').replace(/s$/,'')}</span><div class=m>${p.glider?t('joined to the OGN track of')+' <b>'+esc(p.glider)+'</b>':t('its own track')} · ${p.n} ${t('positions')} · ${t('last')} ${ago(p.last_t)}</div>${p.seen?`<div class=m>${t('Last contact')}: ${ago(p.seen.t)}${p.seen.pt&&p.seen.t-p.seen.pt>120000?` · <span class=err>${t('position from')} ${ago(p.seen.pt)} (${t('catching up')})</span>`:''} · ${p.seen.got} ${t('received')}, ${p.seen.kept} ${t('kept')}${Object.keys(p.seen.why||{}).length?` <span class=err>· ${Object.entries(p.seen.why).map(([r,v])=>v+'× '+esc(t(r.replace(/ \\(\\d+ m\\)/,''))+(r.match(/\\((\\d+ m)\\)/)?' ('+r.match(/\\((\\d+ m)\\)/)[1]+')':''))).join(', ')}</span>`:''}</div>`:''}</div><button class=dg data-rp="${esc(p.id)}">${t('Forget')}</button></div></div>`).join(''):'<p class=m>'+t('No phones yet.')+'</p>';
 $('rj').innerHTML=(j.rejected||[]).length?'<h2>'+t('Refused phone messages')+'</h2><p class=m>'+t('Messages that reached the server but could not be used, newest first. Check the settings in Traccar Client against the phone setup guide.')+'</p>'+j.rejected.map(r=>`<div class=card><div class=row><div><span class=nm>${esc(r.id||t('(no identifier)'))}</span><div class="m err">${esc(t(r.why))}${r.n>1?' · '+r.n+'×':''} · ${ago(r.t)}</div></div></div></div>`).join(''):'';
 for(const b of document.querySelectorAll('[data-rm]'))b.onclick=async()=>{if(!confirm(t('Remove {x}? Its positions stay in the stored tracks.',b.dataset.rm)))return;try{await api('/api/mapshare',{share:b.dataset.rm,remove:true,admin:true});say(t('Removed'));load()}catch(e){say(e.message,1)}};
 for(const b of document.querySelectorAll('[data-save]'))b.onclick=async()=>{const v=document.querySelector(`[data-reg="${CSS.escape(b.dataset.save)}"]`).value;try{const r=await api('/api/admin',{action:'reg',name:b.dataset.save,reg:v});say(r.joined?t("Joined to the glider's OGN track"):t('Saved'));load()}catch(e){say(e.message,1)}};
 for(const b of document.querySelectorAll('[data-spil]'))b.onclick=async()=>{const k=CSS.escape(b.dataset.spil);try{await api('/api/admin',{action:'pilot',name:b.dataset.spil,pilot:document.querySelector(`[data-pil="${k}"]`).value,hide:document.querySelector(`[data-hid="${k}"]`).checked});say(t('Saved'));load()}catch(e){say(e.message,1)}};
 for(const b of document.querySelectorAll('[data-rp]'))b.onclick=async()=>{if(!confirm(t('Forget this phone? Its positions stay; it reappears if it sends again.')))return;try{await api('/api/admin',{action:'remove_phone',id:b.dataset.rp});load()}catch(e){say(e.message,1)}};
}catch(e){say(e.message,1)}}
$('add').onclick=async()=>{const u=$('nl').value.trim();if(!u)return;$('add').disabled=true;try{const r=await api('/api/mapshare',{share:u,password:$('np').value});if($('nr').value.trim())await api('/api/admin',{action:'reg',name:r.name,reg:$('nr').value});say(t('Added')+' '+r.label+': '+r.points_24h+' '+t('positions from the last 24 h'));$('nl').value=$('np').value=$('nr').value='';load()}catch(e){say(e.message,1)}$('add').disabled=false};
function needKey(){$('login').hidden=false;$('lout').hidden=true;$('lk').focus()}
$('lgo').onclick=async()=>{KEY=$('lk').value;localStorage.removeItem('glidar_admin_key');sessionStorage.removeItem('glidar_admin_key');
 (($('lrem').checked)?localStorage:sessionStorage).setItem('glidar_admin_key',KEY);
 try{await api('/api/admin');$('login').hidden=true;$('lout').hidden=false;load();
  try{if(window.PasswordCredential&&$('lrem').checked)navigator.credentials.store(new PasswordCredential({id:'glidar-admin',password:KEY}))}catch(e){}}catch(e){say(e.message,1)}};
$('lk').onkeydown=e=>{if(e.key==='Enter')$('lgo').click()};
$('lfg').onclick=e=>{e.preventDefault();localStorage.removeItem('glidar_admin_key');sessionStorage.removeItem('glidar_admin_key');KEY='';$('lout').hidden=true;load()};
fetch('/api/admin'+(KEY?'?key='+encodeURIComponent(KEY):''),{cache:'no-store'}).then(r=>{if(r.ok&&KEY)$('lout').hidden=false}).catch(()=>{});
i18n();load();setInterval(()=>{const a=document.activeElement;if(!(a&&a.tagName==='INPUT'&&a.id===''))load()},60000);
</script>
"""


ORIG_CACHE = {}    # (day, fields) -> takeoff field per aircraft
WIND_CACHE = {}    # (box, hour) -> wind grid for Glidar's wind layer
WIND_LOCK = threading.Lock()
WIND_LV = (("10m", "10m"), ("850", "850hPa"), ("700", "700hPa"), ("600", "600hPa"))


WIND_RAW = {}   # box -> Open-Meteo hourly answer (yesterday to tomorrow), fetched at most once an hour per box


def wind_grid(la0, la1, lo0, lo1, at_ms=None):
    """Wind for one hour on a 0.75-degree grid over a box, all four heights. One Open-Meteo call per area per hour fetches
    yesterday to tomorrow, so replay can show the wind of an earlier hour without asking Open-Meteo again."""
    d = 0.75
    la0, la1 = math.floor(la0 / d) * d, math.ceil(la1 / d) * d
    lo0, lo1 = math.floor(lo0 / d) * d, math.ceil(lo1 / d) * d
    ny, nx = int(round((la1 - la0) / d)) + 1, int(round((lo1 - lo0) / d)) + 1
    if nx * ny > 400:
        raise ValueError("area too large")
    now_hr = int(time.time() // 3600)
    want = int((at_ms / 1000 if at_ms else time.time()) // 3600)
    want = max(now_hr - 47, min(now_hr + 24, want))
    box = (la0, la1, lo0, lo1)
    key = box + (want,)
    with WIND_LOCK:
        raw = WIND_RAW.get(box)
        if key in WIND_CACHE and raw and WIND_CACHE[key]["_f"] == raw["hr"]:
            return WIND_CACHE[key]
    # one Open-Meteo call per area every 3 hours is plenty (it holds yesterday to tomorrow, hour by hour). Open-Meteo counts
    # every grid point as a call, and hourly calls for several areas ran past its daily limit (New Zealand got no wind).
    # When Open-Meteo refuses, the last data it gave keeps being used.
    if not raw or (now_hr - raw["hr"] >= 3 and now_hr != raw.get("fail")):
        lats = [round(la1 - j * d, 3) for j in range(ny) for i in range(nx)]   # north to south, west to east
        lons = [round(lo0 + i * d, 3) for j in range(ny) for i in range(nx)]
        hv = ",".join(f"wind_speed_{s},wind_direction_{s}" for _, s in WIND_LV)
        url = ("https://api.open-meteo.com/v1/forecast?latitude=" + ",".join(map(str, lats)) + "&longitude=" + ",".join(map(str, lons)) +
               "&hourly=" + hv + "&wind_speed_unit=kmh&timezone=GMT&past_days=2&forecast_days=2")
        req = urllib.request.Request(url, headers={"User-Agent": "ogn-track-recorder/" + VERSION + " (glidar.org)"})
        try:
            with urllib.request.urlopen(req, timeout=40) as r:
                js = json.load(r)
        except Exception as e:
            if not raw:
                raise
            raw["fail"] = now_hr
            log(f"wind: Open-Meteo did not answer ({str(e)[:80]}); using the data from {now_hr - raw['hr']} h ago")
        else:
            raw = {"hr": now_hr, "js": js if isinstance(js, list) else [js]}
            with WIND_LOCK:
                WIND_RAW[box] = raw
                if len(WIND_RAW) > 8:
                    WIND_RAW.pop(next(iter(WIND_RAW)))
    target = want * 3600
    out = {"la0": la0, "la1": la1, "lo0": lo0, "lo1": lo1, "d": d, "nx": nx, "ny": ny, "t": None, "lv": {}, "_f": raw["hr"]}
    for k, s_ in WIND_LV:
        out["lv"][k] = {"s": [], "dir": []}
    for o in raw["js"]:
        H = o.get("hourly") or {}
        ts = H.get("time") or []
        bi = min(range(len(ts)), key=lambda i: abs(calendar.timegm(time.strptime(ts[i], "%Y-%m-%dT%H:%M")) - target)) if ts else 0
        if ts:
            out["t"] = calendar.timegm(time.strptime(ts[bi], "%Y-%m-%dT%H:%M")) * 1000
        for k, s_ in WIND_LV:
            sp = (H.get("wind_speed_" + s_) or [None])[bi] if ts else None
            dr = (H.get("wind_direction_" + s_) or [None])[bi] if ts else None
            out["lv"][k]["s"].append(None if sp is None else round(sp, 1))
            out["lv"][k]["dir"].append(None if dr is None else round(dr))
    with WIND_LOCK:
        for k_ in [k_ for k_, v_ in WIND_CACHE.items() if v_["_f"] != now_hr]:
            WIND_CACHE.pop(k_, None)
        WIND_CACHE[key] = out
        if len(WIND_CACHE) > 200:
            WIND_CACHE.pop(next(iter(WIND_CACHE)))
    return out


STATS_CACHE = {}   # /api/stats query -> (json bytes, gzip bytes); cleared when a new day is added


class H(BaseHTTPRequestHandler):
    server_version = "ogn-tracks/" + VERSION
    timeout = 30   # drop connections that stall, so they don't pile up

    def log_message(self, *a):
        pass

    def role_headers(self):
        # Glidar learns the backup server from any answer of the main one, so it can switch when this server is gone
        if OPT.get("backup_url"):
            self.send_header("X-Glidar-Backup", OPT["backup_url"].rstrip("/"))
        if OPT.get("primary_url"):
            self.send_header("X-Glidar-Role", "backup")
        self.send_header("Access-Control-Expose-Headers", "X-Glidar-Backup, X-Glidar-Role, X-Sat-Time, X-Sat-Bbox, X-Sat-Night")

    def send_cached(self, hit):
        raw, gz = hit
        use = "gzip" in self.headers.get("Accept-Encoding", "")
        body = gz if use else raw
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", OPT["cors_origin"])
        self.send_header("Cache-Control", "no-store")
        self.role_headers()
        if use:
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def send(self, code, body, ctype="application/json", extra=None, cache="no-store"):
        if isinstance(body, (dict, list)):
            body = json.dumps(body, separators=(",", ":"))
        if isinstance(body, str):
            body = body.encode()
        gz = "gzip" in self.headers.get("Accept-Encoding", "") and len(body) > 1000 and not ctype.startswith("image/")
        if gz:
            body = gzip.compress(body, 5)
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Access-Control-Allow-Origin", OPT["cors_origin"])
        self.send_header("Cache-Control", cache)
        self.send_header("Timing-Allow-Origin", "*")       # lets Glidar's debug overlay see how long requests took
        self.role_headers()
        if gz:
            self.send_header("Content-Encoding", "gzip")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass  # the phone closed the page or lost signal before the answer arrived

    def sat(self, path, q):
        """Meteosat cloud pictures, prepared on this server (see sat.py)"""
        if not SAT or not OPT.get("sat") or not SAT.AREAS:
            return self.send(404, {"ok": False, "reason": "satellite images not enabled" if SAT else "numpy/Pillow missing: " + _SAT_ERR})
        g = lambda k, d=None: (q.get(k) or [d])[0]
        try:
            if path == "/api/sat/tile":
                z, x, y = int(g("z")), int(g("x")), int(g("y"))
                merc = g("s") == "merc"          # standard web map tiles (WebGL version), else Glidar's tiles in degrees
                if not (0 <= z <= (13 if merc else 9)):
                    return self.send(400, {"ok": False, "reason": "zoom out of range"})
                if merc:
                    a = SAT.area_box(*SAT.merc_box(z, x, y))
                else:
                    D = 16.0 / (1 << z)
                    a = SAT.area_box(90 - (y + 1) * D, x * D - 180, 90 - y * D, (x + 1) * D - 180)
                if not a:
                    return self.send(404, {"ok": False, "reason": "outside the satellite areas"})
                asked = g("t")
                t = SAT.norm_time(asked) if asked else SAT.latest(a)
                if not t:
                    return self.send(503, {"ok": False, "reason": "no satellite time"})
                SAT.SEEN[a[0]] = time.time()
                mode = "clouds" if g("mode") == "clouds" else "photo"
                tname = f"{mode}_{'m' if merc else 'd'}_{z}_{x}_{y}"
                t0 = time.time()
                if asked:
                    body = SAT.tile_disk_get(a, t, tname)
                    if body:
                        return self.send(200, body, "image/webp", extra={"X-Sat-Time": t, "Server-Timing": f'disk;desc="tile kept";dur={(time.time() - t0) * 1000:.0f}'},
                                         cache="public, max-age=86400, immutable")
                had = (a[0], t) in SAT.CACHE
                e = SAT.get(a, t)
                t1 = time.time()
                hit = (a[0], t, mode, z, x, y) in SAT.TCACHE
                body = SAT.tile_merc(a, e, t, mode, z, x, y) if merc else SAT.tile(a, e, t, mode, z, x, y)
                if asked:
                    SAT.tile_disk_put(a, t, tname, body)
                t2 = time.time()
                # Server-Timing: how long the picture took (made now, read from disk or ready in memory) and the tile
                st = f'pic;desc="{"memory" if had else "made or read"}";dur={(t1 - t0) * 1000:.0f}, tile;desc="{"cached" if hit else "cut"}";dur={(t2 - t1) * 1000:.0f}'
                return self.send(200, body, "image/webp", extra={"X-Sat-Time": t, "X-Sat-Night": "1" if e.get("night") else "0", "Server-Timing": st},
                                 cache="public, max-age=86400, immutable" if asked else "public, max-age=300")
            if path == "/api/sat/info":
                a = SAT.area_for(float(g("la")), float(g("lo")))
                if not a:
                    return self.send(404, {"ok": False, "reason": "outside the satellite areas"})
                SAT.SEEN[a[0]] = time.time()
                newest = SAT.latest(a)
                t = SAT.ready_or_kick(a, newest) if newest else newest     # a picture still being made: the one before it
                ready = bool(t) and (a[0], t) in SAT.CACHE
                d = SAT.DIRS.get(a[0])
                days = {}
                if d and os.path.isdir(d):
                    for n in os.listdir(d):
                        if n.endswith(".c.webp"):
                            days[n[:8]] = days.get(n[:8], 0) + 1
                return self.send(200, {"ok": bool(t), "t": t, "ready": ready, "area": [round(x, 4) for x in a[1:5]], "stored": days,
                                       "error": SAT.STATE["error"], "build_s": SAT.STATE["build_s"], "next": newest})
            la_s, lo_w, la_n, lo_e = (float(x) for x in g("bbox", "").split(","))
            a = SAT.area_for((la_s + la_n) / 2, (lo_w + lo_e) / 2)
            if not a:
                return self.send(404, {"ok": False, "reason": "outside the satellite areas"})
            asked = g("t")
            t = SAT.norm_time(asked) if asked else SAT.latest(a)
            if not t:
                return self.send(503, {"ok": False, "reason": "no satellite time"})
            if not asked:
                SAT.SEEN[a[0]] = time.time()
            e = SAT.get(a, t)
            mode = "clouds" if g("mode") == "clouds" else "photo"
            r = SAT.crop(a, e, mode, la_s, lo_w, la_n, lo_e, int(g("w", "1024")), int(g("h", "1024")))
            if not r:
                return self.send(404, {"ok": False, "reason": "outside the satellite areas"})
            body, ct, bb = r
            return self.send(200, body, ct, extra={"X-Sat-Time": t, "X-Sat-Bbox": ",".join(f"{x:.5f}" for x in bb), "X-Sat-Night": "1" if e.get("night") else "0"},
                             cache="public, max-age=86400" if asked else "public, max-age=300")
        except Exception as e:
            log("sat request:", e)
            return self.send(502, {"ok": False, "reason": str(e)[:200]})

    def admin_post(self, b):
        if OPT.get("admin_key") and str(b.get("key") or "") != OPT["admin_key"]:
            return self.send(403, {"error": "wrong admin key"})
        c = pool_get()
        try:
            if b.get("action") == "reg":
                name = share_name(b.get("name"))
                row = c.execute("SELECT dev," + SHARE_SHOWN + ",model FROM shares WHERE name=?", (name,)).fetchone() if name else None
                if not row:
                    return self.send(404, {"error": "no such tracker"})
                old, label, model = row
                reg = re.sub(r"\s+", " ", str(b.get("reg") or "")).strip()[:20] or None
                new = (reg_dev(reg) if reg else None) or share_dev(name)
                if new != old:
                    # move this tracker's points (only its own) to the glider's track, or back to a track of its own
                    if old in SHARE_META or not DDB.get(old):
                        c.execute("INSERT OR IGNORE INTO pts(dev,t,lat,lon,alt,src) SELECT ?,t,lat,lon,alt,src FROM pts WHERE dev=?", (new, old))
                        c.execute("DELETE FROM pts WHERE dev=?", (old,))
                    c.execute("INSERT INTO ac VALUES(?,1,?) ON CONFLICT(dev) DO UPDATE SET last=excluded.last", (new, int(time.time() * 1000)))
                    SHARE_META.pop(old, None); SHARE_JOIN.pop(old, None)
                c.execute("UPDATE shares SET reg=?, dev=? WHERE name=?", (reg, new, name))
                c.commit()
                share_meta(new, label, model, reg)
                STATS_CACHE.clear()
                d = DDB.get(new)
                return self.send(200, {"ok": True, "dev": new, "joined": bool(d and d[3])})
            if b.get("action") == "pilot":
                name = share_name(b.get("name"))
                pilot = re.sub(r"\s+", " ", str(b.get("pilot") or "")).strip()[:40] or None
                if not name or not c.execute("UPDATE shares SET pilot=?, hide=? WHERE name=?", (pilot, 1 if b.get("hide") else 0, name)).rowcount:
                    return self.send(404, {"error": "no such tracker"})
                c.commit()
                share_meta(*c.execute("SELECT dev," + SHARE_SHOWN + ",model,reg FROM shares WHERE name=?", (name,)).fetchone())
                return self.send(200, {"ok": True})
            if b.get("action") == "remove_phone":
                c.execute("DELETE FROM phones WHERE id=?", (str(b.get("id") or "").lower(),))
                c.commit()
                PHONE_IDS.pop(str(b.get("id") or "").lower(), None)
                return self.send(200, {"ok": True})
            return self.send(400, {"error": "unknown action"})
        finally:
            pool_put(c)

    def phone(self, q, body):
        if not OPT.get("phone", True):
            return self.send(403, {"error": "phone tracking is switched off on this server"})
        try:
            n, dev = phone_ingest(q, body)
        except ValueError as e:
            phone_reject(q, body, str(e))
            return self.send(400, {"error": str(e)})
        return self.send(200, {"ok": True, "stored": n, "dev": dev})

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", OPT["cors_origin"])
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Max-Age", "86400")
        self.end_headers()

    def do_POST(self):
        try:
            u = urlparse(self.path)
            path = u.path.rstrip("/")
            if path in ("/api/phone", "/phone", ""):   # "" = server address entered without a path
                n = int(self.headers.get("Content-Length") or 0)
                return self.phone(parse_qs(u.query), self.rfile.read(min(n, 1 << 20)) if n else b"")
            if path == "/api/admin":
                n = int(self.headers.get("Content-Length") or 0)
                return self.admin_post(json.loads(self.rfile.read(min(n, 4096)) or b"{}"))
            if path != "/api/mapshare":
                # something that looks like Traccar Client sent to a wrong address: note it for the admin page
                qq = parse_qs(u.query)
                if "lat" in qq or "latitude" in qq or "id" in qq:
                    phone_reject(qq, b"", "wrong server address", u.path)
                return self.send(404, {"error": "not found"})
            n = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(min(n, 4096)) or b"{}")
            name = share_name(body.get("share"))
            if not name:
                return self.send(400, {"error": "not a MapShare link or name"})
            c = pool_get()
            try:
                if body.get("remove"):
                    row = c.execute("SELECT dev, tok FROM shares WHERE name=?", (name,)).fetchone()
                    # with an admin key set: only the admin, or the browser that added this tracker (its token), may remove it
                    if OPT.get("admin_key") and str(body.get("key") or "") != OPT["admin_key"] and \
                            not (row and row[1] and str(body.get("tok") or "") == row[1]):
                        return self.send(403, {"error": "wrong admin key"})
                    dev = row[0] if row else share_dev(name)
                    c.execute("DELETE FROM shares WHERE name=?", (name,))
                    c.commit()
                    SHARE_META.pop(dev, None)
                    SHARE_JOIN.pop(dev, None)
                    return self.send(200, {"ok": True, "removed": name})
                if c.execute("SELECT COUNT(*) FROM shares").fetchone()[0] >= int(OPT.get("mapshare_max", 50)) and \
                        not c.execute("SELECT 1 FROM shares WHERE name=?", (name,)).fetchone():
                    return self.send(429, {"error": "too many MapShare links on this server"})
                existed = bool(c.execute("SELECT 1 FROM shares WHERE name=?", (name,)).fetchone())
                try:
                    dev, label, npts = share_add(c, name, str(body.get("password") or "")[:100])
                except urllib.error.HTTPError as e:
                    return self.send(400, {"error": "Garmin says HTTP %d (wrong name or password?)" % e.code})
                except ValueError as e:
                    return self.send(400, {"error": str(e)})
                tok = None
                if not existed:   # only whoever adds a tracker first gets the token to remove it later
                    tok = base64.urlsafe_b64encode(os.urandom(12)).decode()
                    c.execute("UPDATE shares SET tok=? WHERE name=?", (tok, name))
                    c.commit()
                return self.send(200, {"ok": True, "name": name, "dev": dev, "label": label, "points_24h": npts, "tok": tok})
            finally:
                pool_put(c)
        except Exception as e:
            traceback.print_exc()
            return self.send(500, {"error": str(e)})

    def do_GET(self):
        try:
            u = urlparse(self.path)
            q = parse_qs(u.query)
            path = u.path.rstrip("/") or "/"
            note_view(q)
            now = int(time.time() * 1000)
            frm, to, since = qint(q, "from", now - 86400000), qint(q, "to", now + 3600000), qint(q, "since", -1)
            step = qint(q, "step", 0)
            if path in ("/api/phone", "/phone", "/") and ("lat" in q or "latitude" in q):
                return self.phone(q, b"")
            if path == "/":
                return self.send(200, STATUS_HTML, "text/html; charset=utf-8")
            if path == "/admin":
                return self.send(200, ADMIN_HTML, "text/html; charset=utf-8")
            if path in ("/api/sat", "/api/sat/info", "/api/sat/tile"):
                return self.sat(path, q)
            m = re.match(r"^/photo/(\d{1,2})/(\d{1,6})/(\d{1,6})\.jpg$", path)
            if m:        # hi-res photo background, see photo.py; the .jpg name lets Cloudflare keep copies too
                t = tuple(int(v) for v in m.groups())
                if not OPT.get("photo") or OPT.get("primary_url") or not PHOTO.inside(*t):
                    return self.send(410, {"ok": False, "reason": "not kept here"})   # not 404: that is an older server, which Glidar then stops asking
                b = PHOTO.get(*t)
                if not b:
                    return self.send(503, {"ok": False, "reason": "being fetched"})
                return self.send(200, b, "image/jpeg", cache="public, max-age=2592000")
            m = re.match(r"^/api/aircraft(?:/([0-9A-Fa-f]{6}))?$", path)
            if m:        # what the own ADS-B receiver hears, gliders excepted
                if m.group(1):
                    with RX_LOCK:
                        v = RX.get(m.group(1).upper())
                        v = dict(v, p=list(v["p"])) if v else None
                    return self.send(200, {"now": now, "ac": v})
                try:
                    bb = [float(v) for v in q["bbox"][0].split(",")] if q.get("bbox") else None
                    bb = bb if bb and len(bb) == 4 else None
                except ValueError:
                    bb = None
                return self.send(200, {"now": now, "ok": STATE["receiver_ok"], "ac": rx_list(bb, now)})
            if path == "/phone":
                return self.send(200, PHONE_HTML.replace("KEY?", "true?" if OPT.get("phone_key") else "false?"), "text/html; charset=utf-8")
            try:
                c = pool_get()
            except queue.Empty:
                return self.send(503, {"error": "busy, try again"})
            try:
                if path == "/api/status":
                    day0 = now - 86400000
                    n_ac, n_pts = c.execute("SELECT COUNT(DISTINCT dev), COUNT(*) FROM pts WHERE t>?", (day0,)).fetchone()
                    return self.send(200, dict(STATE, ok=True, version=VERSION, now=now, role="backup" if OPT.get("primary_url") else "main", backup_url=OPT.get("backup_url") or None, sync=SYNC if OPT.get("primary_url") else None, auto_update=UPD["msg"] if OPT.get("primary_url") else None,
                                               regions=[list(r) for r in OPT["regions"]],
                                               navigator=sorted(NAVI.values(), key=lambda v: -v["t"])[:40],
                                               aircraft_24h=n_ac, points_24h=n_pts, retention_days=OPT["retention_days"], fds=fd_count(), rss_mb=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024),
                                               db_mb=round(os.path.getsize(DB) / 1e6, 1) if os.path.exists(DB) else 0,
                                               photo=PHOTO.STATE if OPT.get("photo") and not OPT.get("primary_url") else None,
                                               sat_src={"meteosat": SAT.STATE.get("latest"), "meteosat_error": SAT.STATE.get("error"), "himawari": SAT.HSTATE.get("latest"), "himawari_error": SAT.HSTATE.get("error"), "himawari_checked": int(SAT.HSTATE.get("checked") or 0), "goes": SAT.GSTATE.get("latest"), "goes_error": SAT.GSTATE.get("error")} if SAT else None))
                if path == "/api/selfupdate":
                    # on demand (admin key): this backup checks the add-on store now and updates itself if there is a newer Glidar
                    if not OPT.get("admin_key") or q.get("key", [""])[0] != OPT.get("admin_key"):
                        return self.send(403, {"error": "admin key"})
                    UPD["t"] = 0
                    self_update("on request")
                    return self.send(200, {"ok": True, "version": VERSION, "result": UPD["msg"] or "nothing newer in the add-on store"})
                if path == "/api/convek":
                    with CVK_LOCK:
                        return self.send(200, CVK if CVK.get("fields") else {"ok": False, "errors": CVK.get("errors", []), "bbox": OPT["convek_bbox"],
                                                                             "reason": "no forecast yet" if OPT["convek_key"] else "no API key configured"})
                if path == "/api/heat":      # the finished heatmap of one area, see heat.py
                    if not HEAT or OPT.get("primary_url") or q.get("site", [""])[0] not in HEAT.AREAS:
                        return self.send(404, {"error": "no heatmap here"})
                    try:
                        hit = HEAT.answer(c, DATA, q["site"][0], q)
                    except KeyError:
                        return self.send(404, {"error": "no such map"})
                    return self.send_cached(hit) if hit else self.send(503, {"error": "being added up, try again later"})
                if path == "/api/stats":
                    # the statistics change once a day, but every Glidar page load asks for them: keep the
                    # finished (compressed) answer instead of rebuilding several MB of JSON each time
                    ck = (self.path.split("?", 1) + [""])[1]
                    hit = STATS_CACHE.get(ck)
                    if hit:
                        return self.send_cached(hit)
                    bb = [float(v) for v in (q.get("bbox", ["-90,-180,90,180"])[0]).split(",")]
                    ex = [d for d in (q.get("exclude", [""])[0]).split(",") if re.fullmatch(r"\d{4}-\d\d-\d\d", d)]
                    exs = ",".join("?" * len(ex)) or "''"
                    days = c.execute(f"SELECT day,flights FROM stat_days WHERE day NOT IN ({exs}) ORDER BY day", ex).fetchall()
                    cl = c.execute(f"SELECT day,fh,ph,t,lat,lon,a0,a1,rate,gain,we,wn FROM stat_climbs WHERE lat BETWEEN ? AND ? AND lon BETWEEN ? AND ? AND day NOT IN ({exs})",
                                   (bb[0], bb[2], bb[1], bb[3], *ex)).fetchall()
                    vi = c.execute(f"SELECT substr(day,6,2)+0,ci,cj,m,SUM(n) FROM stat_vis2 WHERE ci BETWEEN ? AND ? AND cj BETWEEN ? AND ? AND day NOT IN ({exs}) GROUP BY 1,2,3,4",
                                   (int(bb[0] * 100), int(bb[2] * 100), int(bb[1] * 100), int(bb[3] * 100), *ex)).fetchall()
                    nt = [d for (d,) in c.execute("SELECT DISTINCT day FROM stat_vis2 WHERE m=0")]
                    # visits: [month, ci, cj, mask of local half hours (bit k = k*30 min, 0 = unknown), flights]
                    raw = json.dumps({"days": days, "climbs": cl, "visits": vi, "cell": 0.01, "notime": nt, "v": 2}, separators=(",", ":")).encode()
                    hit = (raw, gzip.compress(raw, 6))
                    if len(STATS_CACHE) >= 16:
                        STATS_CACHE.pop(next(iter(STATS_CACHE)))
                    STATS_CACHE[ck] = hit
                    return self.send_cached(hit)
                if path == "/api/admin":
                    if OPT.get("admin_key") and (q.get("key") or [""])[0] != OPT["admin_key"]:
                        return self.send(403, {"error": "wrong admin key"})
                    sh = []
                    for name, dev, label, model, reg, added, last_t, last_poll, err, pilot, hide in c.execute(
                            "SELECT name,dev,label,model,reg,added,last_t,last_poll,err,pilot,hide FROM shares ORDER BY added").fetchall():
                        lp = c.execute("SELECT t,lat,lon,alt FROM pts WHERE dev=? ORDER BY t DESC LIMIT 1", (dev,)).fetchone()
                        d = DDB.get(dev)
                        sh.append({"name": name, "kind": "SPOT" if name.startswith("spot:") else "inReach", "dev": dev, "label": label, "pilot": pilot or "", "hide": bool(hide),
                                   "model": model, "reg": reg, "joined": bool(d and d[3]), "glider": (d[0] + (" " + d[1] if d[1] else "")) if d and d[3] else "",
                                   "added": added, "last_t": last_t, "last_poll": last_poll, "err": err,
                                   "last": [lp[0], lp[1] / 1e5, lp[2] / 1e5, lp[3]] if lp else None})
                    ph = []
                    for i, dev, label, first, last_t, n in c.execute("SELECT id,dev,label,first,last_t,n FROM phones ORDER BY last_t DESC").fetchall():
                        d = DDB.get(dev)
                        ph.append({"id": i, "label": label, "dev": dev, "glider": (d[0] + (" " + d[1] if d[1] else "")) if d and d[3] else "",
                                   "first": first, "last_t": last_t, "n": n})
                    known = {p["id"] for p in ph}
                    for p in ph:
                        s_ = PHONE_SEEN.get(p["id"])
                        if s_:
                            p["seen"] = s_
                    for k, s_ in PHONE_SEEN.items():
                        if k not in known:
                            ph.append({"id": k, "label": s_["label"], "dev": s_["dev"], "glider": "", "first": s_["t"], "last_t": None, "n": 0, "seen": s_})
                    return self.send(200, {"now": now, "shares": sh, "phones": ph, "rejected": sorted(PHONE_REJ, key=lambda r: -r["t"]), "max": int(OPT.get("mapshare_max", 50)),
                                           "key": bool(OPT.get("admin_key"))})
                if path == "/api/wind":
                    try:
                        s_, w_, n_, e_ = (float(v) for v in q.get("bbox", [""])[0].split(","))
                        at = q.get("t", [""])[0]
                        return self.send(200, wind_grid(s_, n_, w_, e_, int(at) if at.isdigit() else None))
                    except ValueError as e:
                        return self.send(400, {"error": str(e) or "bbox=south,west,north,east"})
                    except Exception as e:
                        return self.send(503, {"error": "wind data not available: " + str(e)[:100]})
                if path == "/api/sync":
                    # for a backup server: trackers, phones and their recent positions (needs the admin key)
                    if not OPT.get("admin_key") or (q.get("key") or [""])[0] != OPT["admin_key"]:
                        return self.send(403, {"error": "wrong admin key"})
                    try:
                        since = max(now - 2 * 86400000, int(q.get("since", ["0"])[0]))
                    except ValueError:
                        since = now - 86400000
                    shares = [dict(zip(("name", "pw", "dev", "label", "model", "reg", "tok", "pilot", "hide"), r))
                              for r in c.execute("SELECT name,pw,dev,label,model,reg,tok,pilot,hide FROM shares")]
                    phones = [dict(zip(("id", "dev", "label", "first", "last_t", "n"), r))
                              for r in c.execute("SELECT id,dev,label,first,last_t,n FROM phones")]
                    devs = sorted({x["dev"] for x in shares} | {x["dev"] for x in phones})
                    pts = []
                    for d in devs:
                        pts += [[d] + list(r) for r in c.execute("SELECT t,lat,lon,alt,src FROM pts WHERE dev=? AND t>? ORDER BY t LIMIT 5000", (d, since))]
                    return self.send(200, {"now": now, "shares": shares, "phones": phones, "pts": pts, "version": VERSION,
                                           "regions": [list(r) for r in OPT["regions"]]})
                if path == "/api/netto":
                    # netto map: air going up or down along the gliders' paths in the last hour (see netto.py)
                    if NETTO is None:
                        return self.send(404, {"error": "needs numpy and Pillow"})
                    try:
                        te = min(int(q.get("t", [now])[0]), now)
                        near = tuple(float(x) for x in q["near"][0].split(","))[:2]
                    except Exception:
                        return self.send(400, {"error": "near=lat,lon and optional t"})
                    skip = {d for (d,) in c.execute("SELECT dev FROM ddb WHERE tracked=0")}
                    t_ = time.time()
                    r = NETTO.netto_map(c, te, near, os.path.join(DATA, "dem"), skip)
                    return self.send(200, r, extra={"Server-Timing": "netto;dur=%d" % ((time.time() - t_) * 1000)})
                if path == "/api/cloudbase":
                    # cloud base through the day near a site, for the 3D clouds (replay included), see cloudbase_day
                    try:
                        near = tuple(float(x) for x in q["near"][0].split(","))[:2]
                    except Exception:
                        return self.send(400, {"error": "near=lat,lon, from, to"})
                    return self.send(200, cloudbase_day(c, frm, min(to, now), near, now))
                if path == "/api/thermals":
                    try:
                        te = int(q.get("t", [now])[0])
                    except ValueError:
                        te = now
                    te = min(te, now)
                    return self.send(200, live_thermals(c, te))
                if path == "/api/origins":
                    # which airfield each aircraft took off from today: the field nearest to its first positions of
                    # the day (within 4 km). Glidar sends its list of fields; takeoffs don't change, so answers are kept.
                    try:
                        fl = [tuple(float(v) for v in f.split(",")[:2]) for f in q.get("fields", [""])[0].split(";") if f][:20]
                    except ValueError:
                        return self.send(400, {"error": "fields: lat,lon;lat,lon"})
                    day = frm
                    ck = (day, tuple(fl))
                    cache = ORIG_CACHE.setdefault(ck, {"t": 0, "o": {}, "seen": set()})
                    if len(ORIG_CACHE) > 8:
                        ORIG_CACHE.pop(next(iter(ORIG_CACHE)))
                    if now - cache["t"] > 60000 and fl:
                        la0, la1 = min(f[0] for f in fl) - 0.5, max(f[0] for f in fl) + 0.5
                        lo0, lo1 = min(f[1] for f in fl) - 0.6, max(f[1] for f in fl) + 0.6
                        devs = [d for (d,) in c.execute("SELECT DISTINCT dev FROM pts WHERE t>=? AND lat BETWEEN ? AND ? AND lon BETWEEN ? AND ?",
                                                        (day, round(la0 * 1e5), round(la1 * 1e5), round(lo0 * 1e5), round(lo1 * 1e5)))]
                        for dev in devs:
                            if dev in cache["seen"]:
                                continue
                            rows = c.execute("SELECT t,lat,lon FROM pts WHERE dev=? AND t>=? ORDER BY t LIMIT 400", (dev, day)).fetchall()
                            if not rows:
                                continue
                            t0 = rows[0][0]
                            best, bd = None, 4.0
                            for t, la, lo in rows:
                                if t - t0 > 20 * 60000:
                                    break
                                for i, (fa, fo) in enumerate(fl):
                                    d_ = hav(la / 1e5, lo / 1e5, fa, fo)
                                    if d_ < bd:
                                        best, bd = i, d_
                            if best is not None:
                                cache["o"][dev] = best
                            if now - t0 > 20 * 60000 or best is not None:
                                cache["seen"].add(dev)   # decided (or its first 20 min are over): no need to look again
                        cache["t"] = now
                    return self.send(200, {"now": now, "o": cache["o"]})
                if path == "/api/mapshare":
                    rows = c.execute("SELECT name,dev," + SHARE_SHOWN + ",model,last_t,last_poll,err FROM shares ORDER BY name").fetchall()
                    return self.send(200, {"shares": [dict(zip(("name", "dev", "label", "model", "last_t", "last_poll", "err"), r)) for r in rows]})
                if path == "/api/flown":
                    # free distance since `since` (ms, Glidar sends local midnight) per aircraft, in km; cached 5 minutes
                    since = qint(q, "since", now - 86400000)
                    since = max(since, now - 36 * 3600000)
                    key = since // 60000
                    hit = FLOWN.get(key)
                    if not hit or now - hit[0] > 300000:
                        hit = (now, flown_since(c, since))
                        FLOWN.clear()
                        FLOWN[key] = hit
                    # names (competition id, else registration) only for aircraft whose owners allow it in the OGN database; no tow planes
                    km_ = {k: v for k, v in hit[1].items() if k not in NONGL}
                    nm_ = {}
                    for k in km_:
                        d = DDB.get(k)
                        if d and d[3]:
                            nm_[k] = d[1] or d[0]
                    return self.send(200, {"now": now, "since": since, "km": km_, "dur": {k: DUR[k] for k in km_ if k in DUR}, "n": nm_})
                if path == "/api/recent":
                    age = qint(q, "age", 1800) * 1000
                    out = {}
                    for name, dev, label, model, reg in c.execute("SELECT name,dev," + SHARE_SHOWN + ",model,reg FROM shares").fetchall():
                        rows = c.execute("SELECT t,lat,lon,alt FROM pts WHERE dev=? AND t>? ORDER BY t DESC LIMIT 2", (dev, now - age)).fetchall()
                        if rows:
                            d = DDB.get(dev)
                            ok = d and d[3]
                            out[dev] = {"y": 1, "r": d[0] if ok else (reg or label or "inReach"), "c": d[1] if ok else "", "m": model, "src": "inreach",
                                        "p": [[t, la / 1e5, lo / 1e5, al] for t, la, lo, al in reversed(rows)]}
                    for dev, ts in list(ADSB_SEEN.items()):
                        if ts < now - age or dev in out or dev in NONGL:
                            continue
                        rows = c.execute("SELECT t,lat,lon,alt FROM pts WHERE dev=? AND t>? ORDER BY t DESC LIMIT 3", (dev, now - age)).fetchall()
                        if rows:
                            d, am = DDB.get(dev), ADSB_META.get(dev, ("", ""))
                            out[dev] = {"y": 1, "r": (d[0] if d and d[3] else "") or am[0], "c": d[1] if d and d[3] else "",
                                        "m": (d[2] if d else "") or am[1], "src": "adsb", "adsb_t": ts,
                                        "p": [[t, la / 1e5, lo / 1e5, al] for t, la, lo, al in reversed(rows)]}
                    for dev, ts in list(PHONE_LAST.items()):
                        if ts < now - age or dev in out:
                            continue
                        rows = c.execute("SELECT t,lat,lon,alt FROM pts WHERE dev=? AND t>? ORDER BY t DESC LIMIT 3", (dev, now - age)).fetchall()
                        if rows:
                            d = DDB.get(dev)
                            ok = d and d[3]
                            out[dev] = {"y": 1, "r": (d[0] if ok else "") or PHONE_META.get(dev, ""), "c": d[1] if ok else "",
                                        "m": (d[2] if d else "") or "Phone", "src": "phone", "phone_t": ts,
                                        "p": [[t, la / 1e5, lo / 1e5, al] for t, la, lo, al in reversed(rows)]}
                    if q.get("ogn", ["0"])[0] == "1":
                        # live OGN gliders as well, for Glidar when it can't reach live.glidernet.org itself (blocked networks)
                        try:
                            bb = [float(v) for v in q.get("bbox", [""])[0].split(",")] if q.get("bbox") else None
                        except ValueError:
                            bb = None
                        cur = {}
                        for dev, t, la, lo, al, ty in c.execute("SELECT p.dev,p.t,p.lat,p.lon,p.alt,a.typ FROM pts p JOIN ac a ON a.dev=p.dev WHERE p.t>? ORDER BY p.dev,p.t",
                                                                (now - min(age, 600000),)):
                            if dev in out:
                                continue
                            L = cur.setdefault(dev, [ty, []])
                            L[1].append([t, la / 1e5, lo / 1e5, al])
                        for dev, (ty, pts) in cur.items():
                            if bb:      # only its points inside the box: the same ID may be flying on another continent
                                pts = [p for p in pts if bb[0] <= p[1] <= bb[2] and bb[1] <= p[2] <= bb[3]]
                                if not pts:
                                    continue
                            d = DDB.get(dev)
                            ok = d and d[3]
                            out[dev] = {"y": ty or 1, "r": d[0] if ok else "", "c": d[1] if ok else "", "m": d[2] if d else "", "src": "ogn", "p": pts[-4:]}
                    return self.send(200, {"now": now, "ac": out})
                if path == "/api/tracks":
                    ids = [x.strip().upper() for x in q.get("ids", [""])[0].split(",") if x.strip()]
                    bb = q.get("bbox", [None])[0]
                    if not ids:
                        # only aircraft that were inside the box: the recorder covers several regions, and
                        # reading every aircraft of the day first made replay slow and could cut off local ones
                        if bb:
                            s_, w_, n_, e_ = (round(float(x) * 1e5) for x in bb.split(","))
                            rows = c.execute("SELECT dev, COUNT(*) n FROM pts WHERE t>=? AND t<=? AND lat BETWEEN ? AND ? "
                                             "AND lon BETWEEN ? AND ? GROUP BY dev ORDER BY n DESC",
                                             (max(frm, since), to, s_, n_, w_, e_)).fetchall()
                        else:
                            rows = c.execute("SELECT DISTINCT dev FROM pts WHERE t>=? AND t<=?", (max(frm, since), to)).fetchall()
                        ids = [r[0] for r in rows]
                    ids = ids[:300]
                    near = None
                    try:
                        if q.get("near"):
                            near = tuple(float(x) for x in q["near"][0].split(","))[:2]
                        elif bb:
                            b4 = [float(x) for x in bb.split(",")]
                            near = ((b4[0] + b4[2]) / 2, (b4[1] + b4[3]) / 2)
                    except Exception:
                        near = None
                    out = track_query(c, ids, frm, to, since, step, near)
                    if bb:
                        s, w, n, e = (float(x) for x in bb.split(","))
                        out = {k: v for k, v in out.items() if any(s <= p[1] <= n and w <= p[2] <= e for p in v["p"])}
                    return self.send(200, {"now": now, "ac": out})
                m = re.match(r"^/api/(track|igc)/([0-9A-Fa-f]{6})$", path)
                if m:
                    dev = m.group(2).upper()
                    try:
                        near = tuple(float(x) for x in q["near"][0].split(","))[:2] if q.get("near") else None
                    except Exception:
                        near = None
                    out = track_query(c, [dev], frm, to, since, step, near)
                    if m.group(1) == "track":
                        return self.send(200, {"now": now, "ac": out})
                    if dev not in out:
                        return self.send(404, {"error": "no track"})
                    return self.send(200, igc(dev, out[dev]), "text/plain",
                                     {"Content-Disposition": f'attachment; filename="{dev}.igc"'})
                return self.send(404, {"error": "not found"})
            finally:
                pool_put(c)
        except Exception as e:
            traceback.print_exc()
            try:
                self.send(500, {"error": str(e)})
            except Exception:
                pass


# ---------------- Thermal statistics from OGN tracks (nightly) ----------------
# Each finished UTC day: find every glider flight, its climbs (>= 60 s circling, >= 80 m gain) and the
# 0.01-degree cells it passed within 1.5 km of. Only these anonymous totals are kept for the long term;
# the flight id is a salted hash per day, the pilot id a salted hash, never the device or registration.
# Gliders whose owners chose "no tracking" in the OGN database are left out entirely.
FLOWN = {}


FREE_C = {}   # dev -> (number of points, last time, km): only tracks with new points are worked out again
DUR = {}      # dev -> seconds in the air today (for the average speed)


def _down(h, n):
    """the n most telling points of a track (Douglas-Peucker order) plus its lowest point, like Glidar's own scorer"""
    N = len(h)
    if N <= n:
        return h
    k = math.cos(math.radians(h[0][1]))
    X = np.array([q[2] * 111.2 * k for q in h])
    Y = np.array([q[1] * 111.2 for q in h])
    imp = np.zeros(N)
    imp[0] = imp[-1] = 1e9
    st = [(0, N - 1)]
    while st:
        a, b = st.pop()
        if b - a < 2:
            continue
        dx, dy = X[b] - X[a], Y[b] - Y[a]
        L = math.hypot(dx, dy)
        xs, ys = X[a + 1:b], Y[a + 1:b]
        d = np.abs(dx * (Y[a] - ys) - dy * (X[a] - xs)) / L if L > 1e-6 else np.hypot(xs - X[a], ys - Y[a])
        m = int(np.argmax(d)) + a + 1
        imp[m] = d[m - a - 1]
        st += [(a, m), (m, b)]
    alts = np.array([q[3] if q[3] > 0 else 1e9 for q in h])
    imp[int(np.argmin(alts))] = 1e9
    ix = sorted(np.argsort(-imp, kind="stable")[:n])
    return [h[i] for i in ix]


def free_km(h):
    """WeGlide-style free distance: start, up to 5 turnpoints, finish (6 legs), the finish no more than 1000 m below
    the start. Same method as the distance on Glidar's glider card."""
    if len(h) < 3:
        return 0
    p = _down(h, 220)
    n = len(p)
    la = np.radians([q[1] for q in p])
    lo = np.radians([q[2] for q in p])
    alt = np.array([q[3] for q in p], dtype=float)
    dl = la[:, None] - la[None, :]
    dn = lo[:, None] - lo[None, :]
    D = 12742 * np.arcsin(np.sqrt(np.clip(np.sin(dl / 2) ** 2 + np.cos(la)[:, None] * np.cos(la)[None, :] * np.sin(dn / 2) ** 2, 0, 1)))
    up = np.triu(np.ones((n, n), dtype=bool))          # i <= j: legs go forward in time
    best = 0.0
    for T in sorted(set((np.floor((alt + 1000) / 50) * 50).tolist())):
        Lv = np.where(alt <= T, 0.0, -np.inf)
        for _ in range(6):
            Lv = np.max(np.where(up, Lv[:, None] + D, -np.inf), axis=0)
        ok = (alt + 1000 >= T) & (alt + 1000 < T + 50)
        if ok.any():
            best = max(best, float(np.max(np.where(ok, Lv, -np.inf))))
    return best


def sane_track(h):
    """points (t, lat, lon, alt) in degrees: only those of one region (the same ID can fly on two continents) and none
    the glider could not have reached from the point before (over 350 km/h)"""
    if len(OPT["regions"]) > 1 and h and (max(q[1] for q in h) - min(q[1] for q in h) > 9 or max(q[2] for q in h) - min(q[2] for q in h) > 9):
        reg = [region_of(q[1], q[2]) for q in h]
        g = max(set(reg), key=reg.count)
        la0, lo0 = OPT["regions"][g][:2]
        h = [q for q in h if hav(q[1], q[2], la0, lo0) < 2500]
    out, rej = [], 0
    for q in h:
        if out:
            dt = (q[0] - out[-1][0]) / 3.6e6
            if dt <= 0:
                continue
            if _km(out[-1], q) / dt > 350:
                rej += 1
                if rej < 3:
                    continue
                out.pop()
            rej = 0
        out.append(q)
    return out


def flown_since(c, since):
    """km per aircraft since `since`: the free distance (as Glidar's glider card shows it) when numpy is there,
    otherwise the track measured in steps of at least 3 km (no thermal circling), airborne parts only"""
    tracks = {}
    for dev, t, la, lo, al, sc in c.execute("SELECT dev,t,lat,lon,alt,src FROM pts WHERE t>=? ORDER BY dev,t", (since,)):
        tracks.setdefault(dev, []).append((t, la / 1e5, lo / 1e5, al or 0, sc))
    out = {}
    for dev, h in tracks.items():
        h = [q[:4] for q in drop_fast_adsb(h, 1)]
        if garbled(h, 1):
            continue
        h = sane_track(h)
        if not h:
            continue
        if np is not None:
            key = (len(h), h[-1][0], since)
            hit = FREE_C.get(dev)
            # a glider's free distance is worked out again at most every 10 minutes, and only when it has new points
            if hit and (hit[0] == key or (hit[0][2] == since and time.time() - hit[2] < 600)):
                v, du = hit[1], hit[3]
            else:
                # only the airborne stretch matters: drop points before take-off and after landing (< 30 km/h)
                fast = [i for i in range(1, len(h)) if h[i][0] > h[i - 1][0] and _km(h[i - 1], h[i]) / ((h[i][0] - h[i - 1][0]) / 3.6e6) >= 30]
                v = free_km(h[max(0, fast[0] - 1):fast[-1] + 1]) if fast else 0
                du = round((h[fast[-1]][0] - h[max(0, fast[0] - 1)][0]) / 1000) if fast else 0     # seconds in the air
                FREE_C[dev] = (key, v, time.time(), du)
        else:
            v = 0.0
            anc = prev = None
            for q in h:
                if anc is None:
                    anc = prev = q
                    continue
                dt = q[0] - prev[0]
                if dt > 600000 or (dt > 60000 and not 30 <= _km(prev, q) / (dt / 3.6e6) <= 400):
                    anc = q
                elif dt > 0:
                    d = _km(anc, q)
                    if d >= 3:
                        v += d
                        anc = q
                prev = q
        if v >= 1:
            out[dev] = round(v, 1)
            if np is not None and du:
                DUR[dev] = du
    return out


def _salt():
    f = os.path.join(DATA, "stat_salt")
    if not os.path.exists(f):
        open(f, "w").write(hashlib.sha1(os.urandom(32)).hexdigest())
    return open(f).read().strip()


def _hd(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (a[1], a[2], b[1], b[2]))
    y = math.sin(lo2 - lo1) * math.cos(la2)
    x = math.cos(la1) * math.sin(la2) - math.sin(la1) * math.cos(la2) * math.cos(lo2 - lo1)
    return math.degrees(math.atan2(y, x))


def _km(a, b):
    k = math.cos(math.radians(a[1]))
    return math.hypot((b[1] - a[1]) * 111.2, (b[2] - a[2]) * 111.2 * k)


def _windfit(seg):
    if len(seg) < 20:
        return None
    K0 = math.cos(math.radians(seg[0][1]))
    xy = [((f[2] - seg[0][2]) * 111320 * K0, (f[1] - seg[0][1]) * 111320, f[0]) for f in seg]
    hds = [math.atan2(b[0] - a[0], b[1] - a[1]) for a, b in zip(xy, xy[1:])]
    acc = 0; start = 0; cents = []
    for k in range(1, len(hds)):
        d = (hds[k] - hds[k - 1] + math.pi) % (2 * math.pi) - math.pi; acc += d
        if abs(acc) >= 2 * math.pi:
            pts = xy[start:k + 1]
            cents.append((sum(p[0] for p in pts) / len(pts), sum(p[1] for p in pts) / len(pts), sum(p[2] for p in pts) / len(pts)))
            acc = 0; start = k + 1
    if len(cents) < 3:
        return None
    t = [c[2] for c in cents]; tm = sum(t) / len(t); vt = sum((x - tm) ** 2 for x in t)
    if vt <= 0:
        return None
    return (round(sum(c[0] * (c[2] - tm) for c in cents) / vt, 2), round(sum(c[1] * (c[2] - tm) for c in cents) / vt, 2))


def _climbs(s, mindur=60, mingain=80):
    """Circling climbs in one flight s=[(t, lat, lon, alt)] (>= 4 s apart): (t0, t1, lat, lon, a0, a1, rate, lat_top, lon_top, wind)."""
    n = len(s); turn = [0.0] * n
    for i in range(1, n - 1):
        d = (_hd(s[i], s[i + 1]) - _hd(s[i - 1], s[i]) + 540) % 360 - 180
        dt = s[i + 1][0] - s[i - 1][0]
        turn[i] = d / (dt / 2) if dt else 0
    circ = [abs(sum(turn[max(0, i - 3):i + 3]) / max(1, len(turn[max(0, i - 3):i + 3]))) > 6 for i in range(n)]
    out = []; i = 0
    while i < n - 1:
        if circ[i]:
            j = i
            while j < n - 1 and (circ[j] or any(circ[j:j + 8])):
                j += 1
            while j > i and not circ[j]:      # end the climb at the last circle, not on the straight after it
                j -= 1
            seg = s[i:j + 1]; dur = s[j][0] - s[i][0]; gain = s[j][3] - s[i][3]
            if dur >= mindur and gain >= mingain and gain / dur <= 15 and all(b[0] - a[0] <= 60 for a, b in zip(seg, seg[1:])):
                top = [f for f in seg if f[0] >= s[j][0] - 60]     # the last minute of circling: where the thermal is now
                out.append((s[i][0], s[j][0], sum(f[1] for f in seg) / len(seg), sum(f[2] for f in seg) / len(seg), s[i][3], s[j][3],
                            round(gain / dur, 2), sum(f[1] for f in top) / len(top), sum(f[2] for f in top) / len(top), _windfit(seg)))
            i = j + 1
        else:
            i += 1
    return out


LTH_CACHE = {}   # (end minute) -> live thermals
REL = {}         # (dev, 5-minute slot) -> release time of the flight then (see _released)
CB_CACHE = {}    # (from, near) -> (computed at, result)
CBF_CACHE = {}   # (near, day or 'live') -> (fetched at, points)
CBF_LOCK = threading.Lock()


def cb_forecast(near, frm, to, now):
    """Forecast cloud base from Open-Meteo on a 5 x 5 grid about 150 km apart around near: cumulus base about 125 m above the
    ground per degree between temperature and dew point; where that is above the boundary layer (dry thermals, a blue day)
    the top of the boundary layer instead, marked blue. Live data is fetched every 3 hours (Open-Meteo counts every grid
    point as a call); a past day is fetched once and kept. Returns [{la, lo, r: [[t ms, base m MSL, blue 0/1], ...]}]."""
    live = to > now - 2 * 86400000
    key = (round(near[0], 1), round(near[1], 1), "live" if live else time.strftime("%Y-%m-%d", time.gmtime(frm / 1000)))
    with CBF_LOCK:
        hit = CBF_CACHE.get(key)
    if hit and (not live or now - hit[0] < 3 * 3600000 or now - hit[2] < 1800000):
        return hit[1]
    kc = max(.2, math.cos(math.radians(near[0]))); d = 1.4
    lats = [round(near[0] + (j - 2) * d, 3) for j in range(5) for i in range(5)]
    lons = [round(near[1] + (i - 2) * d / kc, 3) for j in range(5) for i in range(5)]
    when = "&past_days=1&forecast_days=2" if live else (
        "&start_date=" + time.strftime("%Y-%m-%d", time.gmtime(frm / 1000 - 43200)) + "&end_date=" + time.strftime("%Y-%m-%d", time.gmtime(to / 1000)))
    url = ("https://api.open-meteo.com/v1/forecast?latitude=" + ",".join(map(str, lats)) + "&longitude=" + ",".join(map(str, lons)) +
           "&hourly=temperature_2m,dew_point_2m,boundary_layer_height&timezone=GMT" + when)
    pts = []
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "ogn-track-recorder/" + VERSION + " (glidar.org)"})
        with urllib.request.urlopen(req, timeout=40) as r:
            js = json.load(r)
        for o in (js if isinstance(js, list) else [js]):
            H = o.get("hourly") or {}; el = o.get("elevation") or 0; rr = []
            for i, ts in enumerate(H.get("time") or []):
                T = (H.get("temperature_2m") or [None])[i]; Td = (H.get("dew_point_2m") or [None])[i]; bl = (H.get("boundary_layer_height") or [None])[i]
                if T is None or Td is None:
                    continue
                lcl = 125 * max(0, T - Td); blue = 1 if bl is not None and lcl > bl + 200 else 0
                rr.append([calendar.timegm(time.strptime(ts, "%Y-%m-%dT%H:%M")) * 1000, int(el + (bl if blue else lcl)), blue])
            pts.append({"la": o.get("latitude"), "lo": o.get("longitude"), "r": rr})
    except Exception as e:
        log(f"cloud base forecast: Open-Meteo did not answer ({str(e)[:80]})")
        if hit:
            with CBF_LOCK:
                CBF_CACHE[key] = (hit[0], hit[1], now)
            return hit[1]
        return []
    with CBF_LOCK:
        CBF_CACHE[key] = (now, pts, now)
        if len(CBF_CACHE) > 40:
            CBF_CACHE.pop(next(iter(CBF_CACHE)))
    return pts


# High mountains where the coarse forecast is far too low: the nearest point can be in a valley while the gliders are over 5000 m
# peaks beside it. (lat min, lat max, lat step, lon min, lon max, lon step) of a finer grid, used when `near` is inside it.
CB_MTN = [(-35.4, -31.4, .4, -71.1, -69.35, .25)]      # the Andes at Santiago


def cb_parcel(el, T, Td, tl, z700):
    """How high thermals get (m MSL) from ground at el, for a forecast temperature profile tl {hPa: deg C}: the lower of the
    cumulus base and the height where air 1 degree warmer than the ground forecast stops rising. Over high ground (from
    2000 m, fully from 4000 m) only the latter: sunlit slopes send up warmer, drier air than the model's average square.
    Checked for 25 December 2026 at Santiago against GOES-19 cloud tops (over ground above 2000 m 0.9 km above this base in
    the median; 1.8-2.6 km with the coarse points) and the tops of climbs in circles (straight flight may be wave, above cloud).
    Returns (base, dry thermals 0/1)."""
    th = lambda a, b: 29.27 * ((tl[a] + tl[b]) / 2 + 273.15) * math.log(a / b)
    z = {700: z700, 850: z700 - th(850, 700), 600: z700 + th(700, 600)}
    z[500] = z[600] + th(600, 500); z[400] = z[500] + th(500, 400)
    pr = [(el, T)] + [(z[l], tl[l]) for l in (850, 700, 600, 500, 400) if z[l] > el + 80]
    lcl = el + 125 * max(0, T - Td); top = pr[-1][0]
    for (za, ta), (zb, tb) in zip(pr, pr[1:]):
        db = T + 1 - .0098 * (zb - el) - tb
        if db < 0:
            da = max(0, T + 1 - .0098 * (za - el) - ta)
            top = za + (zb - za) * da / (da - db)
            break
    w = max(0, min(1, (el - 2000) / 2000))
    v = lcl if top - el < 300 else min(lcl, top)      # no thermals yet: where cumulus would be
    return int(max(v + (max(top, v) - v) * w, el + 600 * w)), 1 if lcl > top + 200 else 0


def cb_fine(near, frm, to, now):
    """The finer cloud base forecast (ICON through Open-Meteo) for a site in CB_MTN, [] elsewhere. Same form as cb_forecast.
    Live data is fetched every 6 hours, as often as the model runs."""
    g = next((g for g in CB_MTN if g[0] <= near[0] <= g[1] and g[3] <= near[1] <= g[4]), None)
    if not g:
        return []
    live = to > now - 2 * 86400000
    key = ("fine", g, "live" if live else time.strftime("%Y-%m-%d", time.gmtime(frm / 1000)))
    with CBF_LOCK:
        hit = CBF_CACHE.get(key)
    if hit and ((hit[1] and (not live or now - hit[0] < 6 * 3600000)) or now - hit[2] < 1800000):
        return hit[1]
    P = [(round(g[0] + j * g[2], 3), round(g[3] + i * g[5], 3)) for j in range(int((g[1] - g[0]) / g[2] + 1.01))
         for i in range(int((g[4] - g[3]) / g[5] + 1.01))]
    when = "&past_days=1&forecast_days=2" if live else (
        "&start_date=" + time.strftime("%Y-%m-%d", time.gmtime(frm / 1000)) + "&end_date=" + time.strftime("%Y-%m-%d", time.gmtime(to / 1000)))
    # elevation=nan: temperatures at the model's own ground, which is what its profile belongs to
    url = ("https://api.open-meteo.com/v1/forecast?latitude=" + ",".join(str(p[0]) for p in P) + "&longitude=" + ",".join(str(p[1]) for p in P) +
           "&elevation=" + ",".join(["nan"] * len(P)) + "&models=icon_seamless&hourly=temperature_2m,dew_point_2m,geopotential_height_700hPa," +
           ",".join(f"temperature_{l}hPa" for l in (850, 700, 600, 500, 400)) + "&timezone=GMT" + when)
    pts = []
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "ogn-track-recorder/" + VERSION + " (glidar.org)"})
        with urllib.request.urlopen(req, timeout=40) as r:
            js = json.load(r)
        for (la, lo), o in zip(P, js if isinstance(js, list) else [js]):
            H = o["hourly"]; rr = []
            for i, ts in enumerate(H["time"]):
                T, Td, z7 = H["temperature_2m"][i], H["dew_point_2m"][i], H["geopotential_height_700hPa"][i]
                tl = {l: H[f"temperature_{l}hPa"][i] for l in (850, 700, 600, 500, 400)}
                if None in (T, Td, z7) or None in tl.values() or o.get("elevation") is None:
                    continue
                rr.append([calendar.timegm(time.strptime(ts, "%Y-%m-%dT%H:%M")) * 1000, *cb_parcel(o["elevation"], T, Td, tl, z7)])
            if rr:
                pts.append({"la": la, "lo": lo, "r": rr})
    except Exception as e:
        log(f"mountain cloud base: Open-Meteo did not answer ({str(e)[:80]})")
        pts = []
    with CBF_LOCK:
        # after a refusal the last data is kept and asked again after half an hour
        CBF_CACHE[key] = (now, pts, now) if pts else (hit[0] if hit else 0, hit[1] if hit else [], now)
        if len(CBF_CACHE) > 40:
            CBF_CACHE.pop(next(iter(CBF_CACHE)))
        return CBF_CACHE[key][1]


def _fc_at(pts, t, near, km=250):
    """Median forecast cloud base (m MSL) at time t over the forecast points within km of near, or None."""
    v = []
    for p in pts:
        if _km((0, near[0], near[1]), (0, p["la"], p["lo"])) > km or not p["r"]:
            continue
        b = min(p["r"], key=lambda x: abs(x[0] - t))
        if abs(b[0] - t) <= 5400000:
            v.append(b[1])
    v.sort()
    return v[len(v) // 2] if v else None




def _cb_est(tops, tt):
    """Cloud base from climbs around tt: the 60th percentile of tops from the hour before to the half hour after, + 120 m."""
    a = sorted(x[1] for x in tops if tt - 3600 <= x[0] <= tt + 1800)
    return a[int(len(a) * .6)] + 120 if len(a) >= 3 else None


def _cb_drop(tops, tt):
    """A lower cloud base shown by capped climbs (stopped while still climbing well) in the last half hour: at least 3,
    from at least 2 gliders. Their median + 120 m, or None. Only ever used to lower the estimate."""
    c = [x for x in tops if x[5] and tt - 1800 <= x[0] <= tt + 600]
    if len(c) < 3 or len({x[4] for x in c}) < 2:
        return None
    v = sorted(x[1] for x in c)
    return v[len(v) // 2] + 120


def cloudbase_day(c, frm, to, near, now):
    """Cloud base every 10 minutes between frm and to, within 250 km of near: the 60th percentile of the tops of good climbs
    (>= 0.8 m/s, not launches) in a window around each time, plus 120 m. Later climbs correct earlier estimates, so a past
    day reads steadily; gaps are bridged and the curve is smoothed so it never jumps. Today is recomputed every 5 minutes."""
    key = (frm, round(near[0], 1), round(near[1], 1))
    hit = CB_CACHE.get(key)
    if hit and (to < now - 3600000 or now - hit[0] < 300000):
        return hit[1]
    kc = math.cos(math.radians(near[0])); dla = 400 / 111.2; dlo = 400 / (111.2 * max(.2, kc))
    rows = c.execute("SELECT p.dev,p.t,p.lat,p.lon,p.alt FROM pts p JOIN ac a ON a.dev=p.dev WHERE a.typ=1 AND p.t>=? AND p.t<=? AND p.lat BETWEEN ? AND ? AND p.lon BETWEEN ? AND ? ORDER BY p.dev,p.t",
                     (frm, to, int((near[0] - dla) * 1e5), int((near[0] + dla) * 1e5), int((near[1] - dlo) * 1e5), int((near[1] + dlo) * 1e5))).fetchall()
    by = {}
    for dev, t, la, lo, al in rows:
        if al <= 0:
            continue
        L = by.setdefault(dev, [])
        if not L or t - L[-1][0] * 1000 >= 4000:
            L.append((t / 1000, la / 1e5, lo / 1e5, al))
    tops = []; far_tops = []
    for dev, L in by.items():
        if len(L) < 12:
            continue
        g0 = min(p[3] for p in L); TS = [p[0] for p in L]
        for t0, t1, la, lo, a0, a1, r, lat_, lot_, w in _climbs(L, 40, 50):
            if a0 - g0 < 250 or r < 0.8:
                continue
            # capped: still climbing at 1 m/s or more over its last minute - the glider stopped at something (cloud base)
            i1 = bisect.bisect_right(TS, t1) - 1; i0 = bisect.bisect_left(TS, t1 - 60)
            cap = i1 > i0 and TS[i1] - TS[i0] >= 30 and (L[i1][3] - L[i0][3]) / (TS[i1] - TS[i0]) >= 1.0
            x = (t1, a1, lat_, lot_, dev, cap)
            (tops if _km((0, near[0], near[1]), (0, lat_, lot_)) <= 250 else far_tops).append(x)
    allt = sorted(tops + far_tops); tops.sort()
    step = 600; t_a = frm // 1000; t_b = to // 1000; raw = []
    for tt in range(t_a, t_b + 1, step):
        # mostly the hour before, plus the half hour after (so a past day uses what came later too)
        raw.append((tt, _cb_est(tops, tt)))
    drop = [_cb_drop(tops, tt) for tt, _ in raw]
    fc = cb_forecast(near, frm, to, now)
    known = [i for i, (_, v) in enumerate(raw) if v is not None]
    out = []
    if known:
        vals = [v for _, v in raw]
        for i in range(len(vals)):
            if vals[i] is None:
                lo_ = max([k for k in known if k < i], default=None); hi_ = min([k for k in known if k > i], default=None)
                if lo_ is None: vals[i] = vals[hi_]
                elif hi_ is None: vals[i] = vals[lo_]
                else: vals[i] = vals[lo_] + (vals[hi_] - vals[lo_]) * (i - lo_) / (hi_ - lo_)
        # smooth: a running median over an hour, then at most 150 m change per 10 minutes either way
        sm = [sorted(vals[max(0, i - 3):i + 4])[len(vals[max(0, i - 3):i + 4]) // 2] for i in range(len(vals))]
        # a drop seen in capped climbs (see _cb_est) is let through within about 10 minutes, not an hour of median
        for i in range(len(sm)):
            if drop[i] is not None and drop[i] < sm[i]:
                sm[i] = drop[i]
        for i in range(1, len(sm)):
            sm[i] = max(sm[i - 1] - 700, min(sm[i - 1] + 150, sm[i]))
        if fc:
            for i in range(len(sm)):
                f = _fc_at(fc, raw[i][0] * 1000, near)
                if f is not None:
                    sm[i] = min(sm[i], f + 400)
        out = [[raw[i][0] * 1000, int(sm[i])] for i in range(len(sm))]
    elif fc:
        # nobody climbed: the forecast
        for tt in range(t_a, t_b + 1, step):
            f = _fc_at(fc, tt * 1000, near)
            if f is not None:
                out.append([tt * 1000, int(f)])
    # regional: cells of 0.7 degrees (about 75 km); each says how much higher or lower its base is than the area's, where
    # enough climbs were made in it (and its neighbours count half) - the 3D view blends between cells
    cells = []
    if out:
        ov = {o[0] // 1000: o[1] for o in out}; CS = 0.7; byc = {}
        for x in allt:
            byc.setdefault((math.floor(x[2] / CS), math.floor(x[3] / CS)), []).append(x)
        for (ci, cj), xs in byc.items():
            if len(xs) < 4:
                continue
            nb = [y for a_ in (-1, 0, 1) for b_ in (-1, 0, 1) if (a_ or b_) for y in byc.get((ci + a_, cj + b_), [])]
            rs = []
            for tt in range(t_a, t_b + 1, step):
                own = [x[1] for x in xs if tt - 3600 <= x[0] <= tt + 1800]
                if len(own) < 3:
                    continue
                more = [y[1] for y in nb if tt - 3600 <= y[0] <= tt + 1800]
                v = sorted(own + own + more)          # own climbs count double
                b_ = v[int(len(v) * .6)] + 120
                dd = _cb_drop(xs, tt)
                if dd is not None and dd < b_:
                    b_ = dd
                if fc:
                    f = _fc_at(fc, tt * 1000, (( ci + .5) * CS, (cj + .5) * CS), 110)
                    if f is not None:
                        b_ = min(b_, f + 400)
                rs.append([tt, b_ - ov.get(tt, 0)])
            if len(rs) < 2:
                continue
            vals = [r_[1] for r_ in rs]; sm2 = [sorted(vals[max(0, i - 3):i + 4])[len(vals[max(0, i - 3):i + 4]) // 2] for i in range(len(vals))]
            cells.append({"la": round((ci + .5) * CS, 3), "lo": round((cj + .5) * CS, 3), "n": len(xs),
                          "r": [[rs[i][0] * 1000, int(max(-1500, min(1500, sm2[i])))] for i in range(len(rs))]})
    res = {"from": frm, "to": to, "n": len(tops), "cb": out, "cells": cells, "fc": fc, "fcm": 400, "ff": cb_fine(near, frm, to, now)}
    CB_CACHE[key] = (now, res)
    if len(CB_CACHE) > 30:
        CB_CACHE.pop(next(iter(CB_CACHE)))
    return res



def _released(c, dev, g0, t_end):
    """When the glider's current flight got past its launch: the first moment it was more than 1000 m above the ground or
    more than 6 km from where it took off. 0 when the take-off is not in the last 12 hours (unknown: treat as released), None
    while it is still in the launch."""
    key = (dev, t_end // 300000)
    if key in REL:
        return REL[key]
    if len(REL) > 4000:
        REL.clear()
    rows = c.execute("SELECT t,lat,lon,alt FROM pts WHERE dev=? AND t>=? AND t<=? ORDER BY t", (dev, t_end - 12 * 3600000, t_end)).fetchall()
    if not rows:
        return 0
    i0 = None
    for i, (t, la, lo, al) in enumerate(rows):
        if 0 < al <= g0 + 80:
            i0 = i            # the last moment on (or just off) the ground
    if i0 is None:
        REL[key] = 0; return 0
    t_, la0, lo0, _ = rows[i0]; kc = math.cos(math.radians(la0 / 1e5))
    for t, la, lo, al in rows[i0:]:
        if al - g0 > 1000 or math.hypot((la - la0) / 1e5 * 111.2, (lo - lo0) / 1e5 * 111.2 * kc) > 6:
            REL[key] = t / 1000
            return t / 1000
    REL[key] = None
    return None


def live_thermals(c, t_end, span=90 * 60000):
    """Thermals that gliders circled in during the span before t_end, from all stored tracks. Climbs within
    1.2 km and 20 minutes of each other are one thermal; each one lists who used it, how well, from what height to what height."""
    key = t_end // 30000
    if key in LTH_CACHE:
        return LTH_CACHE[key]
    skip = {d for (d,) in c.execute("SELECT dev FROM ddb WHERE tracked=0")}
    rows = c.execute("SELECT p.dev,p.t,p.lat,p.lon,p.alt FROM pts p JOIN ac a ON a.dev=p.dev WHERE a.typ=1 AND p.t>=? AND p.t<=? ORDER BY p.dev,p.t",
                     (t_end - span, t_end)).fetchall()
    by = {}
    for dev, t, la, lo, al in rows:
        if dev in skip or al <= 0:
            continue
        L = by.setdefault(dev, [])
        if not L or t - L[-1][0] * 1000 >= 4000:
            L.append((t / 1000, la / 1e5, lo / 1e5, al))
    # ground level per aircraft: its lowest altitude in the last 12 hours (on or near the field it took off from).
    # A climb that starts close to it is a launch (self-launch circling up under engine, tow), not a thermal.
    gnd = dict(c.execute("SELECT dev, MIN(alt) FROM pts WHERE t>=? AND t<=? AND alt>0 GROUP BY dev", (t_end - 12 * 3600000, t_end)).fetchall())
    cl = []
    for dev, L in by.items():
        if len(L) < 12:
            continue
        g0 = gnd.get(dev, min(p[3] for p in L))
        for t0, t1, la, lo, a0, a1, r, lat_, lot_, w in _climbs(L, 40, 50):
            if a0 - g0 < 250:
                continue
            rel = _released(c, dev, g0, t_end)
            if rel is None or t0 < rel:      # still the launch: a self-launcher circling up near its field is not a thermal
                continue
            live = L[-1][0] - t1 < 45 and t_end / 1000 - L[-1][0] < 90
            cl.append({"dev": dev, "t0": int(t0 * 1000), "t1": int(t1 * 1000), "la": lat_, "lo": lot_, "a0": int(a0), "a1": int(a1),
                       "r": r, "w": w, "live": live})
    cl.sort(key=lambda x: -x["t1"])
    th = []
    for x in cl:
        for g in th:
            if abs(g["t1"] - x["t1"]) < 20 * 60000 and _km((0, g["la"], g["lo"]), (0, x["la"], x["lo"])) < 1.2:
                g["c"].append(x); break
        else:
            th.append({"la": x["la"], "lo": x["lo"], "t1": x["t1"], "c": [x]})
    out = []
    for g in th:
        cs = g["c"]; best = max(cs, key=lambda x: x["r"]); ws = [x["w"] for x in cs if x["w"]]
        out.append({"la": round(g["la"], 5), "lo": round(g["lo"], 5), "t0": min(x["t0"] for x in cs), "t1": max(x["t1"] for x in cs),
                    "r": round(sum(x["r"] for x in cs) / len(cs), 1), "rmax": best["r"], "a0": min(x["a0"] for x in cs), "a1": max(x["a1"] for x in cs),
                    "live": any(x["live"] for x in cs), "n": len({x["dev"] for x in cs}),
                    "w": [round(sum(w[0] for w in ws) / len(ws), 1), round(sum(w[1] for w in ws) / len(ws), 1)] if ws else None,
                    "c": [{"dev": x["dev"], "r": x["r"], "a0": x["a0"], "a1": x["a1"], "t1": x["t1"], "live": x["live"]} for x in cs[:8]]})
    res = {"now": t_end, "th": out}
    LTH_CACHE[key] = res
    for k_ in [k_ for k_ in LTH_CACHE if k_ < key - 4]:
        LTH_CACHE.pop(k_, None)
    if len(LTH_CACHE) > 40:
        LTH_CACHE.pop(next(iter(LTH_CACHE)))
    return res


def _flight_stats(s):
    """s: [(t, lat, lon, alt)] of one flight, >= 4 s apart. Returns (climbs, cells)."""
    n = len(s); turn = [0.0] * n
    for i in range(1, n - 1):
        d = (_hd(s[i], s[i + 1]) - _hd(s[i - 1], s[i]) + 540) % 360 - 180
        dt = s[i + 1][0] - s[i - 1][0]
        turn[i] = d / (dt / 2) if dt else 0
    circ = [abs(sum(turn[max(0, i - 3):i + 3]) / max(1, len(turn[max(0, i - 3):i + 3]))) > 6 for i in range(n)]
    climbs = []; i = 0
    while i < n - 1:
        if circ[i]:
            j = i
            while j < n - 1 and (circ[j] or any(circ[j:j + 8])):
                j += 1
            seg = s[i:j + 1]; dur = s[j][0] - s[i][0]; gain = s[j][3] - s[i][3]
            if dur >= 60 and gain >= 80 and gain / dur <= 6 and all(b[0] - a[0] <= 60 for a, b in zip(seg, seg[1:])):
                climbs.append((s[i][0], sum(f[1] for f in seg) / len(seg), sum(f[2] for f in seg) / len(seg),
                               s[i][3], s[j][3], round(gain / dur, 2), gain, dur, _windfit(seg)))
            i = j + 1
        else:
            i += 1
    cells = {}; R = 1.5; off = tz_off(s[0][0], s[0][1])
    for a, b in zip(s, s[1:]):
        if b[0] - a[0] > 120:
            continue
        bit = 1 << int(((a[0] + off) % 86400) // 1800)
        m = max(1, int(_km(a, b) / 0.5))
        for k in range(m):
            la = a[1] + (b[1] - a[1]) * k / m; lo = a[2] + (b[2] - a[2]) * k / m
            kc = math.cos(math.radians(la)); dla = R / 111.2; dlo = R / (111.2 * kc)
            for ci in range(int(math.floor((la - dla) * 100)), int(math.floor((la + dla) * 100)) + 1):
                for cj in range(int(math.floor((lo - dlo) * 100)), int(math.floor((lo + dlo) * 100)) + 1):
                    if ((ci + .5) / 100 - la) ** 2 * 12365 + ((cj + .5) / 100 - lo) ** 2 * 12365 * kc * kc < R * R:
                        cells[(ci, cj)] = cells.get((ci, cj), 0) | bit
    return climbs, cells


def _untangle(pts):
    """One ID can be two aircraft (seen: one in Namibia, one in Europe) or a transmitter that sends broken positions. Joining up its points
    drew lines and whole bands across the map. Each point goes to the track it can have been reached from at 400 km/h, else it starts
    a new one. Returns the tracks; none when so many are needed that the positions make no sense. pts: [(t s, lat, lon, alt)]"""
    T = []; live = []
    for p in pts:
        live = [x for x in live if p[0] - x[-1][0] <= 900]; best = None
        for x in live:
            q = x[-1]; km = _km(q, p)
            if km <= 0.5 + (p[0] - q[0]) / 9 and (best is None or km < best[0]):
                best = (km, x)
        if best:
            best[1].append(p)
        else:
            x = [p]; T.append(x); live.append(x)
            if len(live) > 40:
                return []
    lone = sum(len(x) for x in T if len(x) < 10)
    return [] if lone >= 20 and lone > 0.04 * len(pts) else T


def _is_glider(f, dev, known, climbs):
    """Aircraft that say "glider" are not all gliders: OGN passes on planes heard by transponder that way too, and some owners registered an
    address that belongs to a jet. Those never circle, and made whole regions look poor in thermals. f: [(t s, lat, lon, alt)] of one flight,
    known: the OGN database lists the device as a glider, climbs: how many it had in circles."""
    v = []; a = f[0]
    for b in f[1:]:
        if b[0] - a[0] >= 20:
            v.append(_km(a, b) / ((b[0] - a[0]) / 3600)); a = b
    if sum(x > 400 for x in v) >= 3:
        return False
    mid = sorted(v)[len(v) // 2] if v else 0
    if known or climbs:
        return mid <= (250 if known else 200)
    return dev[0] == "D" and mid <= 160      # unknown and never circled: only FLARM's own IDs (D.....), not transponder addresses


def stats_day(c, day, salt):
    t0 = calendar.timegm(time.strptime(day, "%Y-%m-%d")) * 1000; t1 = t0 + 86400000
    skip = {d for (d,) in c.execute("SELECT dev FROM ddb WHERE tracked=0")}
    devs = [d for (d,) in c.execute("SELECT DISTINCT p.dev FROM pts p JOIN ac a ON a.dev=p.dev WHERE a.typ=1 AND p.t>=? AND p.t<?", (t0, t1))]
    kind = dict(c.execute("SELECT dev,atype FROM ddb WHERE atype>0"))
    nfl = 0; visits = {}; found = []      # written at the end, so that the recorder never waits for the working out
    for dev in devs:
        if dev in skip or SHARE_META.get(dev) or kind.get(dev, 1) != 1:
            continue
        raw = c.execute("SELECT t,lat,lon,alt FROM pts WHERE dev=? AND t>=? AND t<? ORDER BY t", (dev, t0, t1)).fetchall()
        pts = []; last = -1e18
        for t, la, lo, al in raw:
            if t - last >= 4000 and al > 0:
                pts.append((t / 1000, la / 1e5, lo / 1e5, al)); last = t
        flights = _untangle(pts)       # also split where nothing was heard for 15 minutes
        ph = hashlib.sha1((salt + dev).encode()).hexdigest()[:10]
        for k, f in enumerate(flights):
            if len(f) < 60 or f[-1][0] - f[0][0] < 1200 or max(p[3] for p in f) - min(p[3] for p in f) < 300:
                continue
            climbs, cells = _flight_stats(f)
            if not _is_glider(f, dev, dev in kind, len(climbs)):
                continue
            nfl += 1; fh = hashlib.sha1(f"{salt}{dev}{day}{k}".encode()).hexdigest()[:10]
            found.extend([(day, fh, ph, int(t), round(la, 5), round(lo, 5), int(a0), int(a1), r, int(g), int(du),
                            w[0] if w else None, w[1] if w else None) for t, la, lo, a0, a1, r, g, du, w in climbs])
            for cell, m in cells.items():
                visits[cell + (m,)] = visits.get(cell + (m,), 0) + 1
    c.execute("DELETE FROM stat_climbs WHERE day=?", (day,)); c.execute("DELETE FROM stat_vis2 WHERE day=?", (day,))
    c.executemany("INSERT INTO stat_climbs VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", found)
    c.executemany("INSERT INTO stat_vis2 VALUES(?,?,?,?,?)", [(day, ci, cj, m, n) for (ci, cj, m), n in visits.items()])
    c.execute("INSERT OR REPLACE INTO stat_days VALUES(?,?,?)", (day, nfl, int(time.time())))
    c.commit()
    return nfl


def sensor_loop():
    time.sleep(60)
    while True:
        try:
            c = pool_get()
            try:
                ha_update(c)
            finally:
                pool_put(c)
        except Exception:
            traceback.print_exc()
        time.sleep(300)


SYNC = {"ok": None, "t": 0, "err": None}


def _ver(v):
    try:
        return tuple(int(x) for x in str(v).split("."))
    except Exception:
        return ()


UPD = {"t": 0, "msg": None}


def _sup(method, path, timeout=60):
    """call the Home Assistant Supervisor (needs hassio_api and the manager role, see config.yaml)"""
    tok = os.environ.get("SUPERVISOR_TOKEN")
    if not tok:
        raise RuntimeError("no Supervisor access")
    req = urllib.request.Request("http://supervisor" + path, method=method, headers={"Authorization": "Bearer " + tok})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read() or b"{}")


def self_update(want):
    """backup server: when the main server runs a newer Glidar, update this add-on too (option auto_update), so the
    backup's owner never has to. At most one try per 30 minutes; Home Assistant restarts the add-on afterwards."""
    if not OPT.get("auto_update", True) or time.time() - UPD["t"] < 1800:
        return
    UPD["t"] = time.time()
    try:
        _sup("POST", "/store/reload", timeout=120)                    # fetch the add-on list again from GitHub
        slug = (_sup("GET", "/addons/self/info").get("data") or {}).get("slug")
        info = (_sup("GET", f"/store/addons/{slug}").get("data") or {})
        latest = info.get("version_latest") or info.get("version")
        if _ver(latest) <= _ver(VERSION):
            UPD["msg"] = f"already up to date ({VERSION})" if want == "on request" else f"main server has {want}, the add-on store still offers {latest}: will try again later"
            log("auto update:", UPD["msg"])
            return
        log(f"auto update: main server runs {want}, updating this backup from {VERSION} to {latest}")
        UPD["msg"] = f"updating to {latest}"

        def go():
            # 1) ask the Supervisor to update this add-on; it may refuse an add-on updating itself
            try:
                _sup("POST", f"/store/addons/{slug}/update", timeout=3600)
                return
            except Exception as e:
                err = e.read().decode("utf-8", "replace")[:200] if hasattr(e, "read") else str(e)
                log("auto update: direct update refused:", err)
            # 2) then switch on Home Assistant's own "Auto update" for this add-on: the Supervisor then installs the
            #    new version itself on its next round (usually within a few hours)
            try:
                req = urllib.request.Request("http://supervisor/addons/self/options", method="POST",
                                             data=json.dumps({"auto_update": True}).encode(),
                                             headers={"Authorization": "Bearer " + os.environ.get("SUPERVISOR_TOKEN", ""),
                                                      "Content-Type": "application/json"})
                urllib.request.urlopen(req, timeout=60).read()
                UPD["msg"] = f"{latest} available; Home Assistant's Auto update switched on, it installs it on its next round"
            except Exception as e:
                err = e.read().decode("utf-8", "replace")[:200] if hasattr(e, "read") else str(e)
                UPD["msg"] = f"could not update to {latest}: {err}"
            log("auto update:", UPD["msg"])
        threading.Thread(target=go, daemon=True).start()
    except Exception as e:
        UPD["msg"] = f"could not update: {e}"
        log("auto update:", UPD["msg"])


def sync_loop():
    """On a backup server: copy trackers and phones (with their recent positions) from the main server every 2 minutes,
    so it can show them too when the main server is gone. Satellite trackers are then also polled here directly."""
    base = (OPT.get("primary_url") or "").rstrip("/")
    if not base:
        return
    since = 0
    time.sleep(20)
    while True:
        try:
            req = urllib.request.Request(f"{base}/api/sync?key={urllib.parse.quote(OPT.get('admin_key') or '')}&since={since}",
                                         headers={"User-Agent": f"ogn-tracks/{VERSION} backup", "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=60) as r:
                raw = r.read()
                if r.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
            d = json.loads(raw)
            if _ver(d.get("version")) > _ver(VERSION):
                self_update(d.get("version"))
            # the backup records the same regions as the main server (its own setting is used only until the first sync)
            try:
                rg = [tuple(float(v) for v in r[:3]) for r in d.get("regions") or []]
                if rg and all(-90 <= a <= 90 and -180 <= b <= 180 and 0 < k <= 3000 for a, b, k in rg) and rg != [tuple(r) for r in OPT["regions"]]:
                    log("backup: regions from the main server:", "; ".join(f"{a:g},{b:g},{k:g}" for a, b, k in rg))
                    OPT["regions"] = rg
                    REGION_GEN[0] += 1
            except Exception as e:
                log("backup: regions from the main server not usable:", e)
            c = pool_get()
            try:
                names = set()
                for x in d.get("shares", []):
                    names.add(x["name"])
                    c.execute("INSERT INTO shares(name,pw,dev,label,model,added,last_t,last_poll,err,reg,tok,pilot,hide) VALUES(?,?,?,?,?,?,0,0,NULL,?,?,?,?) "
                              "ON CONFLICT(name) DO UPDATE SET pw=excluded.pw,dev=excluded.dev,label=excluded.label,model=excluded.model,reg=excluded.reg,tok=excluded.tok,pilot=excluded.pilot,hide=excluded.hide",
                              (x["name"], x["pw"], x["dev"], x["label"], x["model"], d["now"], x.get("reg"), x.get("tok"), x.get("pilot"), x.get("hide")))
                    share_meta(x["dev"], None if x.get("hide") else x.get("pilot") or x["label"], x["model"], x.get("reg"))
                for (n,) in c.execute("SELECT name FROM shares").fetchall():
                    if n not in names:
                        c.execute("DELETE FROM shares WHERE name=?", (n,))
                ids = set()
                for x in d.get("phones", []):
                    ids.add(x["id"])
                    c.execute("INSERT INTO phones VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET dev=excluded.dev,label=excluded.label,last_t=MAX(COALESCE(phones.last_t,0),COALESCE(excluded.last_t,0)),n=MAX(phones.n,excluded.n)",
                              (x["id"], x["dev"], x["label"], x["first"], x["last_t"], x["n"]))
                for (i,) in c.execute("SELECT id FROM phones").fetchall():
                    if i not in ids:
                        c.execute("DELETE FROM phones WHERE id=?", (i,))
                pts = d.get("pts", [])
                c.executemany("INSERT OR IGNORE INTO pts(dev,t,lat,lon,alt,src) VALUES(?,?,?,?,?,?)", [tuple(p) if len(p) == 6 else tuple(p) + (0,) for p in pts])
                for dev in {p[0] for p in pts}:
                    c.execute("INSERT INTO ac VALUES(?,1,?) ON CONFLICT(dev) DO UPDATE SET last=MAX(ac.last,excluded.last)", (dev, max(p[1] for p in pts if p[0] == dev)))
                c.commit()
            finally:
                pool_put(c)
            phones_load()
            if pts:
                since = max(since, max(p[1] for p in pts) - 60000)
            if SYNC["ok"] is not True:
                log(f"backup: synced with {base} ({len(names)} trackers, {len(ids)} phones)")
            SYNC.update(ok=True, t=int(time.time() * 1000), err=None)
        except Exception as e:
            if SYNC["ok"] is not False or SYNC["err"] != str(e)[:200]:
                log(f"backup: can't sync with {base}: {e}")
            SYNC.update(ok=False, err=str(e)[:200])
        time.sleep(120)


STAT_REV = 3      # 2 (0.9.74): only real gliders count, see _is_glider. 3 (0.9.75): two aircraft under one ID are told apart, see _untangle


def stats_redo(c, salt):
    """After a change in what counts, the days whose points are all still stored are worked out again, one at a time with a pause.
    Older days keep what they had. Returns the revision that holds for all days that could be done."""
    f = os.path.join(DATA, "stat_rev.json")
    try:
        with open(f) as h:
            st = json.load(h)
    except (OSError, ValueError):
        st = {"rev": 1, "done": []}
    if st["rev"] == STAT_REV:
        return STAT_REV
    if st.get("to") != STAT_REV:
        st = {"rev": st["rev"], "to": STAT_REV, "done": []}
    row = c.execute("SELECT MIN(t) FROM pts").fetchone()
    for (d,) in c.execute("SELECT day FROM stat_days ORDER BY day DESC").fetchall():
        t0 = calendar.timegm(time.strptime(d, "%Y-%m-%d")) * 1000
        if d in st["done"] or not row or row[0] is None or row[0] >= t0:
            continue
        n0 = c.execute("SELECT flights FROM stat_days WHERE day=?", (d,)).fetchone()[0]
        n = stats_day(c, d, salt); log(f"thermal stats {d} again: {n} glider flights, was {n0}")
        st["done"].append(d)
        with open(f, "w") as h:
            json.dump(st, h)
        time.sleep(REDO_PAUSE)
    with open(f, "w") as h:
        json.dump({"rev": STAT_REV, "done": []}, h)
    return STAT_REV


REDO_PAUSE = 10


def heat_update(c, rev):
    if HEAT:
        try:
            HEAT.update(c, DATA, OPT.get("glidar_url", "https://glidar.org").rstrip("/"), tz_off, log, rev)
        except Exception:
            STATE["errors"] += 1
            traceback.print_exc()


def stats_loop():
    if OPT.get("primary_url"):
        log("backup server: no statistics here (the main server makes them)")
        return
    time.sleep(90)
    salt = _salt()
    c = db_connect()   # one long-lived connection (see the note at the pool)
    try:
        if c.execute("SELECT 1 FROM stat_days LIMIT 1").fetchone():
            heat_update(c, 1)      # something to show while the days are done again
            stats_redo(c, salt); STATS_CACHE.clear()
        else:
            with open(os.path.join(DATA, "stat_rev.json"), "w") as h:
                json.dump({"rev": STAT_REV, "done": []}, h)
    except Exception:
        c.rollback(); STATE["errors"] += 1
        traceback.print_exc()
    while True:
        try:
            row = c.execute("SELECT MIN(t) FROM pts").fetchone()
            if row and row[0]:
                done = {d for (d,) in c.execute("SELECT day FROM stat_days")}
                today = time.strftime("%Y-%m-%d", time.gmtime())
                d = time.strftime("%Y-%m-%d", time.gmtime(row[0] / 1000))
                new = False
                while d < today:
                    if d not in done:
                        n = stats_day(c, d, salt); log(f"thermal stats {d}: {n} flights"); new = True
                    d = time.strftime("%Y-%m-%d", time.gmtime(calendar.timegm(time.strptime(d, "%Y-%m-%d")) + 86400))
                lastday = c.execute("SELECT MAX(day) FROM stat_days").fetchone()[0]
                if new:
                    STATS_CACHE.clear()
                heat_update(c, stats_redo(c, salt))
                if lastday:
                    snapshots(c, lastday)
                if new:
                    ha_update(c)
        except Exception:
            try:
                c.rollback()
            except Exception:
                pass
            STATE["errors"] += 1
            traceback.print_exc()
        time.sleep(3600)


# ---------------- Home Assistant sensors and daily heatmap snapshots ----------------
SITES = {"veronica": {"home": (-23.4334, 18.2714), "gnd": 1345}, "benelux": {"home": (51.4, 4.9), "gnd": 40}}
SNAP_DIR = "/media/glidar" if os.path.isdir("/media") else os.path.join(DATA, "snapshots")


HA_LOG = {"ok": False, "warned": False}


def sup_token():
    """The Supervisor puts the token in the container environment; s6-overlay hides it from the
    main command unless it is read back from the saved container environment."""
    for k in ("SUPERVISOR_TOKEN", "HASSIO_TOKEN"):
        if os.environ.get(k):
            return os.environ[k]
        try:
            with open(f"/run/s6/container_environment/{k}") as f:
                v = f.read().strip()
            if v:
                return v
        except OSError:
            pass
    return None


def ha_state(entity, state, attrs):
    tok = sup_token()
    if not OPT.get("ha_sensors", True):
        return
    if not tok:
        if not HA_LOG["warned"]:
            HA_LOG["warned"] = True
            log("HA sensors: no SUPERVISOR_TOKEN (is homeassistant_api enabled for this add-on?)")
        return
    req = urllib.request.Request(f"http://supervisor/core/api/states/{entity}", method="POST",
                                 data=json.dumps({"state": state, "attributes": attrs}).encode(),
                                 headers={"Authorization": "Bearer " + tok, "Content-Type": "application/json"})
    try:
        urllib.request.urlopen(req, timeout=10).read()
        if not HA_LOG["ok"]:
            HA_LOG["ok"] = True
            log(f"HA sensors: publishing sensor.glidar_* (first: {entity} = {state})")
    except Exception as e:
        log(f"HA sensor {entity}: {e}")


def ha_update(c):
    now = int(time.time() * 1000)
    # ac.last is set whenever an aircraft's points are written (every 15 s), so these need no scan of the points
    live = c.execute("SELECT COUNT(*) FROM ac WHERE typ=1 AND last>?", (now - 300000,)).fetchone()[0]
    today0 = calendar.timegm(time.strptime(time.strftime("%Y-%m-%d", time.gmtime()), "%Y-%m-%d")) * 1000
    seen = c.execute("SELECT COUNT(*) FROM ac WHERE typ=1 AND last>=?", (today0,)).fetchone()[0]
    last = c.execute("SELECT day,flights FROM stat_days ORDER BY day DESC LIMIT 1").fetchone()
    lastcl = c.execute("SELECT COUNT(*),AVG(rate),MAX(rate) FROM stat_climbs WHERE day=?", (last[0],)).fetchone() if last else (0, None, None)
    tot = c.execute("SELECT COUNT(*),COALESCE(SUM(flights),0) FROM stat_days").fetchone()
    totcl = c.execute("SELECT COUNT(*) FROM stat_climbs").fetchone()[0]
    snaps = sorted(f for f in os.listdir(SNAP_DIR) if f.endswith(".png")) if os.path.isdir(SNAP_DIR) else []
    meas = {"state_class": "measurement"}
    ha_state("sensor.glidar_gliders_now", live, {**meas, "friendly_name": "Glidar gliders in the air now", "unit_of_measurement": "gliders", "icon": "mdi:airplane"})
    ha_state("sensor.glidar_gliders_today", seen, {**meas, "friendly_name": "Glidar gliders seen today", "unit_of_measurement": "gliders", "icon": "mdi:airplane-clock"})
    if last:
        ha_state("sensor.glidar_flights_last_day", last[1], {**meas, "friendly_name": "Glidar OGN flights (last full day)", "unit_of_measurement": "flights", "icon": "mdi:airplane-takeoff", "day": last[0]})
        ha_state("sensor.glidar_thermals_last_day", lastcl[0], {**meas, "friendly_name": "Glidar thermals (last full day)", "unit_of_measurement": "thermals", "icon": "mdi:weather-windy",
                 "day": last[0], "avg_climb_ms": round(lastcl[1] or 0, 2), "best_climb_ms": round(lastcl[2] or 0, 2)})
    ha_state("sensor.glidar_flights_total", tot[1], {"state_class": "total_increasing", "friendly_name": "Glidar OGN flights (all days)", "unit_of_measurement": "flights", "icon": "mdi:counter", "days": tot[0]})
    ha_state("sensor.glidar_thermals_total", totcl, {"state_class": "total_increasing", "friendly_name": "Glidar thermals (all days)", "unit_of_measurement": "thermals", "icon": "mdi:counter"})
    ha_state("sensor.glidar_heatmap_snapshots", len(snaps), {"friendly_name": "Glidar heatmap snapshots", "icon": "mdi:image-multiple", "folder": SNAP_DIR, "latest": snaps[-4:]})


def _png(path, w, h, rgba):
    raw = b"".join(b"\x00" + bytes(rgba[y * w * 4:(y + 1) * w * 4]) for y in range(h))
    def chunk(t, d):
        return struct.pack(">I", len(d)) + t + d + struct.pack(">I", zlib.crc32(t + d) & 0xffffffff)
    with open(path, "wb") as f:
        f.write(b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 6, 0, 0, 0)) + chunk(b"IDAT", zlib.compress(raw, 9)) + chunk(b"IEND", b""))


def _blur(A, nx, ny):
    k = [math.exp(-i * i / (2 * 1.44)) for i in range(-3, 4)]; s = sum(k); k = [v / s for v in k]
    T = [0.0] * (nx * ny); O = [0.0] * (nx * ny)
    for y in range(ny):
        row = y * nx
        for x in range(nx):
            a = 0.0
            for i in range(-3, 4):
                xx = x + i
                if 0 <= xx < nx:
                    a += A[row + xx] * k[i + 3]
            T[row + x] = a
    for y in range(ny):
        for x in range(nx):
            a = 0.0
            for i in range(-3, 4):
                yy = y + i
                if 0 <= yy < ny:
                    a += T[yy * nx + x] * k[i + 3]
            O[y * nx + x] = a
    return O


def snapshot_site(c, site, cfg, day):
    base = OPT.get("glidar_url", "https://glidar.org").rstrip("/")
    get = lambda u: json.loads(urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "glidar-tracks"}), timeout=60).read())
    raw = get(f"{base}/sites/{site}-raw.json"); D = get(f"{base}/sites/{site}.json")
    ex = sorted({f["d"] for f in D["fl"]}); bb = D.get("bb") or [-90, -180, 90, 180]
    nx, ny, x0, y0 = raw["nx"], raw["ny"], raw["x0"], raw["y0"]; thr = raw["thr"]
    H0, H1 = cfg["home"]; K = math.cos(math.radians(H0)); S = 111.2
    P = lambda la, lo: ((lo - H1) * K * S, (H0 - la) * S)
    sfx = "all_y" if "V_all_y" in raw["maps"] else "all"
    dec = lambda b: list(struct.unpack("<%dH" % (nx * ny), zlib.decompress(base64.b64decode(b))))
    V = [float(v) for v in dec(raw["maps"]["V_" + sfx])]
    exs = ",".join("?" * len(ex)) or "''"
    for ci, cj, n in c.execute(f"SELECT ci,cj,SUM(n) FROM stat_vis2 WHERE day<=? AND day NOT IN ({exs}) AND ci BETWEEN ? AND ? AND cj BETWEEN ? AND ? GROUP BY 1,2",
                               (day, *ex, int(bb[0] * 100), int(bb[2] * 100), int(bb[1] * 100), int(bb[3] * 100))):
        x, y = P((ci + .5) / 100, (cj + .5) / 100); i, j = int(math.floor(x - x0)), int(math.floor(y - y0))
        if 0 <= i < nx and 0 <= j < ny:
            V[j * nx + i] += n
    cl = c.execute(f"SELECT fh,lat,lon,a0,rate,we,wn FROM stat_climbs WHERE day<=? AND day NOT IN ({exs}) AND rate>=? AND gain>=? AND lat BETWEEN ? AND ? AND lon BETWEEN ? AND ?",
                   (day, *ex, thr[0], thr[1], bb[0], bb[2], bb[1], bb[3])).fetchall()
    Vb = _blur(V, nx, ny); out = {}
    for vw, key in (("src", "CS_"), ("alt", "CA_")):
        C = [float(v) for v in dec(raw["maps"][key + sfx])]; cells = {}
        for fh, la, lo, a0, rate, we, wn in cl:
            if vw == "src":
                if we is None or a0 - cfg["gnd"] > 2500:
                    continue
                ts = max(0, a0 - cfg["gnd"]) / (rate + 0.8); la = la - wn * ts / 111200; lo = lo - we * ts / (111200 * math.cos(math.radians(la)))
            x, y = P(la, lo); st = cells.setdefault(fh, set())
            for dj in range(-2, 3):
                for di in range(-2, 3):
                    cx, cy = int(math.floor(x - x0)) + di, int(math.floor(y - y0)) + dj
                    if 0 <= cx < nx and 0 <= cy < ny and (x0 + cx + .5 - x) ** 2 + (y0 + cy + .5 - y) ** 2 < 2.25:
                        st.add(cy * nx + cx)
        for st in cells.values():
            for k in st:
                C[k] += 1
        Cb = _blur(C, nx, ny); bs = max(sum(C) / max(sum(V), 1), 1e-9); px = bytearray(nx * ny * 4)
        for i in range(nx * ny):
            if Vb[i] < 3:
                continue
            t = math.log2(min(4, max(.25, (Cb[i] + 4 * bs) / (Vb[i] + 4) / bs))) / 2
            if abs(t) < .08:
                continue
            u = abs(t)
            r, g, b = (127 - 84 * u, 166 - 71 * u, 240 - 23 * u) if t < 0 else (247 - 21 * u, 181 - 129 * u, 29 * u)
            px[i * 4:i * 4 + 4] = bytes((int(r), int(g), int(b), int(40 + 190 * min(1, u * 1.2))))
        fn = os.path.join(SNAP_DIR, f"heat_{site}_{vw}_{day}.png"); _png(fn, nx, ny, px); out[vw] = fn
    json.dump({"site": site, "day": day, "igc_flights": D.get("n"), "ogn_climbs": len(cl), "grid": [x0, y0, nx, ny], "home": cfg["home"]},
              open(os.path.join(SNAP_DIR, f"heat_{site}_{day}.json"), "w"))
    return out


def snapshots(c, day):
    if not OPT.get("snapshots", True):
        return
    os.makedirs(SNAP_DIR, exist_ok=True)
    for site, cfg in SITES.items():
        if os.path.exists(os.path.join(SNAP_DIR, f"heat_{site}_src_{day}.png")):
            continue
        try:
            snapshot_site(c, site, cfg, day); log(f"heatmap snapshot {site} {day}")
        except Exception as e:
            log(f"snapshot {site} {day}: {e}")


# ---------------- Garmin inReach MapShare ----------------
# Positions from a public (or password-protected) MapShare page are polled and stored like OGN points,
# under a stable pseudo device id, so gliders stay visible where there is no OGN coverage.
SHARE_META = {}   # dev -> (label, model), for trackers with a track of their own
SHARE_JOIN = {}   # dev -> model, for trackers joined to an OGN glider's track (dev is that glider's)


# the name Glidar may show for a tracker: the one set on the admin page, else the one on the Garmin/SPOT page, NULL when hidden
SHARE_SHOWN = "CASE WHEN hide=1 THEN NULL ELSE COALESCE(NULLIF(pilot,''),label) END"


def share_meta(dev, label, model, reg=None):
    """Remember how to show a tracker: on its own under its name (or registration), or as part of an OGN glider."""
    d = DDB.get(dev)
    if d and d[3]:
        SHARE_JOIN[dev] = model or "inReach"
        SHARE_META.pop(dev, None)
    else:
        SHARE_META[dev] = (reg or label or "inReach", model or "inReach")
        SHARE_JOIN.pop(dev, None)
KML = "{http://www.opengis.net/kml/2.2}"


# ---------------- Phones (Traccar Client) ----------------
# Pilots can run the free Traccar Client app (Android, iPhone) as a tracker: it sends its GPS position in the
# background and keeps positions while there is no mobile reception, sending them later. Both of its formats
# are understood: the classic OsmAnd one (?id=..&lat=..&lon=..&timestamp=..&altitude=..) and the JSON body of
# newer versions ({"device_id":..,"location":{"timestamp":..,"coords":{..}}}, also a list of locations).
# The device identifier the pilot enters decides where the points go: a FLARM/OGN ID or a registration that the
# OGN database knows joins that glider's OGN track; anything else becomes its own track under that name.
PHONE_META = {}   # dev -> label, for phones not matched to an OGN glider
PHONE_LAST = {}   # dev -> time (ms) of the newest phone position
PHONE_IDS = {}    # identifier (lower case) -> dev
PHONE_LOCK = threading.Lock()
REG_IDX = {"n": -1, "m": {}}


def _regkey(x):
    return re.sub(r"[^A-Z0-9]", "", str(x or "").upper())


def reg_dev(ident):
    """The OGN device of a glider, from a FLARM/OGN ID or a registration the OGN database knows (or None)."""
    k = str(ident or "").strip().lower()
    dev = None
    if re.fullmatch(r"[0-9a-f]{6}", k) and k.upper() in DDB and k.upper() not in NOTRACK:
        dev = k.upper()
    elif k:
        if REG_IDX["n"] != len(DDB):
            m = {}
            for dv, d in DDB.items():
                rk = _regkey(d[0])
                if len(rk) >= 4 and dv not in NOTRACK:
                    m.setdefault(rk, []).append(dv)
            REG_IDX.update(n=len(DDB), m=m)
        cands = REG_IDX["m"].get(_regkey(ident), [])
        if len(cands) == 1:
            dev = cands[0]
        elif cands:   # several devices registered to this glider: the one heard most recently
            c = pool_get()
            try:
                q = ",".join("?" * len(cands))
                r = c.execute(f"SELECT dev FROM ac WHERE dev IN ({q}) ORDER BY last DESC LIMIT 1", cands).fetchone()
            finally:
                pool_put(c)
            dev = r[0] if r else cands[0]
    return dev


def phone_dev(ident):
    k = ident.strip().lower()
    if k in PHONE_IDS:
        return PHONE_IDS[k]
    dev = reg_dev(ident)
    if not dev:
        dev = hashlib.sha1(("phone:" + k).encode()).hexdigest()[:6].upper()
        PHONE_META[dev] = ident.strip()[:40]
    PHONE_IDS[k] = dev
    return dev


def _num(v):
    try:
        x = float(v)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def _when(v, now):
    if v is None or v == "":
        return now
    x = _num(v)
    if x is not None:
        return int(x * 1000) if x < 1e11 else int(x)   # seconds or milliseconds
    s = str(v).strip().replace("Z", "+00:00")
    try:
        import datetime
        dt = datetime.datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return int(dt.timestamp() * 1000)
    except ValueError:
        return None


def phone_ingest(q, body):
    g = lambda k: (q.get(k) or [None])[0]
    pts, ident, key = [], g("id") or g("deviceid") or g("device_id"), g("key")
    if g("lat") is not None or g("latitude") is not None:
        pts.append((g("timestamp"), g("lat") or g("latitude"), g("lon") or g("longitude"), g("altitude"), g("accuracy")))
    if body:
        try:
            j = json.loads(body)
        except ValueError:
            j = None
            f = parse_qs(body.decode("utf-8", "replace"))
            if f:
                return phone_ingest({**q, **f}, b"")
        if isinstance(j, dict):
            ident = ident or j.get("device_id") or j.get("id")
            key = key or j.get("key")
            locs = j.get("location", j.get("locations"))
            for L in (locs if isinstance(locs, list) else [locs] if locs else []):
                if not isinstance(L, dict):
                    continue
                co = L.get("coords") or L
                pts.append((L.get("timestamp"), co.get("latitude"), co.get("longitude"), co.get("altitude"), co.get("accuracy")))
    if OPT.get("phone_key") and str(key or "") != str(OPT["phone_key"]):
        raise ValueError("wrong or missing key")
    ident = str(ident or "").strip()
    if not re.fullmatch(r"[\w .:+-]{2,40}", ident):
        raise ValueError("missing or unusable device identifier")
    if not pts:
        raise ValueError("no position")
    now = int(time.time() * 1000)
    with PHONE_LOCK:
        dev = phone_dev(ident)
    rows, why, pt = [], {}, 0
    for t, la, lo, al, acc in pts[:2000]:
        t, la, lo, al, acc = _when(t, now), _num(la), _num(lo), _num(al), _num(acc)
        if t:
            pt = max(pt, t)
        if t is None or la is None or lo is None or not (-90 <= la <= 90 and -180 <= lo <= 180) or (la == 0 and lo == 0):
            why["no usable position"] = why.get("no usable position", 0) + 1
            continue
        if acc is not None and acc > 150:          # a rough network fix, not GPS
            why["not GPS accuracy (%d m)" % acc] = why.get("not GPS accuracy (%d m)" % acc, 0) + 1
            continue
        if t > now + 60000 or t < now - 3 * 86400000:
            why["time off (phone clock?)"] = why.get("time off (phone clock?)", 0) + 1
            continue
        if not in_regions(la, lo):
            why["outside the recorded areas"] = why.get("outside the recorded areas", 0) + 1
            continue
        rows.append((dev, t, round(la * 1e5), round(lo * 1e5), round(al if al is not None else 0), 2))
    # a phone joined to a glider only fills the gaps: where OGN heard the glider within a minute, OGN is right
    # (the phone may even be on the ground at the field while the glider flies)
    if rows and dev not in PHONE_META and (dev in LASTALT or dev in DDB):
        ts = sorted(r[1] for r in rows)
        c = pool_get()
        try:
            ogn = [t for (t,) in c.execute("SELECT t FROM pts WHERE dev=? AND src=0 AND t BETWEEN ? AND ?", (dev, ts[0] - 60000, ts[-1] + 60000))]
        finally:
            pool_put(c)
        with BUF_LOCK:
            ogn += [r[1] for r in BUF if r[0] == dev and len(r) == 5]
        l = LAST.get(dev)
        if l:
            ogn.append(l[0])
        ogn.sort()
        mine = set(r[1] for r in rows)
        ogn = [t for t in ogn if t not in mine]
        import bisect
        keep = []
        for r in rows:
            i = bisect.bisect_left(ogn, r[1])
            near = (i < len(ogn) and ogn[i] - r[1] < 60000) or (i > 0 and r[1] - ogn[i - 1] < 60000)
            if near:
                why["OGN has the glider then"] = why.get("OGN has the glider then", 0) + 1
            else:
                keep.append(r)
        rows = keep
    rows = phone_sane(ident, dev, rows, why)
    phone_note(ident, dev, len(pts), len(rows), why, pt)
    if rows:
        dev = phone_pair(ident, dev, rows)
        with BUF_LOCK:
            BUF.extend(rows)
            ACT[dev] = 1
        newest = max(r[1] for r in rows)
        PHONE_LAST[dev] = max(PHONE_LAST.get(dev, 0), newest)
        STATE["phone_points"] = STATE.get("phone_points", 0) + len(rows)
        c = pool_get()
        try:
            c.execute("INSERT INTO phones VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET dev=excluded.dev,label=excluded.label,"
                      "last_t=MAX(phones.last_t,excluded.last_t),n=phones.n+excluded.n",
                      (ident.lower(), dev, ident, now, newest, len(rows)))
            c.commit()
        finally:
            pool_put(c)
    return len(rows), dev


PHONE_PREV = {}   # phone id -> (lat, lon, alt) of the last position it sent
MAX_KMH = 400


def _jump(a, b):
    """km/h needed to get from point a to point b, both (t, lat, lon) with lat/lon in 1e-5 degrees; None if far apart in time"""
    dt = (b[0] - a[0]) / 3.6e6
    if dt <= 0 or dt > .5:
        return None
    d = math.hypot((b[1] - a[1]) * 1.112e-3, (b[2] - a[2]) * 1.112e-3 * math.cos(math.radians(a[1] / 1e5)))
    return d / dt


def phone_sane(ident, dev, rows, why):
    """Traccar Client keeps sending its last fix with a new time when the phone loses GPS: the same position over and
    over, often far behind the glider. Leave out exact repeats of what the phone sent before, and positions the glider
    could not have reached from its previous point"""
    if not rows:
        return rows
    rows = sorted(rows, key=lambda r: r[1])
    c = pool_get()
    try:
        prev = c.execute("SELECT t,lat,lon FROM pts WHERE dev=? AND t<? ORDER BY t DESC LIMIT 1", (dev, rows[0][1])).fetchone()
        if ident not in PHONE_PREV:
            lp = c.execute("SELECT lat,lon,alt FROM pts WHERE dev=? AND src=2 ORDER BY t DESC LIMIT 1", (dev,)).fetchone()
            PHONE_PREV[ident] = tuple(lp) if lp else None
    finally:
        pool_put(c)
    with BUF_LOCK:
        b = [r[1:4] for r in BUF if r[0] == dev and r[1] < rows[0][1]]
    if b:
        bm = max(b)
        if not prev or bm[0] > prev[0]:
            prev = bm
    keep, last = [], PHONE_PREV.get(ident)
    for r in rows:
        pos = r[2:5]
        if pos == last:
            why["same position again (no new GPS fix)"] = why.get("same position again (no new GPS fix)", 0) + 1
            continue
        last = pos
        v = _jump(prev, r[1:4]) if prev else None
        if v is not None and v > MAX_KMH:
            why["too far from the glider's previous position"] = why.get("too far from the glider's previous position", 0) + 1
            continue
        keep.append(r)
        prev = r[1:4]
    PHONE_PREV[ident] = last
    return keep


def phone_clean(dev, since):
    """Remove phone positions already stored that phone_sane would have left out"""
    c = pool_get()
    try:
        P = c.execute("SELECT t,lat,lon,alt,src FROM pts WHERE dev=? AND t>=? ORDER BY t", (dev, since)).fetchall()
        bad, prev, lastp = [], None, None
        for p in P:
            if p[4] == 2:
                if p[1:4] == lastp or (prev and (_jump(prev, p[:3]) or 0) > MAX_KMH):
                    bad.append(p[0])
                    lastp = p[1:4]
                    continue
                lastp = p[1:4]
            prev = p[:3]
        if bad:
            c.executemany("DELETE FROM pts WHERE dev=? AND t=?", [(dev, t) for t in bad])
            c.commit()
        return len(bad)
    finally:
        pool_put(c)


PAIR = {}         # extra source dev -> [OGN dev it flies with, matching reports, first match time, last match time]


def flies_with(src, t, la, lo, al):
    """Is this extra source (a phone or an ADS-B transponder) flying right next to an OGN glider, within about 120 m and 80 m
    height, with no other glider that close, for at least 5 minutes (10 matching reports 20 s or more apart)? Returns
    that glider's dev once it is sure."""
    cosl = math.cos(math.radians(la / 1e5))
    near = []
    for d, (tl, lla, llo) in list(LAST.items()):
        dt = abs(tl - t) / 1000
        if d == src or d not in LASTALT or d in PHONE_META or d in SHARE_META or dt > 10:
            continue
        dist = math.hypot((lla - la) * 1.112, (llo - lo) * 1.112 * cosl)
        if dist < 120 + 30 * dt and abs(LASTALT[d] - al) < 80:   # the OGN position may be a few seconds older
            near.append(d)
    best = near[0] if len(near) == 1 else None   # two gliders that close (a gaggle): this report decides nothing
    p = PAIR.get(src)
    if len(near) > 1:
        return None
    if not best:
        if p and t - p[3] > 120000:
            PAIR.pop(src, None)
        return None
    if not p or p[0] != best:
        PAIR[src] = [best, 1, t, t]
        return None
    if t - p[3] >= 20000:
        p[1] += 1
        p[3] = t
    if p[1] < 10 or t - p[2] < 300000:
        return None
    PAIR.pop(src, None)
    return best


def move_track(old, new):
    """Positions stored (and waiting to be stored) under one dev go to another"""
    with BUF_LOCK:
        BUF[:] = [(new,) + r[1:] if r[0] == old else r for r in BUF]
    c = pool_get()
    try:
        c.execute("INSERT OR IGNORE INTO pts(dev,t,lat,lon,alt,src) SELECT ?,t,lat,lon,alt,src FROM pts WHERE dev=?", (new, old))
        c.execute("DELETE FROM pts WHERE dev=?", (old,))
        c.commit()
    finally:
        pool_put(c)


def phone_pair(ident, dev, rows):
    """A phone whose identifier is not a glider registration gets a track of its own. If it keeps flying right next to
    an OGN glider, it is that glider's phone: from then on its positions join that glider's track, and what it sent
    before moves there too. Returns the dev to use."""
    if dev not in PHONE_META:
        return dev
    t, la, lo, al = max(rows, key=lambda r: r[1])[1:5]
    best = flies_with(dev, t, la, lo, al)
    if not best:
        return dev
    k = ident.strip().lower()
    with PHONE_LOCK:
        PHONE_IDS[k] = best
        PHONE_META.pop(dev, None)
    move_track(dev, best)
    c = pool_get()
    try:
        c.execute("UPDATE phones SET dev=? WHERE dev=?", (best, dev))
        c.commit()
    finally:
        pool_put(c)
    PHONE_LAST[best] = max(PHONE_LAST.pop(dev, 0), PHONE_LAST.get(best, 0))
    reg = (DDB.get(best) or ("",))[0] or best
    log(f"phone '{ident.strip()[:40]}' flies with {reg}: its positions now join that glider's track")
    return best


PHONE_REJ = []    # phone requests that could not be used (last 30): why, and the identifier if there was one, for the admin page


def phone_reject(q, body, why, path=None):
    ident = (q.get("id") or q.get("deviceid") or q.get("device_id") or [""])[0]
    if not ident and body:
        try:
            j = json.loads(body)
            ident = (j.get("device_id") or j.get("id") or "") if isinstance(j, dict) else ""
        except ValueError:
            pass
    now = int(time.time() * 1000)
    ident = str(ident or "")[:40]
    why = why + (f" (sent to {path})" if path else "")
    for r in PHONE_REJ:
        if r["id"] == ident and r["why"] == why:
            r["t"] = now; r["n"] += 1
            return
    PHONE_REJ.append({"id": ident, "why": why, "t": now, "n": 1})
    del PHONE_REJ[:-30]


PHONE_SEEN = {}   # identifier -> last contact: time, received, stored, reasons (also when nothing could be stored)


def phone_note(ident, dev, got, kept, why, pt=0):
    k = ident.strip().lower()
    first = k not in PHONE_SEEN
    PHONE_SEEN[k] = {"id": k, "label": ident.strip()[:40], "dev": dev, "t": int(time.time() * 1000), "got": got, "kept": kept,
                     "why": why, "pt": pt, "n": PHONE_SEEN.get(k, {}).get("n", 0) + 1}
    if len(PHONE_SEEN) > 200:
        PHONE_SEEN.pop(min(PHONE_SEEN, key=lambda x: PHONE_SEEN[x]["t"]))
    if first or (why and not kept and PHONE_SEEN[k]["n"] % 30 == 1):
        log(f"phone '{ident.strip()[:40]}': {got} position(s), {kept} kept" + (" — " + ", ".join(f"{v}× {r}" for r, v in why.items()) if why else ""))


DESPIKED = set()
CLEANED = set()   # devs whose stored phone positions were checked once (phone_clean)


def despike(dev, since):
    """Remove single positions that jump far away from both neighbours while those two are close together (a phone on
    the ground mixed into a flying glider's track)"""
    c = pool_get()
    try:
        P = c.execute("SELECT t,lat,lon,alt FROM pts WHERE dev=? AND t>=? ORDER BY t", (dev, since)).fetchall()
        bad = []
        d = lambda a, b: math.hypot((a[1] - b[1]) * 1.112, (a[2] - b[2]) * 1.112 * math.cos(math.radians(a[1] / 1e5)))
        i = 1
        while i < len(P) - 1:
            a, m, b = P[i - 1], P[i], P[i + 1]
            if d(a, m) > 2000 and d(m, b) > 2000 and d(a, b) < 1500:
                bad.append(m[0])
                i += 2
            else:
                i += 1
        if bad:
            c.executemany("DELETE FROM pts WHERE dev=? AND t=?", [(dev, t) for t in bad])
            c.commit()
        return len(bad)
    finally:
        pool_put(c)


def phones_load():
    c = pool_get()
    try:
        for i, dev, label, lt in c.execute("SELECT id,dev,label,last_t FROM phones").fetchall():
            if not DDB.get(dev):
                PHONE_META[dev] = label
            elif not reg_dev(label):
                PHONE_IDS[i] = dev   # paired with a glider while flying (see phone_pair)
            if DDB.get(dev) and dev not in DESPIKED:
                DESPIKED.add(dev)
                n = despike(dev, int(time.time() * 1000) - 3 * 86400000)
                if n:
                    log(f"phone track of {DDB[dev][0] or dev}: removed {n} stray position(s) mixed into the glider's track")
            if dev not in CLEANED:
                CLEANED.add(dev)
                n = phone_clean(dev, int(time.time() * 1000) - 3 * 86400000)
                if n:
                    log(f"phone track of {DDB[dev][0] if DDB.get(dev) else dev}: removed {n} repeated or impossible phone position(s)")
            PHONE_LAST[dev] = lt or 0
    finally:
        pool_put(c)


SPOT_API = "https://api.findmespot.com/spot-main-web/consumer/rest-api/2.0/public/feed/{id}/message.json"


def share_name(x):
    """A Garmin MapShare name, or 'spot:<feed id>' for a SPOT XML feed (the same list holds both)."""
    x = (x or "").strip()
    m = re.search(r"findmespot\.com/.*?/feed/([A-Za-z0-9]{20,60})", x) or re.fullmatch(r"(?:spot:)?([A-Za-z0-9]{25,60})", x)
    if m and ("findmespot" in x or x.lower().startswith("spot:") or (re.search(r"[a-z]", m.group(1)) and re.search(r"[A-Z]", m.group(1)) and re.search(r"\d", m.group(1)))):
        return "spot:" + m.group(1)
    m = re.search(r"share\.garmin\.com/(?:Feed/Share/)?([A-Za-z0-9_.-]{2,60})", x)
    n = m.group(1) if m else x
    return n if re.fullmatch(r"[A-Za-z0-9_.-]{2,60}", n) else None


def share_dev(name):
    return hashlib.sha1(("inreach:" + name.lower()).encode()).hexdigest()[:6].upper()


def spot_fetch(feed, pw, since_ms):
    """Positions from a SPOT XML feed (SPOT Gen3/Gen4/X, Trace). SPOT asks for at least 2.5 min between calls of one feed."""
    f = lambda ms: time.strftime("%Y-%m-%dT%H:%M:%S-0000", time.gmtime(ms / 1000))
    now = int(time.time() * 1000)
    qs = "startDate=%s&endDate=%s" % (f(max(since_ms, now - 7 * 86400000 + 60000)), f(now + 60000))
    if pw:
        qs += "&feedPassword=" + urllib.parse.quote(pw)
    req = urllib.request.Request(SPOT_API.format(id=feed) + "?" + qs, headers={"User-Agent": "glidar-tracks/" + VERSION})
    with urllib.request.urlopen(req, timeout=30) as r:
        j = json.loads(r.read().decode("utf-8", "replace") or "{}").get("response", {})
    if j.get("errors"):
        e = j["errors"].get("error") or {}
        e = e[0] if isinstance(e, list) else e
        if e.get("code") == "E-0195":       # no messages in this period: the feed itself is fine
            return [], None, None
        return None, None, None
    fm = j.get("feedMessageResponse") or {}
    msgs = (fm.get("messages") or {}).get("message") or []
    msgs = msgs if isinstance(msgs, list) else [msgs]
    pts, label, model = [], (fm.get("feed") or {}).get("name"), None
    for m in msgs:
        try:
            la, lo, t = float(m["latitude"]), float(m["longitude"]), int(m["unixTime"]) * 1000
        except (KeyError, TypeError, ValueError):
            continue
        if la == 0 and lo == 0:
            continue
        try:
            al = float(m.get("altitude") or 0)
        except (TypeError, ValueError):
            al = 0
        pts.append((t, la, lo, al))
        label = m.get("messengerName") or label
        mi = str(m.get("modelId") or "").upper().replace("SPOT", "").strip()
        model = ("SPOT Gen" + mi if mi.isdigit() else "SPOT " + mi.title()) if mi else model
    return pts, label, (model or "SPOT").strip()


def share_fetch(name, pw, since_ms):
    if name.startswith("spot:"):
        return spot_fetch(name[5:], pw, since_ms)
    d1 = time.strftime("%Y-%m-%dT%H:%Mz", time.gmtime(since_ms / 1000))
    req = urllib.request.Request(f"https://share.garmin.com/Feed/Share/{name}?d1={d1}",
                                 headers={"User-Agent": "glidar-tracks/" + VERSION})
    if pw:
        req.add_header("Authorization", "Basic " + base64.b64encode(f"glidar:{pw}".encode()).decode())
    with urllib.request.urlopen(req, timeout=30) as r:
        body = r.read().decode("utf-8-sig", "replace")
    if not body.strip():
        return None, None, None   # Garmin answers an unknown (or private, wrong password) map with an empty page
    root = ET.fromstring(body)
    pts, label, model = [], None, None
    for pm in root.iter(KML + "Placemark"):
        when = pm.find(f".//{KML}TimeStamp/{KML}when")
        co = pm.find(f".//{KML}Point/{KML}coordinates")
        if when is None or co is None:
            continue
        data = {e.get("name"): (e.findtext(KML + "value") or "") for e in pm.iter(KML + "Data")}
        if data.get("Valid GPS Fix", "True") != "True":
            continue
        try:
            lo, la, al = (float(v) for v in co.text.strip().split(",")[:3])
            t = calendar.timegm(time.strptime(when.text.strip()[:19], "%Y-%m-%dT%H:%M:%S")) * 1000
        except Exception:
            continue
        pts.append((t, la, lo, al))
        label = data.get("Map Display Name") or data.get("Name") or label
        model = data.get("Device Type") or model
    return pts, label, model


def share_add(c, name, pw=""):
    row = c.execute("SELECT dev, reg FROM shares WHERE name=?", (name,)).fetchone()
    dev = row[0] if row else share_dev(name)
    pts, label, model = share_fetch(name, pw, int(time.time() * 1000) - 86400000)
    if pts is None:
        if name.startswith("spot:"):
            raise ValueError("SPOT does not know this XML feed ID (or the feed is private and needs its password)")
        raise ValueError("Garmin has no public MapShare page called '%s' (or it needs a password)" % name)
    now = int(time.time() * 1000)
    c.execute("INSERT INTO shares(name,pw,dev,label,model,added,last_t,last_poll,err) VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET pw=excluded.pw",
              (name, pw, dev, label or name, model or ("SPOT" if name.startswith("spot:") else "inReach"), now, 0, now, None))
    if pts:
        c.executemany("INSERT OR IGNORE INTO pts(dev,t,lat,lon,alt,src) VALUES(?,?,?,?,?,?)",
                      [(dev, t, round(la * 1e5), round(lo * 1e5), round(al), 3) for t, la, lo, al in pts])
        c.execute("INSERT INTO ac VALUES(?,1,?) ON CONFLICT(dev) DO UPDATE SET last=excluded.last", (dev, now))
        c.execute("UPDATE shares SET last_t=MAX(COALESCE(last_t,0),?),last_poll=? WHERE name=?", (max(p[0] for p in pts), now, name))
    c.commit()
    shown = c.execute("SELECT " + SHARE_SHOWN + " FROM shares WHERE name=?", (name,)).fetchone()[0]
    share_meta(dev, shown, model or ("SPOT" if name.startswith("spot:") else "inReach"), row[1] if row else None)
    return dev, shown or name, len(pts)


def mapshare_loop():
    c = db_connect()
    for x in OPT.get("mapshare") or []:
        parts = [p.strip() for p in str(x).split(",")]
        n = share_name(parts[0])
        if n:
            try:
                share_add(c, n, parts[1] if len(parts) > 1 else "")
            except Exception as e:
                log(f"mapshare {n}: {e}")
    for name, dev, label, model, reg in c.execute("SELECT name,dev," + SHARE_SHOWN + ",model,reg FROM shares"):
        share_meta(dev, label, model, reg)
    while True:
        try:
            now = int(time.time() * 1000)
            for name, pw, dev, last_t, last_poll in c.execute("SELECT name,pw,dev,last_t,last_poll FROM shares").fetchall():
                if name.startswith("spot:"):
                    if now - (last_poll or 0) < 155000:   # SPOT: at most one call per feed every 2.5 min
                        continue
                    time.sleep(2)
                try:
                    pts, label, model = share_fetch(name, pw, max(last_t or 0, now - 86400000) - 60000)
                    pts = pts or []
                    new = [(dev, t, round(la * 1e5), round(lo * 1e5), round(al), 3) for t, la, lo, al in pts if t > (last_t or 0)]
                    if new:
                        c.executemany("INSERT OR IGNORE INTO pts(dev,t,lat,lon,alt,src) VALUES(?,?,?,?,?,?)", new)
                        c.execute("INSERT INTO ac VALUES(?,1,?) ON CONFLICT(dev) DO UPDATE SET last=excluded.last", (dev, now))
                    lt = max([last_t or 0] + [p[1] for p in new])
                    c.execute("UPDATE shares SET last_t=?,last_poll=?,err=NULL,label=COALESCE(?,label),model=COALESCE(?,model) WHERE name=?",
                              (lt, now, label, model, name))
                    if label:
                        r_ = c.execute("SELECT reg," + SHARE_SHOWN + " FROM shares WHERE name=?", (name,)).fetchone()
                        share_meta(dev, r_[1] if r_ else label, model or SHARE_META.get(dev, ("", SHARE_JOIN.get(dev, "inReach")))[1], r_[0] if r_ else None)
                except urllib.error.HTTPError as e:
                    c.execute("UPDATE shares SET last_poll=?,err=? WHERE name=?", (now, f"HTTP {e.code}", name))
                except Exception as e:
                    c.execute("UPDATE shares SET last_poll=?,err=? WHERE name=?", (now, str(e)[:200], name))
            c.commit()
        except Exception:
            STATE["errors"] += 1
            traceback.print_exc()
        time.sleep(max(30, int(OPT.get("mapshare_poll_s", 120))))


# ---------------- ADS-B (adsb.lol) ----------------
# Gliders with a transponder that sends ADS-B (or that receivers can place by multilateration) are picked up
# from the open adsb.lol network and stored like OGN points, under their ICAO address. Many gliders use that
# same address as their FLARM ID, so the points join the OGN track; Glidar shows an ADS-B position only where
# OGN has nothing recent. Only gliders: ADS-B category B1, or an address the OGN database lists as a glider.
ADSB_SEEN = {}    # dev -> time (ms) of the last ADS-B position
ADSB_META = {}    # dev -> (registration, ICAO type) from the ADS-B data
ADSB_NOT = {}     # address -> time (ms) it was last seen to be another aircraft than the glider the OGN database has under it
# ICAO types of gliders and motor gliders as adsb.lol names them (its general ones first)
GL_TYPES = set("""GLID GLIM SF25 SF28 DIMO G109 G103 VENT NIMB DUOD DISC ARCU ARCP ARCE ANTA JS1 JS3 JS3E JS3J RF3 RF4 RF5 RF9 RF10
AS14 AS16 AS20 AS21 AS22 AS24 AS25 AS26 AS28 AS29 AS30 AS31 AS32 AS33 AS34 A33E A33P DG40 DG50 DG60 DG80 DG1T LK7E LK8 LK9 LK10 LK17 LK19 LK20
PISI PIVI TAUR SINU TFUN AV68 S10 S12 SLG2 XIMA FOX""".split())
ADSB_ALIAS = {}   # ICAO hex -> OGN dev of the glider it flies with (same aircraft: FLARM and transponder)


# adsb.lol answers a limited number of requests a day: 500 per internet address, more with a key (option adsb_key). So only areas
# somebody is looking at are asked for: every minute while there are ADS-B gliders in them, else every 10 minutes. With a
# large allowance (a feeder key, 7,200 a day) other areas are recorded too, as long as the day's requests are not used up too fast.
# Repeated refusals can cost us the key, so the server counts its own requests (kept over a restart) and stops before the limits.
ADSB_Q = {"day": None, "hour": None, "until": 0, "no": 0}    # limits per day and hour as adsb.lol reports them; until: no requests before then; no: refusals in a row
ADSB_USED = {}    # "d<day number>" / "h<hour number>" (UTC) -> requests made
ADSB_CNT = os.path.join(DATA, "adsb_count.json")
ADSB_ASK = {}     # region index -> [time (s) of the last request, gliders in the answer]
VIEWED = {}       # region index -> time (s) somebody last had that area open
ADSB_429 = {"n": 0, "logged": 0}


def note_view(q):
    """remember which area a visitor looks at, from the place in the page's own requests (la/lo or near)"""
    try:
        if "la" in q and "lo" in q:
            la, lo = float(q["la"][0]), float(q["lo"][0])
        elif "near" in q:
            la, lo = (float(x) for x in q["near"][0].split(",")[:2])
        else:
            return
        i = region_of(la, lo)
        if hav(la, lo, OPT["regions"][i][0], OPT["regions"][i][1]) <= OPT["regions"][i][2]:
            VIEWED[i] = time.time()
    except (ValueError, IndexError):
        pass


def adsb_limits():
    """requests allowed per day and per hour: what adsb.lol reported, else its published numbers (Dec 2026)"""
    d = ADSB_Q["day"] or (1000 if OPT.get("adsb_key") else 500)
    return d, ADSB_Q["hour"] or (300 if d < 5000 else d)


def adsb_quota(h):
    """take over the limits from an answer's headers, like "20, 20;w=30, 300;w=3600, 1000;w=86400" (w: seconds)"""
    for n, w in re.findall(r"(\d+)\s*;\s*w=(\d+)", h.get("x-ratelimit-limit") or ""):
        if w in ("3600", "86400") and int(n) > 0:
            ADSB_Q["day" if w == "86400" else "hour"] = int(n)


def adsb_left(now):
    """requests we may still make: today, and right now (both with a margin, so the limits are never reached)"""
    if not ADSB_USED:
        try:
            with open(ADSB_CNT) as f:
                ADSB_USED.update({str(k): int(v) for k, v in json.load(f).items()})
        except (OSError, ValueError, AttributeError):
            pass
    d, h = adsb_limits()
    day = int(d * .95) - ADSB_USED.get("d%d" % (now // 86400), 0)
    return max(0, day), max(0, min(day, int(h * .9) - ADSB_USED.get("h%d" % (now // 3600), 0)))


def adsb_count(now):
    kd, kh = "d%d" % (now // 86400), "h%d" % (now // 3600)
    n = {kd: ADSB_USED.get(kd, 0) + 1, kh: ADSB_USED.get(kh, 0) + 1}
    ADSB_USED.clear()
    ADSB_USED.update(n)
    try:
        with open(ADSB_CNT + ".tmp", "w") as f:
            json.dump(n, f)
        os.replace(ADSB_CNT + ".tmp", ADSB_CNT)
    except OSError:
        pass


def adsb_due(now):
    """indices of the areas to ask for now, those being watched first"""
    lim = adsb_limits()[0]
    today, left = adsb_left(now)
    STATE["adsb_limit"], STATE["adsb_left"] = lim, today
    if now < ADSB_Q["until"] or left <= 0:
        return []
    big = lim >= 5000
    # ahead of an even spread over the day? then there is room for areas nobody is looking at
    room = big and today / lim > 1 - now % 86400 / 86400 - .05
    out = []
    for i, (la, lo, km) in enumerate(OPT["regions"]):
        # only where it is daytime (local solar time 6:00-20:30): nobody glides at night
        if not 6 <= (now / 3600 + lo / 15) % 24 <= 20.5:
            continue
        seen = now - VIEWED.get(i, 0) < 300
        if not seen and not room:
            continue
        t, n = ADSB_ASK.get(i, (0, 0))
        if now - t >= ((max(10, int(OPT.get("adsb_poll_s", 30))) if big else 60) if n else 600) - 2:
            out.append((not seen, t, i))
    return [i for _, _, i in sorted(out)][:left]


def adsb_other(hx, a, now_ms):
    """Is this another aircraft than the glider the OGN database lists under its address? Some owners registered a wrong ID there,
    which is the transponder address of a jet or a light plane: that one then showed up under the glider's name."""
    if a.get("category") == "B1":
        return False
    gs, d = a.get("gs"), DDB.get(hx)
    typ, reg = (a.get("t") or "").strip().upper(), _regkey(a.get("r"))
    if (a.get("category") in ("A2", "A3", "A4", "A5", "A6", "A7")
            or isinstance(gs, (int, float)) and gs > 220                                          # knots: over 400 km/h
            or typ and typ not in GL_TYPES and reg and d and _regkey(d[0]) and _regkey(d[0]) != reg):
        if hx not in ADSB_NOT:
            log(f"ADS-B {hx}: the OGN database has a glider under this address, but it is another aircraft ({typ or 'type unknown'}): left out")
        ADSB_NOT[hx] = now_ms
    return now_ms - ADSB_NOT.get(hx, -1e15) < 86400000


def adsb_gliders(acs, now_ms):
    """store the gliders among these aircraft (readsb's format: adsb.lol and the own receiver); returns (new points, gliders seen)"""
    n_new, live = 0, 0
    for a in acs:
        hx = str(a.get("hex") or "").upper()
        if not re.fullmatch(r"[0-9A-F]{6}", hx) or a.get("lat") is None or a.get("lon") is None:
            continue
        # a transponder set to the glider category, or a known glider; never one the DDB lists as something else
        # (an ultralight tow plane sent glider category and showed up as a glider)
        if not (a.get("category") == "B1" or hx in GLIDERS) or hx in NOTRACK or hx in NONGL:
            continue
        if adsb_other(hx, a, now_ms):
            ADSB_SEEN.pop(hx, None)
            continue
        if a.get("alt_baro") == "ground":
            continue
        sp = a.get("seen_pos", a.get("seen", 0)) or 0
        if sp > 30:
            continue
        ft = a.get("alt_geom") if isinstance(a.get("alt_geom"), (int, float)) else a.get("alt_baro")
        if not isinstance(ft, (int, float)):
            continue
        lat, lon = float(a["lat"]), float(a["lon"])
        if not in_regions(lat, lon):
            continue
        t = int(now_ms - sp * 1000)
        live += 1
        ADSB_META[hx] = ((a.get("r") or "").strip(), (a.get("t") or "").strip())
        la5, lo5, al = round(lat * 1e5), round(lon * 1e5), round(ft * 0.3048)
        dv = ADSB_ALIAS.get(hx)
        if not dv:
            dv = flies_with(hx, t, la5, lo5, al)
            if dv:      # the transponder of a glider that also sends FLARM: one track, under the OGN device
                ADSB_ALIAS[hx] = dv
                move_track(hx, dv)
                c = pool_get()
                try:
                    c.execute("INSERT OR REPLACE INTO adsb_alias VALUES(?,?)", (hx, dv))
                    c.commit()
                finally:
                    pool_put(c)
                log(f"ADS-B {hx} flies with {(DDB.get(dv) or ('',))[0] or dv}: its positions now join that glider's track")
            else:
                dv = hx
        ADSB_SEEN[dv] = max(ADSB_SEEN.get(dv, 0), t)
        l = LAST.get(hx)
        if l and (t - l[0] < OPT["min_interval_s"] * 1000 or (l[1] == la5 and l[2] == lo5)):
            continue
        LAST[hx] = (t, la5, lo5)
        with BUF_LOCK:
            BUF.append((dv, t, la5, lo5, al, 1))
            ACT[dv] = 1
        n_new += 1
    return n_new, live


def adsb_poll(now_ms):
    n_new, live = 0, 0
    for k, ri in enumerate(adsb_due(now_ms / 1000)):
        la, lo, km = OPT["regions"][ri]
        if k:
            time.sleep(2)   # spread the calls instead of a burst every poll
            now_ms = time.time() * 1000
        nm = max(10, min(250, round(km / 1.852)))
        url = OPT["adsb_url"].format(lat=f"{la:.3f}", lon=f"{lo:.3f}", nm=nm)
        hd = {"User-Agent": "ogn-track-recorder/" + VERSION + " (glidar.org)"}
        if OPT.get("adsb_key"):
            hd["x-api-key"] = str(OPT["adsb_key"]).strip()
        adsb_count(now_ms / 1000)
        ADSB_ASK[ri] = [now_ms / 1000, ADSB_ASK.get(ri, (0, 0))[1]]
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=hd), timeout=20) as r:
                adsb_quota(r.headers)
                ADSB_Q["no"] = 0
                d = json.load(r)
        except urllib.error.HTTPError as e:
            if e.code != 429:
                raise
            # the allowance counts for all areas together: no requests at all until adsb.lol says so
            adsb_quota(e.headers)
            try:
                wait = int(e.headers.get("Retry-After") or 0)
            except ValueError:
                wait = 0
            # refused again right after a pause: wait longer each time, up to an hour, whatever the answer says
            ADSB_Q["no"] += 1
            wait = max(60, min(86400, wait), min(3600, 60 * 2 ** min(6, ADSB_Q["no"] - 1)))
            ADSB_Q["until"] = now_ms / 1000 + wait
            try:
                why = e.read(200).decode("utf-8", "replace")
            except Exception:
                why = ""
            STATE["adsb_refusal"] = {"t": int(now_ms), "retry_after": e.headers.get("Retry-After"), "limit": e.headers.get("x-ratelimit-limit"),
                                     "left": e.headers.get("x-ratelimit-remaining")}      # the text only goes to the log: it may hold our address
            STATE["adsb_paused_until"] = int(ADSB_Q["until"] * 1000)
            ADSB_429["n"] += 1
            STATE["adsb_slowdowns"] = STATE.get("adsb_slowdowns", 0) + 1
            if time.time() - ADSB_429["logged"] > 3600:
                log(f"ADS-B: adsb.lol refused a request (limit {adsb_limits()[0]} a day, {adsb_limits()[1]} an hour); asking again after "
                    + time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(ADSB_Q["until"])) + (f". It said: {why}" if why else ""))
                ADSB_429.update(n=0, logged=time.time())
            break
        except Exception:
            ADSB_ASK[ri][0] -= 540 if not ADSB_ASK[ri][1] else 0      # no answer: try this area again after a minute
            raise
        n, m = adsb_gliders(d.get("ac") or [], now_ms)
        n_new, live = n_new + n, live + m
        ADSB_ASK[ri][1] = m
    return n_new, sum(v[1] for v in ADSB_ASK.values() if now_ms / 1000 - v[0] < 900)


def adsb_loop():
    if not OPT.get("adsb"):
        log("ADS-B: off")
        return
    log("ADS-B: polling", OPT["adsb_url"].split("/v2")[0], "with a key" if OPT.get("adsb_key") else "without a key (500 requests a day)")
    fails = 0
    while True:
        try:
            n, live = adsb_poll(time.time() * 1000)
            STATE["adsb_polls"] += 1
            STATE["adsb_points"] += n
            STATE["adsb_gliders_now"] = live
            STATE["adsb_error"] = None
            if fails >= 3:
                log(f"ADS-B: back after {fails} failed polls")
            fails = 0
            cut = time.time() * 1000 - 86400000
            for k in [k for k, v in ADSB_SEEN.items() if v < cut]:
                ADSB_SEEN.pop(k, None)
        except Exception as e:
            fails += 1
            STATE["adsb_error"] = str(e)[:200]
            # a single timeout now and then is normal for a free public feed: only note it once it keeps failing
            if fails in (3, 30) or fails % 300 == 0:
                log("ADS-B:", e)
        time.sleep(max(10, int(OPT.get("adsb_poll_s", 20))) * (1 if fails < 3 else 3))


# ---------------- the own ADS-B receiver ----------------
# An ADS-B receiver on this network (the Aviation Feeder add-on, or any readsb / tar1090) hears every aircraft with a transponder
# around it, once a second and without a daily limit. Its gliders are stored like those from adsb.lol. The other aircraft are not
# stored: they are kept in memory, with the last hour of their track, for Glidar's "Other aircraft" (/api/aircraft).
# Where the receiver stands, and how far and in which direction it hears an aircraft, is never passed on.
RX = {}            # ICAO address -> {what is known now, "p": [[t, lat, lon, alt m, 1], ...]}
RX_LOCK = threading.Lock()
RX_URL = {"url": None, "t": 0}
RX_TRK, RX_GONE = 3600000, 600000      # keep an hour of track; forget an aircraft 10 minutes after its last position


def rx_find():
    """where aircraft.json can be read: option receiver_url, else the Aviation Feeder add-on on this Home Assistant"""
    u = str(OPT.get("receiver_url") or "").strip().rstrip("/")
    if u:
        u = u if "://" in u else "http://" + u
        return [u] if u.endswith(".json") else [u + "/data/aircraft.json", u + "/tar1090/data/aircraft.json"]
    if not os.environ.get("SUPERVISOR_TOKEN"):
        return []
    out = []
    for a in (_sup("GET", "/addons", timeout=15).get("data") or {}).get("addons") or []:
        slug = str(a.get("slug") or "")
        if not slug.endswith("aviation_feeder") or a.get("state") not in (None, "started"):
            continue
        i = _sup("GET", f"/addons/{slug}/info", timeout=15).get("data") or {}
        for h in (i.get("hostname") or slug.replace("_", "-"), i.get("ip_address")):
            if h:
                out.append(f"http://{h}:{i.get('ingress_port') or 80}/data/aircraft.json")
    return out


def rx_get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"Accept-Encoding": "gzip"}), timeout=8) as r:
        b = r.read(20 << 20)
    d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    if not isinstance(d.get("aircraft"), list):
        raise ValueError("no aircraft list in the answer")
    return d


def rx_num(a, *ks):
    for k in ks:
        if isinstance(a.get(k), (int, float)) and not isinstance(a.get(k), bool):
            return a[k]
    return None


def rx_geoid(lat, lon):
    """GPS heights are above the ellipsoid; in and around the Benelux sea level lies about 45 m above that"""
    return 45 if 47 < lat < 56 and -4 < lon < 14 else 0


def rx_take(d, now_ms):
    """one reading of the receiver"""
    acs = d["aircraft"]
    # ages count from when the receiver wrote the list, unless its clock is off
    t0 = rx_num(d, "now")
    t0 = t0 * 1000 if t0 and abs(t0 * 1000 - now_ms) < 60000 else now_ms
    if OPT.get("adsb"):
        STATE["adsb_points"] += adsb_gliders(acs, t0)[0]
    for a in acs:
        hx, cat = str(a.get("hex") or "").upper(), str(a.get("category") or "")
        # not an aircraft address, a car on the airport, a glider (above), or somebody who does not want to be tracked
        if not re.fullmatch(r"[0-9A-F]{6}", hx) or cat[:1] == "C" or cat == "B1" or hx in NOTRACK:
            continue
        if hx in GLIDERS and now_ms - ADSB_NOT.get(hx, -1e15) > 86400000:
            continue
        la, lo, sp = rx_num(a, "lat"), rx_num(a, "lon"), rx_num(a, "seen_pos")
        if la is None or lo is None or sp is None or sp > 30 or a.get("alt_baro") == "ground" or not in_regions(la, lo):
            continue
        g = rx_num(a, "alt_geom")
        alt = g * .3048 - rx_geoid(la, lo) if g is not None else rx_num(a, "alt_baro")
        if alt is None:
            continue
        alt = round(alt if g is not None else alt * .3048)
        t, gs, vr = int(t0 - sp * 1000), rx_num(a, "gs"), rx_num(a, "geom_rate", "baro_rate")
        known = DDB.get(hx)
        hide = bool(known and not known[3] and hx not in ADSB_NOT)        # its owner asked OGN not to show who it is
        # words from the radio or the receiver's database: plain characters only
        w = lambda k, n: re.sub(r"[^ -~]", "", str(a.get(k) or "")).strip()[:n]
        em = w("emergency", 12)
        v = {"la": round(la, 5), "lo": round(lo, 5), "alt": alt, "t": t, "gs": None if gs is None else round(gs * 1.852),
             "trk": rx_num(a, "track", "true_heading"), "vz": None if vr is None else round(vr * .00508, 1), "cat": cat[:2],
             "r": "" if hide else w("r", 12), "f": "" if hide else w("flight", 8), "m": w("desc", 60) or w("t", 8),
             "sq": w("squawk", 4), "em": "" if em == "none" else em, "sel": rx_num(a, "nav_altitude_mcp"), "h": 1 if hide else None}
        with RX_LOCK:
            o = RX.get(hx)
            p = o["p"] if o else []
            if o:
                if t < o["t"]:
                    continue
                for k in ("r", "f", "m", "cat"):        # sent now and then only
                    v[k] = v[k] or o[k]
            if not p or t - p[-1][0] >= 9500:
                p.append([t, v["la"], v["lo"], alt, 1])
            while p and p[0][0] < t - RX_TRK:
                p.pop(0)
            v["p"] = p
            RX[hx] = v
    with RX_LOCK:
        for hx in [k for k, v in RX.items() if v["t"] < now_ms - RX_GONE]:
            del RX[hx]
        STATE["receiver_aircraft"] = sum(v["t"] > now_ms - 60000 for v in RX.values())


def rx_list(bb, now):
    """the aircraft heard in the last minute (inside the box s, w, n, e)"""
    with RX_LOCK:
        return {k: {x: y for x, y in v.items() if x != "p" and y not in (None, "")} for k, v in RX.items()
                if v["t"] > now - 60000 and (not bb or bb[0] <= v["la"] <= bb[2] and bb[1] <= v["lo"] <= bb[3])}


def rx_loop():
    if not OPT.get("receiver") or OPT.get("primary_url") and not OPT.get("receiver_url"):
        return
    fails = 0
    while True:
        try:
            if not RX_URL["url"]:
                urls, err = rx_find(), None
                if not urls:        # no receiver here: look again now and then
                    STATE["receiver_error"] = "no receiver found"
                    time.sleep(600)
                    continue
                for u in urls:
                    try:
                        rx_get(u)
                        RX_URL["url"] = u
                        log("own ADS-B receiver:", u)
                        break
                    except Exception as e:
                        err = e
                else:
                    raise err
            d = rx_get(RX_URL["url"])
            now_ms = time.time() * 1000
            rx_take(d, now_ms)
            STATE.update(receiver_ok=True, receiver_t=int(now_ms), receiver_error=None)
            fails = 0
        except Exception as e:
            fails += 1
            # the status page is public: what went wrong, not where the receiver is
            STATE.update(receiver_ok=False, receiver_error=type(e).__name__)
            if fails in (1, 30) or fails % 500 == 0:
                log("own ADS-B receiver:", RX_URL["url"] or "", e)
            if fails % 12 == 0:
                RX_URL["url"] = None        # it may have moved
        time.sleep(5 if fails < 12 else 60)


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
    if OPT.get("primary_url"):
        return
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


def fd_count():
    try:
        return len(os.listdir("/proc/self/fd"))
    except Exception:
        return -1


def fd_watchdog():
    """Safety net: if file descriptors still pile up, restart the server process in place
    instead of ending up unable to open the database."""
    soft = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
    while True:
        time.sleep(60)
        n = fd_count()
        STATE["fds"] = n
        STATE["threads"] = threading.active_count()
        if soft > 0 and n > soft * 0.7:
            log(f"{n} open files (limit {soft}); restarting the server")
            os.execv(sys.executable, [sys.executable] + sys.argv)


def main():
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        want = 8192 if hard == resource.RLIM_INFINITY else min(hard, 8192)
        if soft != resource.RLIM_INFINITY and soft < want:
            resource.setrlimit(resource.RLIMIT_NOFILE, (want, hard))
    except Exception:
        pass
    log(f"Glidar server {VERSION}; regions {OPT['regions']}; types {sorted(OPT['aircraft_types'])}; open file limit {resource.getrlimit(resource.RLIMIT_NOFILE)[0]}")
    db_init()
    ddb_reload()
    phones_load()
    c = pool_get()
    try:
        ADSB_ALIAS.update(dict(c.execute("SELECT hx,dev FROM adsb_alias").fetchall()))
    finally:
        pool_put(c)
    if OPT.get("primary_url"):
        log(f"backup server for {OPT['primary_url']}")
    for fn in (flusher, ddb_loop, aprs_loop, adsb_loop, rx_loop, convek_loop, mapshare_loop, stats_loop, sensor_loop, fd_watchdog, sync_loop):
        threading.Thread(target=fn, daemon=True).start()
    if SAT and OPT.get("sat"):
        SAT.setup(OPT.get("sat_regions") or [], log, light=bool(OPT.get("primary_url")), data=DATA)
        threading.Thread(target=SAT.loop, daemon=True).start()
        log(f"satellite clouds for {len(SAT.AREAS)} area(s), keeping up to {SAT.KEEP} images")
    elif OPT.get("sat"):
        log("satellite clouds off:", _SAT_ERR)
    if OPT.get("photo") and not OPT.get("primary_url"):
        PHOTO.setup(OPT["regions"], DATA, int(OPT.get("photo_max_mb") or 4000), log, "glidar-tracks/" + VERSION + " (glidar.org)")
    srv = ThreadingHTTPServer(("0.0.0.0", HTTP_PORT), H)
    if OPT["ssl"]:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(os.path.join("/ssl", OPT["certfile"]), os.path.join("/ssl", OPT["keyfile"]))
        srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    log(f"HTTP{'S' if OPT['ssl'] else ''} API on port {HTTP_PORT}")
    srv.serve_forever()


if __name__ == "__main__":
    main()
