# The thermal heatmap, added up on this server (Glidar's "Heatmap" layer).
#
# Before 0.9.74 every visitor's browser fetched all cells flown over and all climbs (/api/stats, 30 MB for Namibia) and did the adding
# itself. Now each new day of statistics is added once to a grid per area, kept in <data>/heat/<area>.npz, and /api/heat sends only two
# small grids: V = flights that passed each 1 km cell, C = flights that found a good climb there. Glidar adds its own logged flights to
# them (Namibia, Benelux), smooths them and draws the colours, so the look can change without an update here.
#
# Everything can be rebuilt from stat_vis2 and stat_climbs: deleting <data>/heat is harmless.
import base64, datetime, gzip, json, math, os, threading, time, urllib.request, zlib

import numpy as np

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None

# home: the point Glidar's kilometre grid is laid out from (SAFREF / home in index.html). grid: x0, y0, nx, ny of the logged flights' maps,
# or bb: south, west, north, east (HOWN in index.html). gnd: ground height for tracing climbs down to their source. thr: climb rate (m/s)
# and height gain (m) that make a climb a good one. logged: the site file lists logged flights, whose days must not be counted twice.
AREAS = {
    "veronica": {"home": (-23.4334, 18.2714), "grid": (-218, -160, 427, 422), "gnd": 1345, "thr": (2.0, 300), "logged": True},
    "benelux": {"home": (51.4, 4.9), "grid": (-164, -158, 435, 373), "gnd": 40, "thr": (1.4, 200), "logged": True, "seasons": True},
    "alps": {"home": (43.7378, 5.7847), "bb": (41.3, 4.4, 50.5, 17.4), "gnd": 500, "tz": "Europe/Paris"},
    "seau": {"home": (-36.5519, 146.0067), "bb": (-41.8, 138.7, -28.2, 155.3), "gnd": 200, "tz": "Australia/Melbourne"},
    "nz": {"home": (-44.4867, 169.97), "bb": (-48.6, 164.2, -40.4, 175.8), "gnd": 420, "tz": "Pacific/Auckland"},
    "chile": {"home": (-33.3806, -70.5819), "bb": (-37.5, -75.5, -29.3, -65.7), "gnd": 600, "tz": "America/Santiago"},
    "ontario": {"home": (43.322, -80.176), "bb": (38.8, -86.4, 47.9, -73.9), "gnd": 260, "tz": "America/Toronto"},
}
DAYPARTS = {"all": None, "morning": (0, 12.5), "midday": (12.5, 15), "afternoon": (15, 24)}
DAYPARTS_S = {"all": None, "t0": (0, 12), "t12": (12, 14), "t14": (14, 16), "t16": (16, 24)}
SEASONS = {"y": range(1, 13), "spr": range(1, 6), "esu": range(6, 8), "lsu": range(8, 13)}
FORMAT = 1            # raise it to have every area built again
MAX_CLIMBS = 20000    # newest climbs sent for the "Climbs" dots

CACHE, LOCK = {}, threading.Lock()
_OFF = {}


def grid(a):
    if "grid" in a:
        return a["grid"]
    s, w, n, e = a["bb"]
    (xa, ya), (xb, yb) = _xy(a, n, w), _xy(a, s, e)
    x0, y0 = math.floor(xa), math.floor(ya)
    return x0, y0, math.ceil(xb) - x0, math.ceil(yb) - y0


def _xy(a, la, lo):
    h = a["home"]
    return (lo - h[1]) * math.cos(math.radians(h[0])) * 111.2, -(la - h[0]) * 111.2


def box(a):
    """south, west, north, east of the grid."""
    x0, y0, nx, ny = grid(a); h = a["home"]; k = math.cos(math.radians(h[0])) * 111.2
    return h[0] - (y0 + ny) / 111.2, h[1] + x0 / k, h[0] - y0 / 111.2, h[1] + (x0 + nx) / k


def keys(a):
    if a.get("seasons"):
        return [(f"{p}_{s}", w, set(m)) for p, w in DAYPARTS_S.items() for s, m in SEASONS.items()]
    return [(p, w, None) for p, w in DAYPARTS.items()]


def _offset(a, day, tz_off):
    """Local time minus UTC on that day (s), and local time minus the clock the visit masks were made with (half hours)."""
    t = datetime.datetime.strptime(day, "%Y-%m-%d").replace(hour=12, tzinfo=datetime.timezone.utc)
    base = tz_off(t.timestamp(), a["home"][0])
    off = base
    if a.get("tz") and ZoneInfo:
        off = int(t.astimezone(ZoneInfo(a["tz"])).utcoffset().total_seconds())
    return off, round((off - base) / 1800)


def add_day(c, a, day, G, tz_off):
    """Adds one day to the grids in G ({name: array}); returns the hashes of the flights with climbs in the area (their number is shown)."""
    x0, y0, nx, ny = grid(a); N = nx * ny; mo = int(day[5:7]); s, w, n, e = box(a)
    off, sh = _offset(a, day, tz_off)
    K = [(k, win) for k, win, ms in keys(a) if ms is None or mo in ms]
    bits = {}
    for k, win in K:
        if win:
            b = 0
            for q in range(48):
                if win[0] * 2 <= (q + sh) % 48 < win[1] * 2:
                    b |= 1 << q
            bits[k] = b
    notime = False
    cur = c.execute("SELECT ci,cj,m,n FROM stat_vis2 WHERE day=? AND ci BETWEEN ? AND ? AND cj BETWEEN ? AND ?",
                    (day, math.floor(s * 100) - 1, math.ceil(n * 100) + 1, math.floor(w * 100) - 1, math.ceil(e * 100) + 1))
    while True:
        rows = cur.fetchmany(100000)
        if not rows:
            break
        r = np.array(rows, dtype=np.int64)
        x, y = _xy(a, (r[:, 0] + .5) / 100, (r[:, 1] + .5) / 100)
        i, j = np.floor(x - x0).astype(np.int64), np.floor(y - y0).astype(np.int64)
        ok = (i >= 0) & (j >= 0) & (i < nx) & (j < ny)
        idx, m, cnt = (j * nx + i)[ok], r[ok, 2], r[ok, 3]
        notime = notime or bool((m == 0).any())
        for k, win in K:
            q = slice(None) if win is None else (m & bits[k]) != 0
            np.add.at(G["V_" + k], idx[q], cnt[q].astype(np.uint32))
    cl = c.execute("SELECT fh,t,lat,lon,a0,rate,gain,we,wn FROM stat_climbs WHERE day=? AND lat BETWEEN ? AND ? AND lon BETWEEN ? AND ?",
                   (day, s, n, w, e)).fetchall()
    fl = {}
    for r in cl:
        fl.setdefault(r[0], len(fl))
    good = [r for r in cl if r[5] >= a.get("thr", (1.4, 200))[0] and r[6] >= a.get("thr", (1.4, 200))[1]]
    if good:
        f = np.array([fl[r[0]] for r in good], dtype=np.int64)
        h = np.array([((r[1] + off) % 86400) / 3600 for r in good])
        la, lo, a0, rate = (np.array([r[q] for r in good], dtype=float) for q in (2, 3, 4, 5))
        wind = np.array([r[7] is not None for r in good]); we, wn = (np.array([r[q] or 0 for r in good], dtype=float) for q in (7, 8))
        ts = np.maximum(0, a0 - a["gnd"]) / (rate + .8)
        gla = la - wn * ts / 111200; glo = lo - we * ts / (111200 * np.cos(np.radians(la)))
        for vw, pla, plo, use in (("CA_", la, lo, np.ones(len(good), bool)), ("CS_", gla, glo, wind & (a0 - a["gnd"] <= 2500))):
            x, y = _xy(a, pla, plo); u = []; own = []
            for dj in range(-2, 3):
                for di in range(-2, 3):
                    cx, cy = np.floor(x - x0).astype(np.int64) + di, np.floor(y - y0).astype(np.int64) + dj
                    ok = use & (cx >= 0) & (cy >= 0) & (cx < nx) & (cy < ny) & ((x0 + cx + .5 - x) ** 2 + (y0 + cy + .5 - y) ** 2 < 2.25)
                    p = np.nonzero(ok)[0]; own.append(p); u.append(f[p] * N + (cy * nx + cx)[p])
            u, own = np.concatenate(u), np.concatenate(own)
            for k, win in K:
                if win is None:
                    q = u
                elif notime:
                    continue
                else:
                    q = u[(h[own] >= win[0]) & (h[own] < win[1])]
                np.add.at(G[vw + k], np.unique(q) % N, np.uint32(1))      # a flight counts once per cell
    return len(fl)


def _file(data, site):
    return os.path.join(data, "heat", site + ".npz")


def _logged(site, url):
    r = urllib.request.Request(f"{url}/sites/{site}.json", headers={"User-Agent": "glidar-tracks"})
    return {f["d"] for f in json.loads(urllib.request.urlopen(r, timeout=60).read())["fl"]}


def update(c, data, url, tz_off, log, rev=1):
    """Adds the days of statistics that are not in the grids yet (rev: see STAT_REV in server.py; higher than before = all days again). One area at a time, to keep the memory it needs small."""
    os.makedirs(os.path.join(data, "heat"), exist_ok=True)
    have = [d for (d,) in c.execute("SELECT day FROM stat_days ORDER BY day")]
    for site, a in AREAS.items():
        fn = _file(data, site); g = grid(a); meta = None
        try:
            with np.load(fn) as z:
                meta = json.loads(str(z["meta"]))
        except (OSError, ValueError, KeyError, zlib.error):
            pass
        sig = [FORMAT, *g, a["gnd"], *a.get("thr", (1.4, 200)), *a["home"]]
        if meta and (meta["sig"] != sig or meta.get("rev", 1) < rev):
            meta = None
        skip = set(meta["skip"]) if meta else set()
        if a.get("logged"):
            try:
                skip = _logged(site, url)
            except Exception as e:
                if not meta:                       # never build without knowing them: those flights would count twice
                    log(f"heatmap {site}: can't read the logged flights: {e}"); continue
        want = [d for d in have if d not in skip]
        done = {d: n for d, n in meta["days"]} if meta else {}
        if meta and set(done) == set(want):
            continue
        t0 = time.time()
        names = [p + k for k, _, _ in keys(a) for p in ("V_", "CA_", "CS_")]
        if meta and set(done) <= set(want):
            with np.load(fn) as z:
                G = {k: z[k] for k in names}
        else:                                      # new, or a day was taken out again
            G = {k: np.zeros(g[2] * g[3], np.uint32) for k in names}; done = {}
        new = [d for d in want if d not in done]
        for d in new:
            done[d] = add_day(c, a, d, G, tz_off)
        meta = {"sig": sig, "rev": max(rev, meta.get("rev", 1) if meta else 1), "skip": sorted(skip), "days": sorted(done.items())}
        with open(fn + ".tmp", "wb") as f:
            np.savez_compressed(f, meta=np.array(json.dumps(meta)), **G)
        os.replace(fn + ".tmp", fn)
        del G
        with LOCK:
            for k in [k for k in CACHE if k[0] == site]:
                CACHE.pop(k)
        log(f"heatmap {site}: {len(new)} days added in {time.time() - t0:.1f} s, {os.path.getsize(fn) / 1e6:.1f} MB")


def _pack(o):
    raw = json.dumps(o, separators=(",", ":")).encode()
    return raw, gzip.compress(raw, 6)


def answer(c, data, site, q):
    """(json, gzipped json) for /api/heat, or None while the area has not been added up yet. KeyError: no such area or map."""
    a = AREAS[site]
    climbs = bool(q.get("climbs"))
    k = q.get("per", ["all"])[0] + ("_" + q.get("se", ["y"])[0] if a.get("seasons") else "")
    vw = {"alt": "CA_", "src": "CS_"}[q.get("vw", ["alt"])[0]]
    if k not in [x[0] for x in keys(a)]:
        raise KeyError(k)
    ck = (site, "climbs") if climbs else (site, vw + k)
    with LOCK:                                     # one at a time: the second visitor finds the first one's answer
        if ck in CACHE:
            return CACHE[ck]
        try:
            z = np.load(_file(data, site))
        except OSError:
            return None
        with z:
            meta = json.loads(str(z["meta"]))
            if climbs:
                s, w, n, e = box(a); thr = a.get("thr", (1.4, 200))
                rows = c.execute("SELECT day,fh,ph,t,lat,lon,a0,a1,rate,gain,we,wn FROM stat_climbs WHERE lat BETWEEN ? AND ? AND lon BETWEEN ? AND ?"
                                 " AND rate>=? AND gain>=? ORDER BY t DESC LIMIT ?", (s, n, w, e, *thr, MAX_CLIMBS)).fetchall()
                hit = _pack({"climbs": rows})
            else:
                D = [d for d, n in meta["days"] if n]; x0, y0, nx, ny = grid(a)
                o = {"x0": x0, "y0": y0, "nx": nx, "ny": ny, "nd": len(D), "nfl": sum(n for _, n in meta["days"]),
                     "from": D[0] if D else None, "to": D[-1] if D else None}
                if D:
                    for name, arr in (("v", z["V_" + k]), ("c", z[vw + k])):
                        o[name] = base64.b64encode(zlib.compress(np.minimum(arr, 65535).astype("<u2").tobytes(), 9)).decode()
                hit = _pack(o)
        while len(CACHE) >= 60:
            CACHE.pop(next(iter(CACHE)))
        CACHE[ck] = hit
        return hit
