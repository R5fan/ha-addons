"""Netto map: how much the air itself went up or down along the gliders' paths in the last hour.

netto = the glider's vertical speed + its own sink at its airspeed (from a polar by glider type).
Circling counts as climb + a typical circling sink. The values are spread over about 2.5 km and
averaged; places nobody flew through stay empty. Wind comes from how the circling gliders drift.
Points low over the ground (landing circuits, aerotows) and the first minutes after take-off are left out.
"""
import base64, io, math, os, threading, time, urllib.request

import numpy as np
from PIL import Image

CELL = 0.8          # km per pixel
SIGMA = 2.6         # km, how far one value spreads
WIN = 60 * 60000    # ms of track used
SLOT = 120000       # a new map every 2 minutes
CACHE, LOCK = {}, threading.Lock()
STATS = {}

# ---- polars: sink (m/s) by airspeed (km/h); s0 at 80 km/h, then a·dv² + b·dv ----
# racing and open class as usually flown here, with water ballast: 160 km/h -> 1.4 and 1.15 m/s
POL = {"open": (0.60, 1.09e-4, -0.0019), "std": (0.70, 1.25e-4, -0.00125), "club": (0.75, 2.03e-4, 0.0056)}
OPEN = ("ash 25", "ash25", "ash 30", "ash30", "ash 31", "ash31", "nimbus", "eb 28", "eb28", "eb 29", "eb29", "quintus",
        "21m", "asw 22", "asw22", "arcus", "jonker js1 21", "as 33", "as33", "ash 26", "ash26", "concordia", "antares 23")
CLUB = ("ask 21", "ask21", "ask 13", "ask13", "astir", "twin", "g103", "g 103", "grob", "libelle", "ka 6", "ka6", "ka 8", "ka8",
        "ask 23", "ask23", "pegase", "lak-12", "lak12", "puchacz", "bocian", "janus", "dg-1000", "dg1000", "dg 1000", "junior",
        "pirat", "jantar", "standard cirrus", "std cirrus", "hornet", "ls 4", "ls4", "ls 1", "ls1", "asw 19", "asw19")


def polar_of(model):
    m = (model or "").lower()
    if any(k in m for k in OPEN):
        return POL["open"]
    if any(k in m for k in CLUB):
        return POL["club"]
    return POL["std"]


def sink(v, p):
    s0, a, b = p
    if v <= 80:
        return s0 + 0.004 * (80 - v)
    d = v - 80
    return s0 + a * d * d + b * d


# ---- ground height: Mapterhorn terrain tiles (z8, about 300 m a pixel), kept on disk ----
DEMZ = 8
DEMC = {}


def _dem_tile(x, y, ddir):
    k = (x, y)
    if k in DEMC:
        return DEMC[k]
    f = os.path.join(ddir, "%d_%d_%d.npy" % (DEMZ, x, y))
    a = None
    try:
        if os.path.exists(f):
            a = np.load(f)
        else:
            req = urllib.request.Request("https://tiles.mapterhorn.com/%d/%d/%d.webp" % (DEMZ, x, y), headers={"User-Agent": "Glidar"})
            raw = urllib.request.urlopen(req, timeout=20).read()
            im = np.asarray(Image.open(io.BytesIO(raw)).convert("RGB"), np.float32)
            a = (im[..., 0] * 256 + im[..., 1] + im[..., 2] / 256 - 32768).astype(np.int16)
            os.makedirs(ddir, exist_ok=True)
            np.save(f, a)
    except Exception:
        a = None
    if len(DEMC) > 200:
        DEMC.clear()
    DEMC[k] = a
    return a


def ground(la, lo, ddir):
    """ground height (m) for arrays of lat/lon; NaN where unknown"""
    n = 2 ** DEMZ
    fx = (lo + 180) / 360 * n
    r = np.radians(np.clip(la, -85, 85))
    fy = (1 - np.log(np.tan(r) + 1 / np.cos(r)) / np.pi) / 2 * n
    tx, ty = fx.astype(int), fy.astype(int)
    out = np.full(la.shape, np.nan, np.float32)
    for x, y in set(zip(tx.tolist(), ty.tolist())):
        a = _dem_tile(x, y, ddir)
        if a is None:
            continue
        sel = (tx == x) & (ty == y)
        S = a.shape[0]
        px = np.clip(((fx[sel] - x) * S).astype(int), 0, S - 1)
        py = np.clip(((fy[sel] - y) * S).astype(int), 0, S - 1)
        out[sel] = a[py, px]
    return out


def _box(a, r, ax):
    c = np.cumsum(np.pad(a, [(r + 1, r) if i == ax else (0, 0) for i in range(2)]), axis=ax)
    if ax == 0:
        return (c[2 * r + 1:] - c[:-2 * r - 1]) / (2 * r + 1)
    return (c[:, 2 * r + 1:] - c[:, :-2 * r - 1]) / (2 * r + 1)


def blur(a, sig):
    """Gaussian blur, close enough: three box blurs"""
    r = max(1, int(round((math.sqrt(4 * sig * sig + 1) - 1) / 2)))
    for _ in range(3):
        a = _box(_box(a, r, 0), r, 1)
    return a


# colours: blue (sink) - cyan (0) - green - yellow - orange - red, from -2 to +4 m/s
STOPS = [(-2, (59, 76, 192)), (-0.5, (79, 143, 240)), (0.4, (58, 214, 230)), (1, (76, 209, 122)),
         (1.7, (184, 224, 74)), (2.5, (255, 226, 61)), (3.4, (255, 154, 31)), (4, (232, 70, 30))]


def colour(v):
    xs = [s[0] for s in STOPS]
    return np.stack([np.interp(v, xs, [s[1][i] for s in STOPS]) for i in range(3)], -1)


def _hav(la1, lo1, la2, lo2):
    p1, p2 = np.radians(la1), math.radians(la2)
    d = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * math.cos(p2) * np.sin(np.radians(lo2 - lo1) / 2) ** 2
    return 12742 * np.arcsin(np.sqrt(d))


def compute(c, t_end, near, ddir, skip=()):
    t0 = t_end - WIN - 15 * 60000   # a little earlier too, to know where gliders took off
    models = dict(c.execute("SELECT dev, model FROM ddb").fetchall())
    rows = c.execute("SELECT p.dev,p.t,p.lat,p.lon,p.alt FROM pts p JOIN ac a ON a.dev=p.dev WHERE a.typ=1 AND p.t>=? AND p.t<=? "
                     "AND p.lat BETWEEN ? AND ? AND p.lon BETWEEN ? AND ? ORDER BY p.dev,p.t",
                     (t0, t_end, round((near[0] - 5) * 1e5), round((near[0] + 5) * 1e5),
                      round((near[1] - 6) * 1e5), round((near[1] + 6) * 1e5))).fetchall()
    by = {}
    for dev, t, la, lo, al in rows:
        if dev in skip or al <= 0:
            continue
        by.setdefault(dev, []).append((t / 1000, la / 1e5, lo / 1e5, al))
    K = math.cos(math.radians(near[0]))
    S, AGLS, used = [], [], set()
    for di, (dev, L) in enumerate(by.items()):
        p = np.array(L, float)
        if len(p) < 20:
            continue
        p = p[_hav(p[:, 1], p[:, 2], near[0], near[1]) < 450]
        if len(p) < 20:
            continue
        t, la, lo, a = p[:, 0], p[:, 1], p[:, 2], p[:, 3]
        x, y = (lo - near[1]) * K * 111.2, (la - near[0]) * 111.2
        dt = np.maximum(np.diff(t), 1)
        sp = np.r_[0, np.hypot(np.diff(x), np.diff(y)) / dt * 3600]
        if (sp > 400).sum() >= 8 and (sp > 400).mean() > 0.04:    # a transmitter sending broken positions
            continue
        ok = sp < 300
        t, la, lo, a, x, y, sp = t[ok], la[ok], lo[ok], a[ok], x[ok], y[ok], sp[ok]
        if len(t) < 20:
            continue
        g = ground(la, lo, ddir)
        if np.isnan(g).all():
            g[:] = a.min()
        else:
            g = np.where(np.isnan(g), np.nanmin(g), g)
        agl = a - g
        onground = (agl < 150) & (sp < 40)
        tg = t[onground]
        pol = polar_of(models.get(dev))
        gap = np.diff(t)
        for tc in np.arange(max(t[0] + 15, (t_end - WIN) / 1000), t[-1] - 15, 5.0):
            i0, i1 = np.searchsorted(t, tc - 15), np.searchsorted(t, tc + 15)
            if i0 == 0 or i1 >= len(t) or gap[i0 - 1:i1].max() > 20:
                continue
            k = np.searchsorted(tg, tc)
            if k and tc - tg[k - 1] < 480:      # the first 8 minutes after take-off: the tow or the engine
                continue
            sl = slice(i0 - 1, i1 + 1)
            xi = np.interp([tc - 15, tc, tc + 15, tc - 5, tc + 5], t[sl], x[sl])
            yi = np.interp([tc - 15, tc, tc + 15, tc - 5, tc + 5], t[sl], y[sl])
            ai = np.interp([tc - 15, tc + 15], t[sl], a[sl])
            path = np.hypot(np.diff(x[i0:i1]), np.diff(y[i0:i1])).sum() if i1 - i0 > 1 else 0.0
            v = path / 30 * 3600
            if v < 40 or v > 320:
                continue
            straight = math.hypot(xi[2] - xi[0], yi[2] - yi[0])
            circ = path > 0.3 and straight < 0.55 * path
            hg = float(np.interp(tc, t, agl))
            AGLS.append(hg); used.add(dev)
            S.append((tc, xi[1], yi[1], (ai[1] - ai[0]) / 30, (xi[2] - xi[0]) / 30 * 3600, (yi[2] - yi[0]) / 30 * 3600,
                      circ, hg, pol[0], pol[1], pol[2],
                      (xi[3] - xi[0]) * 360, (yi[3] - yi[0]) * 360, (xi[2] - xi[4]) * 360, (yi[2] - yi[4]) * 360, di))  # km/h at the start and the end; glider
    if len(S) < 50:
        return {"t": t_end, "n": 0}
    S = np.array(S, float)
    # low over the ground: landing circuits and final approaches with airbrakes. The limit follows the day:
    # 1000 m on a high day (Namibia), about 40 % of the usual working height on a low one
    lim = min(1000.0, 0.4 * float(np.percentile(AGLS, 90)))
    S = S[S[:, 7] >= lim]
    if len(S) < 50:
        return {"t": t_end, "n": 0}
    cs = S[:, 6] == 1
    c_ = S[cs]
    wx, wy = (float(np.median(c_[:, 4])), float(np.median(c_[:, 5]))) if len(c_) > 20 else (0.0, 0.0)
    net = np.empty(len(S))
    for k in range(len(S)):
        if cs[k]:
            net[k] = S[k, 3] + 0.9
        else:
            v = min(250.0, max(70.0, math.hypot(S[k, 4] - wx, S[k, 5] - wy)))
            # total energy: a pull-up trades speed for height, that is not lift
            va = math.hypot(S[k, 11] - wx, S[k, 12] - wy) / 3.6
            vb = math.hypot(S[k, 13] - wx, S[k, 14] - wy) / 3.6
            te = (vb * vb - va * va) / (2 * 9.81) / 20
            net[k] = S[k, 3] + te + sink(v, (S[k, 8], S[k, 9], S[k, 10]))
    net = np.clip(net, -4, 5)
    STATS.update(straight=np.percentile(net[~cs], [10, 50, 90]).round(2).tolist(), circ=np.percentile(net[cs], [10, 50, 90]).round(2).tolist())
    # grid in lat/lon
    x0, x1 = np.percentile(S[:, 1], 0.5) - 10, np.percentile(S[:, 1], 99.5) + 10
    y0, y1 = np.percentile(S[:, 2], 0.5) - 10, np.percentile(S[:, 2], 99.5) + 10
    cell = max(CELL, (x1 - x0) / 700, (y1 - y0) / 700)
    W, H = int((x1 - x0) / cell) + 1, int((y1 - y0) / cell) + 1
    keep = (S[:, 1] > x0) & (S[:, 1] < x1) & (S[:, 2] > y0) & (S[:, 2] < y1)
    S, net, cs = S[keep], net[keep], cs[keep]
    age = (t_end / 1000 - S[:, 0]) / 60
    wt = (1 - 0.5 * age / (WIN / 60000)) * np.where(cs, 0.3, 1.0)
    ix = ((S[:, 1] - x0) / cell).astype(int)
    iy = (H - 1 - ((S[:, 2] - y0) / cell)).astype(int)     # row 0 = north
    hexes = hex_cells(S, net, cs, age)
    sw = np.zeros((H, W)); sv = np.zeros((H, W))
    np.add.at(sw, (iy, ix), wt)
    np.add.at(sv, (iy, ix), wt * net)
    sig = SIGMA / cell
    sw, sv = blur(sw, sig), blur(sv, sig)
    m = sv / np.maximum(sw, 1e-9)
    thr = 0.012 * (cell / 0.4) ** 2          # the mockup's threshold was for 0.4 km cells
    cover = np.clip((sw - thr) / (2.5 * thr), 0, 1)
    rgb = colour(m)
    img = np.dstack([rgb, cover * 255]).astype(np.uint8)
    bio = io.BytesIO()
    Image.fromarray(img, "RGBA").save(bio, "PNG")
    la_s, la_n = near[0] + y0 / 111.2, near[0] + (y0 + H * cell) / 111.2
    lo_w, lo_e = near[1] + x0 / (111.2 * K), near[1] + (x0 + W * cell) / (111.2 * K)
    return {"t": t_end, "n": len(used), "b": [round(float(v), 5) for v in (la_s, lo_w, la_n, lo_e)],
            "wind": [int(round(math.hypot(wx, wy))), int(round((math.degrees(math.atan2(wx, wy)) + 360) % 360))], "agl": int(round(lim)), "hex": {"r": HEXR, "near": [round(near[0], 5), round(near[1], 5)], "k": round(K, 6), "c": hexes},
            "img": "data:image/png;base64," + base64.b64encode(bio.getvalue()).decode()}


HEXR = 1.7   # km, hexagon centre to corner (pointy top)


def hex_cells(S, net, cs, age):
    # the netto per hexagon of about 3 km, straight from the measurements: weighted mean (newer and straight flight count more),
    # how many gliders and samples measured it, and how old the newest measurement is. [q, r, netto, gliders, samples, age min]
    x, y = S[:, 1], S[:, 2]
    q = (math.sqrt(3) / 3 * x - y / 3) / HEXR
    r = (2 / 3 * y) / HEXR
    # round axial coordinates to the nearest hexagon (cube rounding)
    cx, cz = q, r
    cy = -cx - cz
    rx, ry, rz = np.round(cx), np.round(cy), np.round(cz)
    dx, dy, dz = np.abs(rx - cx), np.abs(ry - cy), np.abs(rz - cz)
    fx = (dx > dy) & (dx > dz)
    fz = ~fx & (dz >= dy)
    rx = np.where(fx, -ry - rz, rx)
    rz = np.where(fz, -rx - ry, rz)
    wt = (1 - 0.5 * age / (WIN / 60000)) * np.where(cs, 0.3, 1.0)
    cells = {}
    for k in range(len(S)):
        key = (int(rx[k]), int(rz[k]))
        c = cells.get(key)
        if c is None:
            c = cells[key] = [0.0, 0.0, set(), 0, 1e9]
        c[0] += wt[k]; c[1] += wt[k] * net[k]; c[2].add(int(S[k, 15])); c[3] += 1; c[4] = min(c[4], age[k])
    out = []
    for (hq, hr), (w, v, g, n, a) in cells.items():
        if n < 4 or w <= 0:
            continue
        out.append([hq, hr, round(float(v / w), 1), len(g), n, int(round(float(a)))])
    return out


def netto_map(c, t_end, near, ddir, skip=()):
    key = (t_end // SLOT, round(near[0], 1), round(near[1], 1))
    with LOCK:
        if key in CACHE:
            return CACHE[key]
    r = compute(c, (t_end // SLOT) * SLOT, near, ddir, skip)
    with LOCK:
        CACHE[key] = r
        while len(CACHE) > 40:
            CACHE.pop(next(iter(CACHE)))
    return r
