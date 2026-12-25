"""Meteosat (MTG FCI) cloud images for Glidar, prepared once on the server.

Every 10 minutes EUMETSAT publishes a new full-disc image. For each configured area this
module fetches the 1 km true-colour image and the 500 m visible channel, sharpens the colour
with the 500 m channel (pan-sharpening) and makes two finished pictures:

  photo  - the whole satellite picture, ground included (JPEG)
  clouds - only the clouds, white, shaded from the sun's side, with a soft ground shadow (WebP with alpha)

Glidar asks for the part it shows (/api/sat?mode=&bbox=&w=&h=[&t=]) and gets it cut and scaled.
Areas are only kept up to date while someone looked at them in the last 90 minutes.
"""
import io, math, os, re, shutil, threading, time, urllib.request
from datetime import datetime, timezone

import numpy as np
from PIL import Image, ImageFilter

WMS = "https://view.eumetsat.int/geoserver/mtg_fd/{l}/ows?service=WMS&version=1.3.0&request=GetMap&layers={l}&styles=&crs=EPSG:4326&bbox={b}&width={w}&height={h}&format=image/jpeg&time={t}"
CAPS = "https://view.eumetsat.int/geoserver/mtg_fd/rgb_truecolour/ows?service=WMS&version=1.3.0&request=GetCapabilities"
CAPS_V = "https://view.eumetsat.int/geoserver/mtg_fd/vis06_hrfi/ows?service=WMS&version=1.3.0&request=GetCapabilities"
# Areas Meteosat cannot see (East Asia, Australia, New Zealand) come from Himawari-9 (JMA) instead, through NASA's GIBS
# map service: the red visible channel (1 km) by day, the 10.4 µm infrared at night, every 10 minutes, about 40 minutes late.
# No colour there: the pictures are grey, clouds are found from brightness alone (snow on the mountains looks like cloud).
GIBS = "https://gibs.earthdata.nasa.gov/wms/epsg4326/best/wms.cgi?SERVICE=WMS&REQUEST=GetMap&VERSION=1.3.0&LAYERS={l}&STYLES=&CRS=EPSG:4326&BBOX={b}&WIDTH={w}&HEIGHT={h}&FORMAT=image/png&TIME={t}"
GIBS_CAPS = "https://gibs.earthdata.nasa.gov/wms/epsg4326/best/wms.cgi?SERVICE=WMS&REQUEST=GetCapabilities&VERSION=1.3.0"
HIM = set()          # area indices taken from Himawari
HIM_LON = 140.7      # Himawari-9 stands above this longitude
HSTATE = {"latest": None, "checked": 0, "error": None}
# The Americas come from GOES-East (GOES-19, NOAA), also through GIBS, every 10 minutes and about 40 minutes late: GeoColor
# (colour by day, infrared clouds over the dark ground at night), sharpened by day with the red visible channel (1 km).
# GeoColor comes about half an hour after the single channels and sometimes skips a time: until then the colour is made from
# the last one, as for Meteosat. The snow of the Andes and the salt flats would look like cloud: see _ground().
GOES = set()         # area indices taken from GOES-East
GOES_LON = -75.2     # GOES-East stands above this longitude
GSTATE = {"latest": None, "checked": 0, "error": None, "rgb": None, "rgb_checked": 0}
HIM_VIS, HIM_IR = "Himawari_AHI_Band3_Red_Visible_1km", "Himawari_AHI_Band13_Clean_Infrared"
GOES_RGB, GOES_VIS, GOES_IR = "GOES-East_ABI_GeoColor", "GOES-East_ABI_Band2_Red_Visible_1km", "GOES-East_ABI_Band13_Clean_Infrared"
LAG_S = 15 * 60      # when the colour product is this far behind the visible channel, make the colour ourselves
KM_PX = 0.5          # the 500 m channel's pixel size
MAX_PX = 2600        # largest side fetched from EUMETSAT
KEEP = 60            # processed images kept in memory (up to about 50 MB each): the last 4 hours of each area plus replay times
BACK_S = 4 * 3600    # while an area is in use, also prepare its images of the last 4 hours, for instant replay
ACTIVE_S = 90 * 60   # keep an area up to date while it was looked at this recently

AREAS = []           # [(name, la_s, lo_w, la_n, lo_e, W, H)]
CACHE = {}           # (area, time) -> {"photo": Image, "clouds": Image, "used": ts}
LOCKS = {}
LOCK = threading.Lock()
SEEN = {}            # area -> last request ts
STATE = {"latest": None, "rgb": None, "vis": None, "checked": 0, "error": None, "built": 0, "build_s": None}
log = print


ARCH = None          # folder with the prepared pictures of today and yesterday (main server only)
ARCH_H = 54          # hours kept on disk: all of yesterday and today
DIRS = {}            # area index -> its folder
# days whose pictures (and cut tiles) are kept past the usual two days, until the date given: good test days
KEEP_DAYS = {"20261212": "2026-12-31"}


def setup(areas, logger, light=False, data=None):
    """areas: list of 'lat,lon,radius_km'. light: a backup server, which keeps only a few images, prepares no history
    and keeps nothing on disk. data: the add-on's data folder (pictures go to data/sat)"""
    global log, KEEP, BACK_S, ARCH
    log = logger
    if light:
        KEEP, BACK_S = 4, 0
    elif data:
        # in Home Assistant's media folder (next to the heatmaps), so the pictures can be looked at; earlier versions
        # kept them in the add-on's private data folder: those move over in the background
        old = os.path.join(data, "sat")
        ARCH = "/media/glidar/sat" if os.path.isdir("/media") else old
        KEEP = 12                    # the rest is on disk
        if ARCH != old and os.path.isdir(old):
            threading.Thread(target=_move_old, args=(old, ARCH), daemon=True).start()
    for i, a in enumerate(areas):
        la, lo, km = (float(x) for x in str(a).split(","))
        if ARCH:
            DIRS[i] = os.path.join(ARCH, f"{la:.2f}_{lo:.2f}_{km:.0f}")
            os.makedirs(DIRS[i], exist_ok=True)
        dla = km / 111.2
        dlo = km / (111.2 * max(.2, math.cos(math.radians(la))))
        W = H = min(MAX_PX, int(2 * km / KM_PX))
        AREAS.append((i, la - dla, lo - dlo, la + dla, lo + dlo, W, H))
        if lo > 75 or lo < -150:          # beyond Meteosat's view (it stands above 0°)
            HIM.add(i)
            log(f"sat: area {i} ({la:g},{lo:g}) from Himawari-9 via NASA GIBS")
        elif lo < -37.5:                  # the Americas: closer to GOES-East than to Meteosat
            GOES.add(i)
            log(f"sat: area {i} ({la:g},{lo:g}) from GOES-East via NASA GIBS")


def sat_lon(i):
    """longitude the satellite used for area i stands above"""
    return HIM_LON if i in HIM else GOES_LON if i in GOES else 0


def _get(url, tries=3, timeout=120):
    err = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "glidar-ogn-tracks"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                b = r.read()
                if r.headers.get("Content-Type", "").startswith("image/"):
                    return b
                err = "not an image"
        except Exception as e:
            err = e
        time.sleep(5 * (k + 1))
    raise RuntimeError(f"EUMETSAT: {err}")


def _caps_time(url):
    req = urllib.request.Request(url, headers={"User-Agent": "glidar-ogn-tracks"})
    with urllib.request.urlopen(req, timeout=60) as r:
        m = re.search(rb'<Dimension name="time" default="([^"]+)"', r.read())
    return (norm_time(m.group(1).decode()) or m.group(1).decode()) if m else None


def _ts(t):
    return datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp()


def _iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:00.000Z")


def _gibs_latest(st, layers, what):
    """newest picture time that all these GIBS layers have, checked at most every 5 minutes (the list of all their layers
    is large)"""
    if time.time() - st["checked"] > 300:
        st["checked"] = time.time()
        try:
            # a changing parameter, so no cache along the way hands out an old list (the server stayed on a picture
            # half an hour older than what GIBS listed)
            req = urllib.request.Request(GIBS_CAPS + "&_=" + str(int(time.time() // 300)), headers={"User-Agent": "glidar-ogn-tracks", "Cache-Control": "no-cache"})
            with urllib.request.urlopen(req, timeout=90) as r:
                x = r.read()
            newest = []
            for layer in layers:
                i = x.find(b"<Name>" + layer.encode() + b"</Name>")
                m = re.search(rb'<Dimension name="time"([^>]*)>([^<]*)</Dimension>', x[i:i + 40000]) if i >= 0 else None
                if not m:
                    raise RuntimeError(f"{what} layer not found in the GIBS list")
                d = re.search(rb'default="([^"]+)"', m.group(1))
                # the default, or the end of the last listed range if that is newer
                ends = re.findall(rb'/?(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)/PT10M', m.group(2))
                cands = [norm_time(v.decode()) for v in ([d.group(1)] if d else []) + ends[-1:]]
                cands = [c for c in cands if c]
                if cands:
                    newest.append(max(cands))
            if len(newest) == len(layers):
                st["latest"] = min(newest)
            st["error"] = None
        except Exception as e:
            st["error"] = str(e)
    return st["latest"]


def latest_him():
    return _gibs_latest(HSTATE, [HIM_VIS], "Himawari")


def latest_goes():
    """newest time of the single channels; also looks (at most every 5 minutes) up to which time GeoColor really has a
    picture: GIBS lists its times before the pictures are there"""
    t = _gibs_latest(GSTATE, [GOES_VIS, GOES_IR], "GOES-East")
    if t and time.time() - GSTATE["rgb_checked"] > 300:
        GSTATE["rgb_checked"] = time.time()
        try:
            for k in range(12):
                tk = _iso(_ts(t) - k * 600)
                if GSTATE["rgb"] and _ts(tk) <= _ts(GSTATE["rgb"]):
                    break
                if _gibs(GOES_RGB, "-20,-85,0,-65", 32, 32, tk).getbbox():
                    GSTATE["rgb"] = tk
                    break
        except Exception as e:
            GSTATE["error"] = str(e)
    return t


def latest(area=None):
    """newest picture time for this area: Himawari's or GOES-East's for the areas they cover, otherwise Meteosat's"""
    if area is not None and area[0] in HIM:
        return latest_him()
    if area is not None and area[0] in GOES:
        return latest_goes()
    return latest_msg()


def latest_msg():
    """time of the newest image, checked at most every 2 minutes. Normally EUMETSAT's true colour; when that product
    falls behind (it sometimes stalls for an hour or more while the single channels keep coming), the newest time of
    the visible channel, for which build() makes the colour itself"""
    if time.time() - STATE["checked"] > 120:
        STATE["checked"] = time.time()
        try:
            rgb = _caps_time(CAPS)
            try:
                vis = _caps_time(CAPS_V)
            except Exception:
                vis = None
            if rgb:
                STATE["rgb"], STATE["vis"] = rgb, vis
                STATE["latest"] = vis if vis and _ts(vis) - _ts(rgb) >= LAG_S else rgb
                STATE["error"] = None
        except Exception as e:
            STATE["error"] = str(e)
    return STATE["latest"]


def no_colour(t, area):
    """True when EUMETSAT (or for the Americas GIBS) has no colour picture for time t yet"""
    if area[0] in GOES:
        return bool(GSTATE["rgb"]) and _ts(t) > _ts(GSTATE["rgb"])
    if area[0] in HIM:
        return False
    return bool(STATE["rgb"]) and _ts(t) > _ts(STATE["rgb"])


def _fblur(a, r):
    """quick blur of a float array: average over r-pixel blocks, then smooth back up"""
    H, W = a.shape
    s = max(1, int(r))
    im = Image.fromarray(a.astype(np.float32), "F")
    return np.asarray(im.resize((max(1, W // s), max(1, H // s)), Image.BOX).resize((W, H), Image.BILINEAR), dtype=np.float32)


def fake_rgb(tc, vis):
    """a colour picture for a time with no true colour yet: brightness from the fresh visible channel, the ground's
    colour from the last true colour picture. Its clouds and any new clouds come out white."""
    T = np.asarray(tc, dtype=np.float32)
    V = np.asarray(vis, dtype=np.float32)
    lum = T.mean(2) + 1
    mx, mn = T.max(2), T.min(2)
    S = (mx - mn) / np.maximum(mx, 1)
    del mx, mn
    w = 1 - np.clip((lum / 255 - .45) / .2, 0, 1) * np.clip(1 - (S - .1) / .2, 0, 1)   # 0 where the old picture had cloud
    del S
    bw = _fblur(w, 6)
    ch = np.stack([_fblur(T[..., k] / lum * w, 6) for k in range(3)], 2) / np.maximum(bw, 1e-3)[..., None]
    ch = np.where(bw[..., None] > .05, 1 + (ch - 1) * .85, 1)
    g = (w > .9) & (V > 5)
    k = float(np.median(lum[g]) / max(1.0, float(np.median(V[g])))) if g.any() else 1.0
    Vs = V * k
    ground = _fblur(lum * w, 6) / np.maximum(bw, 1e-3)
    del T, lum, w
    n = np.maximum(np.clip((Vs / np.maximum(ground, 1) - 1.2) / .3, 0, 1) * np.clip((Vs / 255 - .3) / .2, 0, 1),
                   np.clip((Vs / 255 - .6) / .2, 0, 1))                                   # brighter than the ground was: cloud
    C = ch * (1 - n[..., None]) + n[..., None]
    return Image.fromarray(np.clip(Vs[..., None] * C, 0, 255).astype(np.uint8), "RGB")


def _move_old(old, new):
    import shutil
    n = 0
    for root, _, files in os.walk(old):
        dst = os.path.join(new, os.path.relpath(root, old))
        try:
            os.makedirs(dst, exist_ok=True)
        except Exception:
            continue
        for f in files:
            try:
                if not os.path.exists(os.path.join(dst, f)):
                    shutil.move(os.path.join(root, f), os.path.join(dst, f))
                    n += 1
                else:
                    os.remove(os.path.join(root, f))
            except Exception:
                pass
    shutil.rmtree(old, ignore_errors=True)
    log(f"sat: moved {n} stored pictures to {new}")


def norm_time(t):
    """'2026-12-10T12:00:00.000Z' style, on the 10-minute grid"""
    try:
        d = datetime.fromisoformat(str(t).replace("Z", "+00:00"))
    except Exception:
        return None
    d = d.astimezone(timezone.utc).replace(second=0, microsecond=0)
    d = d.replace(minute=d.minute - d.minute % 10)
    return d.strftime("%Y-%m-%dT%H:%M:00.000Z")


def area_for(la, lo):
    best = None
    for a in AREAS:
        if a[1] <= la <= a[3] and a[2] <= lo <= a[4]:
            d = (la - (a[1] + a[3]) / 2) ** 2 + (lo - (a[2] + a[4]) / 2) ** 2
            if best is None or d < best[0]:
                best = (d, a)
    return best[1] if best else None


def _sun(t, la, lo, px_per_km, h_km=2.0):
    d = datetime.fromisoformat(t.replace("Z", "+00:00"))
    doy = d.timetuple().tm_yday
    dec = math.radians(-23.44 * math.cos(2 * math.pi / 365 * (doy + 10)))
    ha = math.radians(((d.hour + d.minute / 60 + lo / 15) - 12) * 15)
    phi = math.radians(la)
    el = math.asin(math.sin(phi) * math.sin(dec) + math.cos(phi) * math.cos(dec) * math.cos(ha))
    az = math.atan2(-math.sin(ha), math.tan(dec) * math.cos(phi) - math.sin(phi) * math.cos(ha))
    if el < .05:
        return None
    return math.sin(az), -math.cos(az), min(15, h_km / math.tan(el)) * px_per_km, math.degrees(el)


# Typical cloud heights for the shadow and the position correction: tops (above sea level) for where the satellite
# sees them, the body above the ground for where the shadow falls. Southern Africa in summer: cumulus base 3-4 km above
# the ground (ground about 1.3 km), tops 5-6 km; western Europe: base about 1.2 km, tops about 2.5 km.
def _heights(la):
    return (5.5, 3.0) if la < 0 else (2.5, 1.3)


def _parallax(la, lo, top_km, px_per_km):
    """lo: longitude east of the point below the satellite (Meteosat stands above 0°, Himawari above
    140.7° E, GOES-East above 75.2° W).
    Meteosat (above 0 N, 0 E) looks at the area at an angle, so a cloud appears pushed away from the point below the
    satellite by height x tan(viewing angle). Returns the pixel shift (dx east, dy south) that puts clouds back."""
    p, l = math.radians(la), math.radians(lo)
    c = math.acos(max(-1, min(1, math.cos(p) * math.cos(l))))
    if c < 1e-4:
        return 0, 0
    tz = math.sin(c) / max(1e-3, math.cos(c) - 6378 / 42164)      # tan of the viewing angle from the ground
    az = math.atan2(math.sin(l) * math.cos(p), math.sin(p))       # direction from below the satellite to the area
    d = top_km * tz * px_per_km
    return -round(math.sin(az) * d), round(math.cos(az) * d)


def _shift0(a, dx, dy):
    """a moved by (dx, dy) pixels, empty (0) where nothing comes in"""
    o = np.zeros_like(a)
    H, W = a.shape[:2]
    ys0, ys1, xs0, xs1 = max(0, dy), min(H, H + dy), max(0, dx), min(W, W + dx)
    if ys1 > ys0 and xs1 > xs0:
        o[ys0:ys1, xs0:xs1] = a[ys0 - dy:ys1 - dy, xs0 - dx:xs1 - dx]
    return o


def _blur(a, r):
    """gaussian blur of a 2-D uint8/float array via Pillow"""
    im = Image.fromarray(np.clip(a, 0, 255).astype(np.uint8))
    return np.asarray(im.filter(ImageFilter.GaussianBlur(r)), dtype=np.float32)


def _shift(a, dx, dy):
    """a moved by (dx, dy) pixels, edges repeated"""
    H, W = a.shape
    ys = np.clip(np.arange(H) - dy, 0, H - 1)
    xs = np.clip(np.arange(W) - dx, 0, W - 1)
    return a[ys][:, xs]


def build_night(area, t, b, t0):
    """after dark the visible channels are empty (EUMETSAT's true colour is plain white): the whole picture comes from
    the GeoColour product (infrared clouds over the night ground), the clouds alone from the 10.5 µm infrared channel"""
    i, la0, lo0, la1, lo1, W, H = area
    if i in GOES:
        # GOES-East at night: GeoColor for the whole picture, the infrared channel for the clouds
        irg = _gibs_ir(GOES_IR, b, W, H, t)
        photo, fake = _goes_rgb(b, W, H, t)[0] or Image.merge("RGB", (irg, irg, irg)), no_colour(t, area)
        ir = np.asarray(irg, dtype=np.float32)
    elif i in HIM:
        # Himawari at night: the infrared channel only (GIBS draws it grey, colder = brighter, like EUMETSAT's)
        irg = _gibs_ir(HIM_IR, b, W, H, t)
        photo, fake = Image.merge("RGB", (irg, irg, irg)), False
        ir = np.asarray(irg, dtype=np.float32)
    else:
        fake = no_colour(t, area)       # GeoColour comes with the true colour: when that is late, the last one for the ground
        photo = Image.open(io.BytesIO(_get(WMS.format(l="rgb_geocolour", b=b, w=W, h=H, t=STATE["rgb"] if fake else t)))).convert("RGB")
        ir = np.asarray(Image.open(io.BytesIO(_get(WMS.format(l="ir105_hrfi", b=b, w=W, h=H, t=t)))).convert("L"), dtype=np.float32)
    px_km = H / ((la1 - la0) * 111.2)
    # colder (brighter) than the ground around it and bright enough: cloud
    det = ir - _blur(ir, max(6.0, 25 * px_km) / 2)
    gr = _ground(area, t) if i in GOES else None
    if gr:
        # colder than this place normally is at this hour: cloud (the high Andes are always colder than the plains)
        d = ir - np.asarray(gr[1], dtype=np.float32)
        a = np.clip((d - 14) / 35, 0, 1)
        A = a * a * (3 - 2 * a)
        return _night_out(area, t, t0, photo, A, np.clip(200 + d * .5, 200, 252), px_km, fake)
    if i in HIM or i in GOES:
        # GIBS draws the infrared on its own grey scale: take the warm ground and sea (the darker third of the picture) as
        # the base, and what is clearly colder than that as cloud
        base = float(np.percentile(ir[::4, ::4], 35))
        a = np.clip((ir - base - 18) / 45, 0, 1)
        a = np.maximum(a * np.clip((det + 10) / 25, 0, 1), np.clip((det - 12) / 30, 0, 1) * np.clip((ir - base - 8) / 30, 0, 1))
        A = a * a * (3 - 2 * a)
        v = np.clip(200 + (ir - base) * .5, 200, 252)
        return _night_out(area, t, t0, photo, A, v, px_km, fake)
    a = np.clip((ir - 95) / 70, 0, 1)
    a = np.maximum(a * np.clip((det + 10) / 25, 0, 1), np.clip((det - 12) / 30, 0, 1) * np.clip((ir - 80) / 40, 0, 1))
    # cold winter nights (Europe): the whole infrared picture is dark and the fixed thresholds see nothing; the GeoColour
    # picture still shows the clouds as bluish white over the dark ground (city lights are yellow, so they are left out)
    g = np.asarray(photo, dtype=np.float32)
    a3 = np.clip((g[..., 2] - 70) / 60, 0, 1) * np.clip((g[..., 2] - g[..., 0] + 10) / 25, 0, 1)
    a3 = np.clip((_blur(a3 * 255, 1.2) / 255 - .25) / .5, 0, 1)
    a = np.maximum(a, a3)
    del g, a3
    A = a * a * (3 - 2 * a)
    v = np.clip(200 + ir * .22, 200, 252)
    return _night_out(area, t, t0, photo, A, v, px_km, fake)


def _night_out(area, t, t0, photo, A, v, px_km, fake):
    i, la0, lo0, la1, lo1, W, H = area
    out = np.empty((H, W, 4), dtype=np.uint8)
    out[..., 0] = (v * .975).astype(np.uint8)
    out[..., 1] = (v * .985).astype(np.uint8)
    out[..., 2] = np.minimum(255, v + 3).astype(np.uint8)
    out[..., 3] = (A * 240).astype(np.uint8)
    dx, dy = _parallax((la0 + la1) / 2, (lo0 + lo1) / 2 - sat_lon(i), _heights((la0 + la1) / 2)[0], px_km)
    if dx or dy:
        out = _shift0(out, dx, dy)
    STATE["build_s"] = round(time.time() - t0, 1)
    STATE["built"] += 1
    log(f"sat: area {i} {t} (night) ready in {STATE['build_s']} s ({W}x{H})")
    return {"photo": photo, "clouds": Image.fromarray(out, "RGBA"), "used": time.time(), "night": True, "fake": fake}


def _gibs(layer, b, W, H, t, mode="L"):
    """a picture from NASA GIBS as greyscale, or in colour with mode RGB (no data = black). GIBS gives at most 8000 pixels a side"""
    tt = norm_time(t)[:16] + ":00Z"
    im = Image.open(io.BytesIO(_get(GIBS.format(l=layer, b=b, w=W, h=H, t=tt)))).convert("RGBA")
    g = Image.new("RGBA", im.size, (0, 0, 0, 255))
    g.alpha_composite(im)
    return g.convert(mode)


def _gibs_ir(layer, b, W, H, t):
    """an infrared picture from GIBS as greyscale, colder = brighter. GIBS draws the coldest cloud tops in colours (cyan,
    blue, green...), which as grey would be dark holes in the clouds: those become white"""
    c = np.asarray(_gibs(layer, b, W, H, t, "RGB")).astype(np.int16)
    g = c.mean(2)
    g[(c.max(2) - c.min(2)) > 24] = 255
    return Image.fromarray(g.astype(np.uint8), "L")


def _goes_rgb(b, W, H, t):
    """GeoColor of time t, or of the last time before it that has one (up to 2 hours); (picture or None, its time)"""
    for k in range(13):
        tk = _iso(_ts(t) - k * 600)
        # earlier times: look at a small one first
        if k and not _gibs(GOES_RGB, b, 48, 48, tk).getbbox():
            continue
        im = _gibs(GOES_RGB, b, W, H, tk, "RGB")
        if im.getbbox():
            return im, tk
    return None, None


GROUND = {}          # (area, hour) -> (visible, infrared) of the bare ground; the last few only
GROUND_LOCK = threading.Lock()


def _ground(area, t):
    """What the area looks like without clouds at this hour: for every pixel the second darkest visible and the second
    warmest infrared value of the last 8 days. Snow and salt flats are bright in both every day, clouds move on.
    None when fewer than 4 days could be had."""
    i, la0, lo0, la1, lo1, W, H = area
    h = round(_ts(t) / 3600) * 3600
    with GROUND_LOCK:
        if (i, h) in GROUND:
            return GROUND[(i, h)]
        b = f"{la0:.4f},{lo0:.4f},{la1:.4f},{lo1:.4f}"
        V, I = [], []
        for k in range(1, 9):
            tk = _iso(h - k * 86400)
            try:
                ir = _gibs_ir(GOES_IR, b, W, H, tk)
                if not ir.getbbox():
                    continue
                v = _gibs(GOES_VIS, b, W, H, tk)
            except Exception as e:
                log("sat: ground picture", tk, e)
                continue
            I.append(np.asarray(ir))
            V.append(np.asarray(v))
        r = (np.partition(np.stack(V), 1, axis=0)[1], np.partition(np.stack(I), 1, axis=0)[1]) if len(V) >= 4 else None
        if r:                                  # too few days: try again with the next picture
            GROUND[(i, h)] = r
            while len(GROUND) > 3:
                GROUND.pop(next(iter(GROUND)))
        return r


def build(area, t):
    i, la0, lo0, la1, lo1, W, H = area
    t0 = time.time()
    b = f"{la0:.4f},{lo0:.4f},{la1:.4f},{lo1:.4f}"
    him = i in HIM
    if not _sun(t, (la0 + la1) / 2, (lo0 + lo1) / 2, 1):
        return build_night(area, t, b, t0)
    if him:
        # one grey visible channel: it is both the colour and the sharp channel
        hd = _gibs(HIM_VIS, b, W, H, t)
        rgb, fake = Image.merge("RGB", (hd, hd, hd)), False
    elif i in GOES:
        hd, fake = _gibs(GOES_VIS, b, W, H, t), no_colour(t, area)
        rgb, tc = _goes_rgb(b, W, H, t)
        if not hd.getbbox() and rgb and tc == t:       # the visible channel is missing: make do with GeoColor
            hd = rgb.convert("L")
        elif not rgb:
            rgb = Image.merge("RGB", (hd, hd, hd))
        elif tc != t:
            # GeoColor has much more contrast than the plain channel: bring that to the same brightness scale first
            q = np.linspace(0, 100, 41)
            hv = np.maximum.accumulate(np.percentile(np.asarray(hd)[::4, ::4], q) + np.arange(41) * 1e-3)
            lut = np.interp(np.arange(256), hv, np.percentile(np.asarray(rgb, dtype=np.float32)[::4, ::4].mean(2), q))
            rgb = fake_rgb(rgb, Image.fromarray(lut[np.asarray(hd)].astype(np.uint8), "L"))
    else:
        fake = no_colour(t, area)
        rgb = Image.open(io.BytesIO(_get(WMS.format(l="rgb_truecolour", b=b, w=W, h=H, t=STATE["rgb"] if fake else t)))).convert("RGB")
        hd = Image.open(io.BytesIO(_get(WMS.format(l="vis06_hrfi", b=b, w=W, h=H, t=t)))).convert("L")
        if fake:
            rgb = fake_rgb(rgb, hd)
    px_km = H / ((la1 - la0) * 111.2)        # pixels per km
    # 1) pan-sharpen: smooth colour times (sharp / smooth sharp)
    r = max(1.0, 1.6 * px_km) / 2
    C = np.asarray(rgb.filter(ImageFilter.GaussianBlur(r)), dtype=np.float32)
    Hs = np.asarray(hd, dtype=np.float32)
    HB = np.asarray(hd.filter(ImageFilter.GaussianBlur(r)), dtype=np.float32)
    P = np.clip(C * ((Hs + 3) / (HB + 3))[..., None], 0, 255)
    del C, HB
    # low sun darkens everything: brighten so the brightest 1 % reaches cloud white
    p99 = float(np.percentile(P[::4, ::4].mean(2), 99))
    gp = min(2.5, max(1.0, .92 * 255 / max(1.0, p99)))
    photo = Image.fromarray(np.clip(P * gp, 0, 255).astype(np.uint8), "RGB")
    # 2) clouds only
    g = min(2.5, max(1.0, .8 * 255 / max(1.0, p99)))
    Q = np.minimum(255, P * g)
    del P
    mx, mn = Q.max(2), Q.min(2)
    L = Q.sum(2) / 765
    S = np.where(mx > 0, (mx - mn) / np.maximum(mx, 1), 0)
    del Q, mn
    a = np.clip((L - .33) / .2, 0, 1) * np.clip(1 - (S - .18) / .3, 0, 1)
    # small cumulus: brighter than the ground around them (about 5 km), even where the ground is bright
    det = Hs - _blur(Hs, max(3.0, 5 * px_km) / 2)
    a2 = np.clip((det - 8) / 22, 0, 1) * np.clip((L - .25) / .15, 0, 1)
    a = np.where((det > 8) & (S < .4), np.maximum(a, a2), a)
    gr = _ground(area, t) if i in GOES else None
    if gr:
        # only what is brighter, or bright and colder, than this place without clouds: leaves out snow and salt flats
        gv = np.asarray(gr[0], dtype=np.float32)
        k = min(1.6, max(.6, float(np.percentile(Hs[::4, ::4] / np.maximum(gv[::4, ::4], 8), 30))))    # the sun a little higher or lower
        ir = np.asarray(_gibs_ir(GOES_IR, b, W, H, t), dtype=np.float32)
        a = a * np.maximum(np.clip((Hs - gv * k - 8) / 18, 0, 1), np.clip((ir - gr[1] - 14) / 20, 0, 1))
        del gv, ir
    del det, a2, S, L, Hs
    A = a * a * (3 - 2 * a)
    del a
    cla, clo = (la0 + la1) / 2, (lo0 + lo1) / 2
    top, body = _heights(cla)
    dx, dy = _parallax(cla, clo - sat_lon(i), top, px_km)
    if dx or dy:
        A, mx = _shift0(A, dx, dy), _shift0(mx, dx, dy)
    sun = _sun(t, cla, clo, px_km, body)
    sx, sy = (sun[0], sun[1]) if sun else (-.6, -.6)
    o = 2
    sl = A - _shift(A, -round(sx * o), -round(sy * o))      # >0: this side faces away from the sun
    v = 255 - (255 - np.minimum(255, mx * 1.08 * 1.06)) * .42 - 30 * np.maximum(0, sl) + 15 * np.maximum(0, -sl)
    v = np.clip(v, 150, 255)
    del sl, mx
    out = np.empty((H, W, 4), dtype=np.float32)
    out[..., 0] = v * .988
    out[..., 1] = v * .994
    out[..., 2] = np.minimum(255, v + 3)
    ca = A * (252 / 255)
    del v
    # 3) soft ground shadow away from the sun
    if sun:
        # around midday the real shadow (about 1 km) hides under its own cumulus: show it at least 1.5 km away and up to
        # twice as far (at most 3 km), a little darker. Long morning and evening shadows keep their real length.
        real = sun[2] / px_km
        sd = min(W * .02, max(real, min(3.0, max(1.5, 2 * real))) * px_km)
        dark = .62 - .18 * min(1.0, max(0.0, (real - 2) / 4))
        # with the sun low (under 12°) shadows get fainter, gone at 3°: their length is a guess by then (cloud heights),
        # the picture itself turns dark, and the night picture that follows has none
        dark *= min(1.0, max(0.0, (sun[3] - 3) / 9))
        # small clouds are only a pixel or two: after blurring their shadow would be too faint to see, so lift it
        sh = _shift(np.minimum(1, _blur(A * 255, max(1.5, 1.2 * px_km)) / 255 * 1.3), -round(sx * sd), -round(sy * sd)) * dark
        oa = ca + sh * (1 - ca)
        for k in range(3):
            out[..., k] = np.where(oa > 0, out[..., k] * ca / np.maximum(oa, 1e-6), 0)
        ca = oa
    out[..., 3] = ca * 255
    clouds = Image.fromarray(np.clip(out, 0, 255).astype(np.uint8), "RGBA")
    STATE["build_s"] = round(time.time() - t0, 1)
    STATE["built"] += 1
    log(f"sat: area {i} {t} ready in {STATE['build_s']} s ({W}x{H})" + (" (own colour: the satellite's is late)" if fake else ""))
    return {"photo": photo, "clouds": clouds, "used": time.time(), "fake": fake}


READY = {}          # area -> newest picture time that is ready (in memory or on disk)
KICK = set()


def ready_or_kick(area, t):
    """The time pages should use now: t when its picture is ready, otherwise the newest ready one while t is made in the
    background (making one takes 20-40 s; pages would otherwise wait for it with an empty or old layer)"""
    if (area[0], t) in CACHE or on_disk(area, t):
        READY[area[0]] = max(READY.get(area[0], ""), t)
        return t
    with LOCK:
        go = (area[0], t) not in KICK
        KICK.add((area[0], t))
    if go:
        def run():
            try:
                get(area, t)
            except Exception as e:
                log("sat: background picture", t, e)
            finally:
                with LOCK:
                    KICK.discard((area[0], t))
        threading.Thread(target=run, daemon=True).start()
    return READY.get(area[0]) or t


def get(area, t):
    key = (area[0], t)
    with LOCK:
        hit = CACHE.get(key)
        if hit and hit.get("fake") and not no_colour(t, area):
            del CACHE[key]                     # EUMETSAT's colour has arrived: make it again
            hit = None
        if hit:
            hit["used"] = time.time()
            return hit
        lk = LOCKS.setdefault(key, threading.Lock())
    with lk:                                   # one build per image, others wait for it
        with LOCK:
            hit = CACHE.get(key)
        if hit:
            return hit
        e = disk_load(area, t)
        if not e:
            e = build(area, t)
            disk_save(area, t, e)
        with LOCK:
            CACHE[key] = e
            LOCKS.pop(key, None)
            if t > READY.get(area[0], ""):
                READY[area[0]] = t
            while len(CACHE) > KEEP:
                old = min(CACHE, key=lambda k: CACHE[k]["used"])
                del CACHE[old]
        return e


def _fn(area, t):
    d = DIRS.get(area[0])
    return os.path.join(d, re.sub(r"[^0-9]", "", t)[:12]) if d else None


def disk_save(area, t, e):
    """keep a finished picture pair on disk for replay (only times within the kept window)"""
    f = _fn(area, t)
    if not f:
        return
    try:
        tt = datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp()
        if time.time() - tt > ARCH_H * 3600 and re.sub(r"[^0-9]", "", t)[:8] not in KEEP_DAYS:
            return
        e["photo"].save(f + ".p.tmp", "JPEG", quality=88)
        e["clouds"].save(f + ".c.tmp", "WEBP", quality=82, alpha_quality=85, method=2)
        os.replace(f + ".p.tmp", f + ".p.jpg")
        os.replace(f + ".c.tmp", f + ".c.webp")
        shutil.rmtree(f + ".t", ignore_errors=True)          # tiles cut from an earlier version of this picture
        if e.get("night"):
            open(f + ".n", "w").close()
        if area[0] in HIM or area[0] in GOES:
            open(f + ".h", "w").close()      # made from Himawari or GOES-East (older versions saved empty Meteosat pictures here)
        if e.get("fake"):
            open(f + ".f", "w").close()
        elif os.path.exists(f + ".f"):
            os.remove(f + ".f")
    except Exception as x:
        log("sat: could not save", t, x)


def disk_load(area, t):
    f = _fn(area, t)
    if not f or not (os.path.exists(f + ".p.jpg") and os.path.exists(f + ".c.webp")):
        return None
    if (area[0] in HIM or area[0] in GOES) and not os.path.exists(f + ".h"):
        return None                            # an empty picture from before Himawari or GOES-East support: make it again
    if os.path.exists(f + ".f") and not no_colour(t, area):
        return None                            # made without EUMETSAT's colour, which is there now
    try:
        p = Image.open(f + ".p.jpg")
        p.load()
        c = Image.open(f + ".c.webp")
        c.load()
        return {"photo": p.convert("RGB"), "clouds": c.convert("RGBA"), "used": time.time(), "night": os.path.exists(f + ".n")}
    except Exception as x:
        log("sat: could not read", t, x)
        return None


def tile_file(area, t, name):
    """where a cut tile of an archived picture is kept (a folder next to the picture), or None"""
    f = _fn(area, t)
    return f and os.path.join(f + ".t", name + ".webp")


def tile_disk_get(area, t, name):
    """a tile cut before from this archived picture: replays then need neither the picture nor any cutting"""
    fn = tile_file(area, t, name)
    if not fn or not on_disk(area, t):
        return None
    try:
        with open(fn, "rb") as fh:
            return fh.read()
    except OSError:
        return None


def tile_disk_put(area, t, name, b):
    fn = tile_file(area, t, name)
    if not fn or not on_disk(area, t):
        return
    try:
        os.makedirs(os.path.dirname(fn), exist_ok=True)
        with open(fn + ".tmp", "wb") as fh:
            fh.write(b)
        os.replace(fn + ".tmp", fn)
    except OSError:
        pass


def on_disk(area, t):
    f = _fn(area, t)
    return (bool(f) and os.path.exists(f + ".c.webp") and not (os.path.exists(f + ".f") and not no_colour(t, area))
            and ((area[0] not in HIM and area[0] not in GOES) or os.path.exists(f + ".h")))


def disk_tidy():
    cut = time.time() - ARCH_H * 3600
    for d in DIRS.values():
        for n in os.listdir(d):
            try:
                tt = datetime.strptime(n[:12], "%Y%m%d%H%M").replace(tzinfo=timezone.utc).timestamp()
                if n[:8] in KEEP_DAYS and time.strftime("%Y-%m-%d", time.gmtime()) <= KEEP_DAYS[n[:8]]:
                    continue
                if tt < cut:
                    pth = os.path.join(d, n)
                    shutil.rmtree(pth) if os.path.isdir(pth) else os.remove(pth)
            except Exception:
                pass


def _elev(ts, la, lo):
    """sun elevation in degrees at unix time ts"""
    d = datetime.fromtimestamp(ts, timezone.utc)
    doy = d.timetuple().tm_yday
    dec = math.radians(-23.44 * math.cos(2 * math.pi / 365 * (doy + 10)))
    ha = math.radians(((d.hour + d.minute / 60 + lo / 15) - 12) * 15)
    phi = math.radians(la)
    return math.degrees(math.asin(math.sin(phi) * math.sin(dec) + math.cos(phi) * math.cos(dec) * math.cos(ha)))


def wanted(area, latest_t):
    """all 10-minute times of yesterday and today (local day of the area) with the sun above -6°, newest first"""
    i, la0, lo0, la1, lo1, W, H = area
    la, lo = (la0 + la1) / 2, (lo0 + lo1) / 2
    t1 = datetime.fromisoformat(latest_t.replace("Z", "+00:00")).timestamp()
    off = round(lo / 15) * 3600                                   # rough local time of the area
    day0 = (t1 + off) // 86400 * 86400 - off - 86400              # local midnight at the start of yesterday
    out, t = [], t1
    while t >= day0:
        if _elev(t, la, lo) > -6:
            out.append(datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:00.000Z"))
        t -= 600
    return out


def smooth_up(p, f):
    """Zoomed in, the satellite's pixels (about 1 km) show as blocks. Enlarge smoothly, then make the cloud edges a
    little crisper again, so clouds get round soft outlines instead of steps. Shadows (dark) keep their soft edges."""
    p = p.filter(ImageFilter.GaussianBlur(.6))
    up = np.asarray(p.resize((max(1, round(p.size[0] * f)), max(1, round(p.size[1] * f))), Image.BICUBIC).convert("RGBA"),
                    dtype=np.float32).copy()
    al = up[..., 3] / 255
    w = np.clip((up[..., :3].mean(2) / 255 - .55) / .2, 0, 1)        # 1: bright cloud, 0: dark shadow
    cv = np.clip((al - .45) * min(8, 1 + 1.25 * f) + .45, 0, 1)             # crisp cloud edges; shadows stay as they are
    up[..., 3] = np.clip(al + (cv - al) * np.where(cv > al, w, w ** 4), 0, 1) * 255   # thin only where clearly cloud: no light rim
    return Image.fromarray(np.clip(up, 0, 255).astype(np.uint8), "RGBA")


def area_box(la_s, lo_w, la_n, lo_e):
    """the area overlapping this box the most"""
    best = None
    for a in AREAS:
        ov = max(0, min(la_n, a[3]) - max(la_s, a[1])) * max(0, min(lo_e, a[4]) - max(lo_w, a[2]))
        if ov > 0 and (best is None or ov > best[0]):
            best = (ov, a)
    return best[1] if best else None


TILE_PX = 512
TCACHE = {}          # (area, t, mode, z, x, y) -> bytes
TLOCK = threading.Lock()


def tile(area, e, t, mode, z, x, y):
    """A square tile of a fixed grid in degrees (16° / 2^z a side, counted from 180° W and 90° N), TILE_PX pixels:
    tiles can be fetched side by side and in parallel, and cached by the browser and Cloudflare for good"""
    key = (area[0], t, mode, z, x, y)
    with TLOCK:
        b = TCACHE.get(key)
    if b:
        return b
    # made with a margin of 24 pixels all round and then cut: the smoothing then sees the neighbouring tiles' clouds,
    # so tiles join without visible edges
    M = 24
    D = 16.0 / (1 << z)
    pd = D * M / TILE_PX
    lo_w, la_n = x * D - 180 - pd, 90 - y * D + pd
    S = TILE_PX + 2 * M
    lo_e, la_s = lo_w + D + 2 * pd, la_n - D - 2 * pd
    Dx = D + 2 * pd
    i, A0, O0, A1, O1, W, H = area
    s_, n_, w_, e_ = max(la_s, A0), min(la_n, A1), max(lo_w, O0), min(lo_e, O1)
    big = Image.new("RGBA", (S, S), (0, 0, 0, 0))
    if n_ > s_ and e_ > w_:
        px = lambda lo: (lo - lo_w) / Dx * S
        py = lambda la: (la_n - la) / Dx * S
        X0, X1, Y0, Y1 = round(px(w_)), round(px(e_)), round(py(n_)), round(py(s_))
        if X1 > X0 and Y1 > Y0:
            part = crop_img(area, e, mode, s_, w_, n_, e_, X1 - X0, Y1 - Y0, exact=True)
            if part is not None:
                big.paste(part.convert("RGBA"), (X0, Y0))
    out = big.crop((M, M, M + TILE_PX, M + TILE_PX))
    buf = io.BytesIO()
    out.save(buf, "WEBP", quality=72 if mode == "clouds" else 80, alpha_quality=100, method=3)
    b = buf.getvalue()
    with TLOCK:
        TCACHE[key] = b
        while len(TCACHE) > 800:
            TCACHE.pop(next(iter(TCACHE)))
    return b


def merc_box(z, x, y):
    """lat/lon box of a web map (Mercator) tile: (la_s, lo_w, la_n, lo_e)"""
    n = 1 << z
    lat = lambda yy: math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * yy / n))))
    return lat(y + 1), x / n * 360 - 180, lat(y), (x + 1) / n * 360 - 180


def tile_merc(area, e, t, mode, z, x, y):
    """the same picture as a standard web map tile (Mercator, z/x/y, TILE_PX pixels), for map engines like MapLibre:
    cut in degrees with a margin, then each row moved to where Mercator puts it"""
    key = (area[0], t, mode, "m", z, x, y)
    with TLOCK:
        b = TCACHE.get(key)
    if b:
        return b
    M, S, n = 24, TILE_PX, 1 << z
    lat = lambda py: math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * (y + py / S) / n))))
    lon = lambda px: (x + px / S) / n * 360 - 180
    la_n, la_s, lo_w, lo_e = lat(-M), lat(S + M), lon(-M), lon(S + M)
    W = H = S + 2 * M
    i, A0, O0, A1, O1, _, _ = area
    s_, n_, w_, e_ = max(la_s, A0), min(la_n, A1), max(lo_w, O0), min(lo_e, O1)
    big = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    if n_ > s_ and e_ > w_:
        X0, X1 = round((w_ - lo_w) / (lo_e - lo_w) * W), round((e_ - lo_w) / (lo_e - lo_w) * W)
        Y0, Y1 = round((la_n - n_) / (la_n - la_s) * H), round((la_n - s_) / (la_n - la_s) * H)
        if X1 > X0 and Y1 > Y0:
            part = crop_img(area, e, mode, s_, w_, n_, e_, X1 - X0, Y1 - Y0, exact=True)
            if part is not None:
                big.paste(part.convert("RGBA"), (X0, Y0))
    if z >= 7:
        # within a tile this small, Mercator and degrees differ by under a pixel: no need to move the rows (it is half the work)
        out = big.crop((M, M, M + S, M + S))
        buf = io.BytesIO()
        out.save(buf, "WEBP", quality=72 if mode == "clouds" else 80, alpha_quality=100, method=2)
        b = buf.getvalue()
        with TLOCK:
            TCACHE[key] = b
            while len(TCACHE) > 800:
                TCACHE.pop(next(iter(TCACHE)))
        return b
    a = np.asarray(big, dtype=np.float32)
    # output row r (Mercator) shows latitude lat(r - M + .5): find that row in the picture cut in degrees
    rows = np.array([(la_n - lat(r - M + .5)) / (la_n - la_s) * H - .5 for r in range(M, M + S)])
    r0 = np.clip(np.floor(rows).astype(int), 0, H - 1)
    r1 = np.clip(r0 + 1, 0, H - 1)
    f = np.clip(rows - np.floor(rows), 0, 1)[:, None, None]
    o = a[r0, M:M + S] * (1 - f) + a[r1, M:M + S] * f
    out = Image.fromarray(np.clip(o + .5, 0, 255).astype(np.uint8), "RGBA")
    buf = io.BytesIO()
    out.save(buf, "WEBP", quality=72 if mode == "clouds" else 80, alpha_quality=100, method=3)
    b = buf.getvalue()
    with TLOCK:
        TCACHE[key] = b
        while len(TCACHE) > 800:
            TCACHE.pop(next(iter(TCACHE)))
    return b


def crop_img(area, e, mode, la_s, lo_w, la_n, lo_e, w, h, exact=False):
    """the asked part as a picture of w x h pixels (exact) or at most the source's pixels (smoothly enlarged clouds)"""
    i, A0, O0, A1, O1, W, H = area
    x0 = (lo_w - O0) / (O1 - O0) * W
    x1 = (lo_e - O0) / (O1 - O0) * W
    y0 = (A1 - la_n) / (A1 - A0) * H
    y1 = (A1 - la_s) / (A1 - A0) * H
    sw, sh = max(1, int(round(x1 - x0))), max(1, int(round(y1 - y0)))
    im = e["clouds" if mode == "clouds" else "photo"]
    f = min(40.0 if exact else 4.0, w / sw)          # tiles: enlarged as far as needed when zoomed far in
    if mode == "clouds":
        if f >= 1.3:
            p = smooth_up(im.convert("RGBa").resize((sw, sh), Image.BILINEAR, box=(x0, y0, x1, y1)), f)
            return p.resize((w, h), Image.BILINEAR) if exact else p
        return im.convert("RGBa").resize((w, h), Image.BILINEAR, box=(x0, y0, x1, y1)).convert("RGBA")
    return im.resize((w, h), Image.BICUBIC if f >= 1.3 else Image.BILINEAR, box=(x0, y0, x1, y1))


def crop(area, e, mode, la_s, lo_w, la_n, lo_e, w, h):
    """the asked part, cut to the area; returns (bytes, ctype, (la_s, lo_w, la_n, lo_e))"""
    i, A0, O0, A1, O1, W, H = area
    la_s, la_n = max(la_s, A0), min(la_n, A1)
    lo_w, lo_e = max(lo_w, O0), min(lo_e, O1)
    if la_n <= la_s or lo_e <= lo_w:
        return None
    x0 = (lo_w - O0) / (O1 - O0) * W
    x1 = (lo_e - O0) / (O1 - O0) * W
    y0 = (A1 - la_n) / (A1 - A0) * H
    y1 = (A1 - la_s) / (A1 - A0) * H
    # never more pixels than the source has
    sw, sh = max(1, int(round(x1 - x0))), max(1, int(round(y1 - y0)))
    want = min(w, 2048)
    w = max(16, min(w, 2048, sw))
    h = max(16, min(h, 2048, sh))
    im = e["clouds" if mode == "clouds" else "photo"]
    buf = io.BytesIO()
    f = min(4.0, want / sw, 2048 / max(sw, sh))
    if mode == "clouds" and f >= 1.3:
        part = smooth_up(im.convert("RGBa").resize((sw, sh), Image.BILINEAR, box=(x0, y0, x1, y1)), f)
    if mode == "clouds":
        if f < 1.3:
            part = im.convert("RGBa").resize((w, h), Image.BILINEAR, box=(x0, y0, x1, y1)).convert("RGBA")
        try:
            part.save(buf, "WEBP", quality=70, alpha_quality=100 if f >= 1.3 else 70, method=3)   # smooth alpha bands when lossy
            ct = "image/webp"
        except Exception:                      # Pillow without WebP
            buf = io.BytesIO()
            part.save(buf, "PNG", compress_level=3)
            ct = "image/png"
    else:
        part = im.resize((w, h), Image.BILINEAR, box=(x0, y0, x1, y1))
        part.save(buf, "JPEG", quality=86)
        ct = "image/jpeg"
    return buf.getvalue(), ct, (la_s, lo_w, la_n, lo_e)


def loop_archive():
    """main server: every area gets every daylight picture of yesterday and today, whether anyone watches or not.
    The newest first, then the missing earlier ones one by one (EUMETSAT takes about a minute per picture)."""
    last_tidy, fail = 0, 0
    while True:
        busy = False
        try:
            if time.time() - last_tidy > 3600:
                disk_tidy()
                last_tidy = time.time()
            for a in AREAS:
                t = latest(a)
                if not t:
                    continue
                for tk in wanted(a, t):
                    c = CACHE.get((a[0], tk))
                    if (c and not (c.get("fake") and not no_colour(tk, a))) or on_disk(a, tk):
                        continue
                    try:
                        get(a, tk)
                        fail = 0
                    except Exception as e:
                        log("sat: picture", tk, e)
                        fail += 1
                    busy = True
                    break
        except Exception as e:
            STATE["error"] = str(e)
            log("sat:", e)
        # gentle on EUMETSAT: one picture at a time with a pause between, and a long wait after errors
        time.sleep(min(1800, 300 * fail) if fail else 20 if busy else 60)


def loop():
    """keep the areas someone is looking at up to date"""
    if ARCH:
        return loop_archive()
    while True:
        try:
            now = time.time()
            act = [a for a in AREAS if now - SEEN.get(a[0], 0) < ACTIVE_S]
            if act:
                t = latest(act[0])
                if t:
                    for a in act:
                        get(a, latest(a) or t)
                    # then fill in one missing earlier image per area each minute, newest first
                    t0 = datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp()
                    for a in act if BACK_S else []:
                        for k in range(1, BACK_S // 600 + 1):
                            tk = datetime.fromtimestamp(t0 - k * 600, timezone.utc).strftime("%Y-%m-%dT%H:%M:00.000Z")
                            if (a[0], tk) not in CACHE:
                                try:
                                    get(a, tk)
                                except Exception as e:
                                    log("sat: earlier image", tk, e)
                                break
        except Exception as e:
            STATE["error"] = str(e)
            log("sat:", e)
        time.sleep(60)
