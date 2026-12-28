"""Hi-res photo background: keeps the EOX Sentinel-2 cloudless tiles that Glidar uses.

EOX's free tile server lets part of the requests hang for 2 to 20 seconds. Tiles are kept on disk here, so each is
asked of EOX once. Licence of the 2023 mosaic: CC BY-NC-SA 4.0 (non-commercial, with attribution, which Glidar shows).

Only tiles inside the recorded regions. Two ways in: tiles somebody looks at (first), and a slow fill ahead: every
region up to zoom 11 and the surroundings of its centre up to zoom 14, one tile at a time with a pause in between.
"""
import collections, math, os, shutil, threading, time, urllib.request

URL = os.environ.get("GLIDAR_PHOTO_URL", "https://tiles.maps.eox.at/wmts/1.0.0/s2cloudless-2023_3857/default/g/{z}/{y}/{x}.jpg")
LAYER = "s2cloudless-2023"
ZMAX = 14
FILL_Z, NEAR_Z, NEAR_KM = 11, 14, 40
PAUSE = float(os.environ.get("GLIDAR_PHOTO_PAUSE", "1.5"))
WORKERS = 6
QMAX = 400                       # tiles waiting to be fetched; the oldest wishes are dropped
MIN_FREE = 3 * 1024 ** 3         # never fill the disk: below this nothing more is stored

STATE = {"tiles": 0, "mb": 0.0, "fill_left": None, "errors": 0, "error": None}
_dir = None
_max = 0
_bytes = 0
_regions = []
_agent = "glidar-tracks (glidar.org)"
_log = print
_cv = threading.Condition()
_queue = collections.OrderedDict()   # (z, x, y) -> Event, newest last
_busy = {}                           # being fetched now


def km_to_tile(la, lo, z, x, y):
    """distance in km from a point to the nearest edge of a map tile (0 inside it)"""
    n = 1 << z
    lat = lambda r: math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * r / n))))
    w, e, top, bot = x / n * 360 - 180, (x + 1) / n * 360 - 180, lat(y), lat(y + 1)
    dy = max(bot - la, 0, la - top) * 111.2
    dx = 0 if w <= lo <= e else min(abs((lo - w + 180) % 360 - 180), abs((lo - e + 180) % 360 - 180)) * 111.2 * math.cos(math.radians(max(min(la, top), bot)))
    return math.hypot(dx, dy)


def inside(z, x, y):
    n = 1 << z if 0 <= z <= ZMAX else 0
    return 0 <= x < n and 0 <= y < n and any(km_to_tile(la, lo, z, x, y) <= km for la, lo, km in _regions)


def around(la, lo, km, z):
    """the tiles of one zoom level within km of a point"""
    n = 1 << z
    row = lambda a: (1 - math.asinh(math.tan(math.radians(max(-85, min(85, a))))) / math.pi) / 2 * n
    dla = km / 111.2
    dlo = km / (111.2 * math.cos(math.radians(min(85, abs(la) + dla))))
    for y in range(max(0, int(row(la + dla))), min(n - 1, int(row(la - dla))) + 1):
        for x in range(math.floor((lo - dlo + 180) / 360 * n), math.floor((lo + dlo + 180) / 360 * n) + 1):
            if km_to_tile(la, lo, z, x % n, y) <= km:
                yield z, x % n, y


def path(z, x, y):
    return os.path.join(_dir, str(z), str(x), f"{y}.jpg")


def read(z, x, y):
    try:
        with open(path(z, x, y), "rb") as f:
            return f.read()
    except OSError:
        return None


def room():
    return _bytes < _max and shutil.disk_usage(_dir).free > MIN_FREE


def fetch(z, x, y):
    """one tile from EOX to disk; a request that hangs is given up after 4 s and asked once more"""
    global _bytes
    for k in (0, 1):
        try:
            req = urllib.request.Request(URL.format(z=z, x=x, y=y), headers={"User-Agent": _agent})
            with urllib.request.urlopen(req, timeout=(4, 12)[k]) as r:
                b = r.read()
            if b[:2] != b"\xff\xd8" or b[-2:] != b"\xff\xd9":
                raise ValueError("not a complete JPEG")
            break
        except Exception as e:
            STATE["errors"] += 1
            STATE["error"] = str(e)[:120]
            if k:
                return None
    if room():
        p = path(z, x, y)
        tmp = f"{p}.{threading.get_ident()}"
        try:
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(tmp, "wb") as f:
                f.write(b)
            new = not os.path.exists(p)
            os.replace(tmp, p)
            if new:
                with _cv:
                    _bytes += len(b)
                    STATE["tiles"] += 1
                    STATE["mb"] = round(_bytes / 1e6, 1)
        except OSError as e:
            STATE["error"] = str(e)[:120]
    return b


def get(z, x, y, wait=1.0):
    """a tile: from disk, or from EOX if that answers within `wait` seconds; None = not yet (it is still being fetched)"""
    b = read(z, x, y)
    if b:
        return b
    k = (z, x, y)
    with _cv:
        job = _busy.get(k) or _queue.get(k)
        if not job:
            job = _queue[k] = {"ev": threading.Event(), "b": None}
            while len(_queue) > QMAX:
                _queue.popitem(last=False)[1]["ev"].set()
            _cv.notify()
    job["ev"].wait(wait)
    return job["b"]


def worker():
    while True:
        with _cv:
            while not _queue:
                _cv.wait()
            k, job = _queue.popitem()        # what was asked last is what somebody looks at now
            _busy[k] = job
        try:
            job["b"] = read(*k) or fetch(*k)
        except Exception as e:
            STATE["error"] = str(e)[:120]
        finally:
            with _cv:
                _busy.pop(k, None)
            job["ev"].set()


def scan():
    """what is on disk already"""
    global _bytes
    n = size = 0
    for d, _, files in os.walk(_dir):
        for f in files:
            p = os.path.join(d, f)
            try:
                if f.endswith(".jpg"):
                    size += os.path.getsize(p)
                    n += 1
                elif time.time() - os.path.getmtime(p) > 3600:
                    os.remove(p)             # half-written, left by a restart
            except OSError:
                pass
    with _cv:
        _bytes, STATE["tiles"], STATE["mb"] = size, n, round(size / 1e6, 1)


def fill():
    scan()
    time.sleep(min(60, PAUSE * 40))          # let the rest of the server start first
    todo = []
    for z in range(0, NEAR_Z + 1):           # coarse first, for all regions
        want = set()
        for la, lo, km in _regions:
            want.update(around(la, lo, km if z <= FILL_Z else min(km, NEAR_KM), z))
        todo += sorted(t for t in want if not os.path.exists(path(*t)))
    STATE["fill_left"] = len(todo)
    if todo:
        _log(f"photo: fetching {len(todo)} tiles ahead, about {len(todo) * (PAUSE + .3) / 3600:.0f} h")
    bad = 0
    for i, t in enumerate(todo):
        while not room():
            STATE["error"] = "storage limit reached"
            time.sleep(3600)
        if not os.path.exists(path(*t)):
            bad = 0 if fetch(*t) else bad + 1
            time.sleep(PAUSE if not bad else min(1800, 30 * 2 ** min(bad, 6)))   # EOX has trouble: leave it alone for a while
        STATE["fill_left"] = len(todo) - i - 1
    if todo:
        _log(f"photo: done, {STATE['tiles']} tiles, {STATE['mb']} MB")


def setup(regions, data, max_mb, log, agent, ahead=True):
    global _dir, _regions, _max, _log, _agent
    _dir, _regions, _max, _log, _agent = os.path.join(data, "photo", LAYER), list(regions), max_mb * 1e6, log, agent
    os.makedirs(_dir, exist_ok=True)
    for _ in range(WORKERS):
        threading.Thread(target=worker, daemon=True).start()
    threading.Thread(target=fill if ahead else scan, daemon=True).start()
