"""Glide polars by glider type, for the netto map: how fast a glider sinks through still air at a given speed.

Three points of each polar, its reference mass and wing area come from XCSoar's polar table
(src/Polar/PolarStore.cpp, GPL-2.0-or-later, Copyright The XCSoar Project); only the numbers are used.
"""
import re

# name: v1, sink1, v2, sink2, v3, sink3 (km/h, m/s), reference mass kg, max water ballast kg, wing area m2
P = {
    "arcus": (100.0, .6097, 130.0, .7199, 170.0, 1.2116, 704, 185, 15.59),
    "asg32": (115.8, .620, 157.9, 1.080, 200.0, 2.000, 694, 120, 15.70),
    "duo": (103, .64, 152, 1.25, 200, 2.51, 615, 80, 16.4),
    "duoxt": (110, .664, 155, 1.206, 200, 2.287, 700, 50, 16.40),
    "as33": (116.2, .590, 158.1, .990, 200.0, 1.760, 495, 170, 10.00),
    "js1": (101.7, .540, 150.9, 1.090, 200.0, 2.250, 405, 192, 11.19),
    "js1_21": (101.0, .470, 150.5, 1.050, 200.0, 2.330, 441, 226, 12.25),
    "js3_18": (100, .55, 130, .72, 160, 1.12, 398, 158, 9.95),
    "js3_15": (100, .6, 130, .8, 160, 1.2, 350, 158, 8.75),
    "asg29": (90, .499, 95.5, .510, 196.4, 2.12, 400, 200, 10.5),
    "ventus3": (101.6, .520, 150.8, 1.080, 200.0, 2.250, 390, 186, 10.84),
    "ventus2": (100.0, .56, 150.0, 1.13, 200.0, 2.28, 470, 130, 11.03),
    "ventus": (100.17, .6, 159.7, 1.32, 210.54, 2.5, 430, 0, 10.14),
    "discus2": (105, .66, 150, 1.05, 200, 2.0, 312, 200, 10.6),
    "discus2c": (100, .57, 120, .76, 150, 1.33, 377, 188, 11.36),
    "discus": (95, .63, 140, 1.23, 180, 2.29, 350, 182, 10.58),
    "antares20": (100, .52, 120, .61, 150, .91, 530, 130, 12.6),
    "antares18": (100, .54, 120, .69, 150, 1.11, 395, 205, 10.97),
    "eb28": (100, .46, 120, .61, 150, .96, 670, 180, 16.8),
    "eb29": (100.2, .400, 150.1, .770, 200.0, 1.500, 714, 174, 14.90),
    "nimbus4": (100.01, .48, 150.01, .87, 190.76, 1.6, 820, 168, 17.8),
    "nimbus3": (114.97, .57, 157.42, .98, 222.24, 2.3, 820, 168, 16.70),
    "ash25": (130.01, .78, 169.96, 1.4, 219.94, 2.6, 750, 121, 16.31),
    "ash26": (100, .56, 120, .74, 150, 1.16, 340, 185, 11.7),
    "dg800": (108.8, .640, 154.4, 1.130, 200.0, 2.060, 447, 156, 10.68),
    "ls10": (100, .58, 120, .75, 150, 1.21, 380, 220, 11.45),
    "ls8_18": (80, .51, 94, .56, 173, 2.00, 325, 185, 11.4),
    "ls8": (70, .51, 115, .85, 173, 2.00, 325, 185, 10.5),
    "ls7": (103.77, .73, 155.65, 1.47, 180.00, 2.66, 350, 150, 9.80),
    "ls6": (90, .6, 100, .658, 183, 1.965, 327, 160, 10.53),
    "ls4": (100, .69, 120, .87, 150, 1.44, 361, 121, 10.5),
    "ls3": (93.0, .64, 127.0, .93, 148.2, 1.28, 383, 121, 10.5),
    "ls1": (100, .75, 120, .98, 150, 1.6, 345, 80, 9.74),
    "mininimbus": (100, .69, 120, .92, 150, 1.45, 345, 155, 9.86),
    "astir": (80.0, .730, 95.0, .810, 150.0, 1.920, 330, 90, 12.40),
}
# the first pattern found in the type name (lower case, letters and digits only) decides
TYPES = [(re.compile(r), n) for r, n in (
    ("arcus", "arcus"), ("as[gh]?32", "asg32"), ("duodiscusx|duodiscusfes", "duoxt"), ("duo", "duo"),
    ("as3[34]", "as33"), ("js1c21|js1ctj21|js1cjet|js2|js5", "js1_21"), ("js1", "js1"), ("js3.*15", "js3_15"), ("js3|jsmd3", "js3_18"),
    ("asg29", "asg29"), ("quintus", "nimbus4"), ("ventus3|vents3", "ventus3"), ("ventus2|v2cm", "ventus2"), ("ventus", "ventus"),
    ("discus2c", "discus2c"), ("discus2", "discus2"), ("discus", "discus"),
    ("antares2", "antares20"), ("antares|ash31|ash30", "antares18"), ("eb28", "eb28"), ("eb29|nimeta|^eta$", "eb29"),
    ("mininim", "mininimbus"), ("nimbus4|nimbusiv|nimbus24", "nimbus4"), ("nimbus3", "nimbus3"), ("ash25|asw22", "ash25"), ("ash26", "ash26"),
    ("dg[68]0[0-9]", "dg800"), ("ls1[01]", "ls10"), ("ls8.*18|ls8st", "ls8_18"), ("ls8", "ls8"), ("ls7", "ls7"), ("ls[69]", "ls6"),
    ("asw2[78]|lak1[79]|hph304|304s|shark|diana", "ls8_18"), ("asw24", "ls7"), ("asw20", "ls3"),
    ("ls4|dg30[03]|pegase|asw19|asq19|szd55", "ls4"), ("ls3|dg[24]00", "ls3"), ("ls1", "ls1"), ("mosquito", "mininimbus"),
    ("astir|twin|g10[23]|ask|ka?[678]|libelle|stdcirrus|standardcirrus|hornet|jantar|junior|puchacz|bocian|pirat|blanik|dg10[01]|dg50|janus|asw15", "astir"),
)]
HEAVY = 50.0     # kg/m2: usual wing loading on strong days, with water ballast


def name_of(model):
    m = re.sub("[^a-z0-9]", "", (model or "").lower())
    for r, n in TYPES:
        if m and r.search(m):
            return n
    return None


def polar_of(model, heavy):
    """(a, b, c, vmin) of sink = a v^2 + b v + c at sea level, v in km/h. On strong days the types that carry water are
    taken at 50 kg/m2 (never more than their full ballast). A type we don't know flies as an Arcus then, else as an LS 4."""
    v1, w1, v2, w2, v3, w3, mass, ballast, area = P[name_of(model) or ("arcus" if heavy else "ls4")]
    a = ((w3 - w1) / (v3 - v1) - (w2 - w1) / (v2 - v1)) / (v3 - v2)
    b = (w2 - w1) / (v2 - v1) - a * (v1 + v2)
    c = w1 - a * v1 * v1 - b * v1
    # heavier: the same glide angles at a higher speed
    k = (min(mass + ballast, max(mass, HEAVY * area)) / mass) ** 0.5 if heavy else 1.0
    a, c = a / k, c * k
    return a, b, c, max(70.0, -b / (2 * a))


def sink(v, alt, p):
    """sink (m/s) at true airspeed v (km/h) and height alt (m). In thinner air a glider flies and sinks faster at the same
    indicated speed: about 20 % at 3500 m."""
    a, b, c, vmin = p
    d = (1 - 2.2558e-5 * min(max(alt, 0.0), 9000.0)) ** -2.128      # 1 / sqrt(air density / density at sea level)
    vi = min(max(v / d, vmin), 280.0)
    return (a * vi * vi + b * vi + c) * d
