#!/usr/bin/env py
"""Archive collector for the ensemble GRIB fields of three models, as point series and as a home-region box, straight
from the national servers (no Open-Meteo). Every run is archived, two npz files per run. See ens_grib_archive.md.

  py fetch_ens_grib.py --out-dir DIR [--models icon_d2_eps,icon_eu_eps,cmc_geps] [--max-minutes 150] [--workers 16]
                       [--decoders 8] [--vars T_2M,TOT_PREC] [--max-units N] [--only-init yyyymmddThh] [--points FILE]
                       [--format npz|jsonl] [--force-write]
  (--max-units, --only-init and --force-write are test flags; a capped call can overshoot by a few units in flight.)
  py fetch_ens_grib.py --build-points          # (re)writes ens_grib_points.json (live: station lists + model grids)

Sources:
  icon_d2_eps  https://opendata.dwd.de/weather/nwp/v1/m/icon-d2-eps/p/<VAR>/r/<run>/e/<mm>/s/PT<hhh>H<mm>M.grib2
               8 runs/day (every 3 h), members 01..20, 0..48 h, 15-min steps for some variables.
               Native ICON icosahedral grid (CLAT/CLON, same uuidOfHGrid as the data).
  icon_eu_eps  same layout with icon-eu-eps: 4 runs/day (00/06/12/18), members 01..40, 0..120 h.
  cmc_geps     https://dd.weather.gc.ca/<YYYYMMDD>/WXO-DD/ensemble/geps/grib2/raw/<hh>/<hhh>/
               CMC_geps-raw_<VAR>_latlon0p5x0p5_<YYYYMMDDhh>_P<hhh>_allmbrs.grib2
               runs 00/12, one file per variable and step with all 21 members (member 0 = control), 0.5 deg grid.
Not archived here (permanent archives exist elsewhere): ICON-EPS global, ECMWF IFS ENS, GEFS, AIFS.

Output (--out-dir DIR, used by CI), per run and model, all values quantized (see QUANT, decode with ens_grib_read.py):
  DIR/data/ens_grib/<model>/YYYY/MM/DD/<model>_<init yyyymmddThh>_points.npz   point locations
  DIR/data/ens_grib/<model>/YYYY/MM/DD/<model>_<init yyyymmddThh>_box.npz      every native cell in BOX
      arrays per variable: int16/int32 [member, step, location]; key "meta" = one JSON string (scales, steps in
      minutes since init, members, location ids or cell indices + lat/lon, complete flag, missing units).
  --format jsonl (debugging only): DIR/data/ens_grib/<model>/YYYY/MM/DD/<model>_<init>.jsonl.gz, points, old layout.
Partial state (resume across invocations, deleted when the output is written):
  DIR/state/ens_grib/<model>_<init>.json.gz           small: expected steps per variable, grid cells
  DIR/state/ens_grib/units/<model>_<init>/<VAR>__<minute>__<member|all>.npy   one quantized unit per file
  DIR/state/ens_grib/grid_<model>_<hash>.json         nearest-cell and box-cell cache per grid and point set

A unit (VAR, minute, member) for ICON, (VAR, minute) with all members for GEPS, is downloaded once; a re-run only
fetches what has no unit file. A run is written as complete when all units are present and the last step is
reached. A run older than its partial_after_h (close to the server retention) is written as partial with the
missing list, then never touched again. A run that is still listed but not finished is kept.

Pure standard library except eccodes and numpy (pip install eccodes numpy).
Exit codes: 0 ok (also "nothing to do"), 1 some downloads/decodes failed, 3 another run holds the lock.
"""
import argparse
import datetime as dt
import gzip
import hashlib
import json
import math
import os
import re
import shutil
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed

import archive_index

import eccodes as ec
import numpy as np

UTC = dt.timezone.utc
HERE = os.path.dirname(os.path.abspath(__file__))
UA = "road-ice-bench-ens-grib/1.0"
DWD = "https://opendata.dwd.de/weather/nwp/v1/m/%s/p"
GEPS = "https://dd.weather.gc.ca/%s/WXO-DD/ensemble/geps/grib2/raw/%s/"
DWD_TU_URL = ("https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/hourly/"
              "air_temperature/recent/TU_Stundenwerte_Beschreibung_Stationen.txt")
LOCK_STALE_S = 2 * 3600
STEP_RE = re.compile(r"PT(\d{3})H(\d{2})M\.grib2$")
GEPS_RE = re.compile(r"CMC_geps-raw_(.+?)_latlon0p5x0p5_\d{10}_P\d{3}_allmbrs\.grib2$")
DWD_TU_RE = re.compile(r"^(\S+)\s+(\d{8})\s+(\d{8})\s+(-?\d+)\s+(-?\d+\.\d+)\s+(-?\d+\.\d+)\s+(.+?)\s{2,}(.+?)\s{2,}")

ICON_D2_VARS = ["T_2M", "TD_2M", "TOT_PREC", "SNOW_GSP", "SNOW_CON", "U_10M", "V_10M", "VMAX_10M", "CLCT", "PMSL",
                "CLCL", "RELHUM_2M", "H_SNOW", "LPI", "LPI_MAX", "UH_MAX", "CEILING", "SDI_2", "T_G", "CAPE_ML",
                "DBZ_CMAX", "W_CTMAX"]
ICON_EU_VARS = ["T_2M", "TOT_PREC", "SNOW_GSP", "SNOW_CON", "U_10M", "V_10M", "VMAX_10M", "CLCT", "PMSL"]
# GEPS: DWD-style output name -> MSC file variable
GEPS_MAP = {"TMP_TGL_2m": "T_2M", "RH_TGL_2m": "RELHUM_2M", "APCP_SFC_0": "TOT_PREC", "WEASD_SFC_0": "WEASD",
            "SNOD_SFC_0": "H_SNOW", "UGRD_TGL_10m": "U_10M", "VGRD_TGL_10m": "V_10M", "TCDC_SFC_0": "CLCT",
            "PRMSL_MSL_0": "PMSL"}
MODELS = {
    "icon_d2_eps": dict(kind="icon", dwd="icon-d2-eps", vars=ICON_D2_VARS, members=list(range(1, 21)),
                        max_min=48 * 60, partial_after_h=20, runs=[0, 3, 6, 9, 12, 15, 18, 21]),
    "icon_eu_eps": dict(kind="icon", dwd="icon-eu-eps", vars=ICON_EU_VARS, members=list(range(1, 41)),
                        max_min=120 * 60, partial_after_h=20, runs=[0, 6, 12, 18]),
    "cmc_geps": dict(kind="geps", members=list(range(0, 21)), max_min=384 * 60, partial_after_h=36,
                     runs=[0, 12]),
}
# Stored value q = round((value - offset) / scale); missing = the minimum of the dtype (sentinel).
# Precision: T 0.01 K, precipitation and snow 0.01 mm, wind 0.01 m/s, PMSL 1 Pa (offset 100000 Pa keeps int16 safe).
QUANT = {
    "T_2M": (0.01, 200.0, np.int16, "K"), "TD_2M": (0.01, 200.0, np.int16, "K"), "T_G": (0.01, 200.0, np.int16, "K"),
    "RELHUM_2M": (0.1, 0.0, np.int16, "%"), "CLCT": (0.1, 0.0, np.int16, "%"), "CLCL": (0.1, 0.0, np.int16, "%"),
    "TOT_PREC": (0.01, 0.0, np.int32, "mm"), "SNOW_GSP": (0.01, 0.0, np.int32, "mm"),
    "SNOW_CON": (0.01, 0.0, np.int32, "mm"), "WEASD": (0.01, 0.0, np.int32, "mm"),
    "H_SNOW": (0.001, 0.0, np.int16, "m"),
    "U_10M": (0.01, 0.0, np.int16, "m/s"), "V_10M": (0.01, 0.0, np.int16, "m/s"),
    "VMAX_10M": (0.01, 0.0, np.int16, "m/s"), "W_CTMAX": (0.01, 0.0, np.int16, "m/s"),
    "PMSL": (1.0, 100000.0, np.int16, "Pa"),
    "LPI": (0.01, 0.0, np.int16, "1"), "LPI_MAX": (0.01, 0.0, np.int16, "1"),
    "UH_MAX": (0.1, 0.0, np.int16, "m2/s2"), "CEILING": (1.0, 0.0, np.int16, "m"),
    "SDI_2": (0.01, 0.0, np.int16, "min"), "CAPE_ML": (1.0, 0.0, np.int16, "J/kg"),
    "DBZ_CMAX": (0.1, 0.0, np.int16, "dBZ"),
}
BOX = {"lat": (49.55, 51.35), "lon": (8.55, 11.35)}  # home region, ~200 x 200 km around 50.45 N 9.95 E
HOME_MOSMIX = ["10536", "10544", "L595", "P025", "10658", "N3729", "P022", "L592"]
ACTIVE_DAYS = 60  # DWD hourly air temperature stations with an end date within this many days
DOMAIN_MODELS = ["icon_d2_eps", "icon_eu_eps"]  # limited domains: points outside the hull of cell centres are dropped
DEDUPE_KM = 0.1  # points closer than this are the same point (first one wins, the others are aliases)
_lock = threading.Lock()  # counters
_ec_lock = threading.Lock()  # eccodes calls


def log(*a):
    print(*a, flush=True)


class Absent(Exception):
    """HTTP 404: the file is not (yet) on the server."""


# ----------------------------------------------------------------------------------------------- network
def fetch_bytes(url, tries=5):
    back, err = 2.0, None
    for _ in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise Absent(url)
            err = e
        except (urllib.error.URLError, OSError) as e:
            err = e
        time.sleep(back)
        back *= 2
    raise RuntimeError("GET failed %s: %r" % (url, err))


def fetch_text(url, tries=5):
    return fetch_bytes(url, tries).decode("utf-8", "replace")


def fetch_to(url, dest, tries=5):
    """Download to dest; a short read (Content-Length mismatch) counts as an error and is retried."""
    back, err = 2.0, None
    for _ in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=120) as r, open(dest, "wb") as f:
                want = r.headers.get("Content-Length")
                shutil.copyfileobj(r, f, 1 << 20)
            got = os.path.getsize(dest)
            if want is not None and got != int(want):
                raise OSError("short read %d of %s bytes" % (got, want))
            return
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise Absent(url)
            err = e
        except (urllib.error.URLError, OSError) as e:
            err = e
        time.sleep(back)
        back *= 2
    raise RuntimeError("download failed %s: %r" % (url, err))


def list_dir(url):
    """Entries of an Apache/nginx directory listing (names, unquoted, no parent link); None if absent."""
    try:
        html = fetch_text(url)
    except Absent:
        return None
    names = re.findall(r'href="([^"?][^"]*)"', html)
    return [urllib.parse.unquote(n) for n in names if not n.startswith("/") and n != "../"]


# ----------------------------------------------------------------------------------------------- runs
class Run:
    def __init__(self, model, init, base, listed=True):
        self.model, self.init, self.base, self.listed = model, init, base, listed

    @property
    def key(self):
        return "%s_%s" % (self.model, self.init.strftime("%Y%m%dT%H"))

    @property
    def cfg(self):
        return MODELS[self.model]

    def age_h(self, now):
        return (now - self.init).total_seconds() / 3600.0


def list_runs(model):
    cfg = MODELS[model]
    runs = []
    if cfg["kind"] == "icon":
        names = list_dir(DWD % cfg["dwd"] + "/T_2M/r/") or []
        for n in names:
            m = re.match(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2})/$", n)
            if m:
                init = dt.datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M").replace(tzinfo=UTC)
                runs.append(Run(model, init, (DWD % cfg["dwd"], m.group(1))))
    else:
        # one unreachable run folder must not drop the others; only a listing where every folder failed is an error
        today = dt.datetime.now(UTC).date()
        tried, errors = 0, []
        for d in (today - dt.timedelta(days=1), today):
            for hh in ("00", "12"):
                base = GEPS % (d.strftime("%Y%m%d"), hh)
                tried += 1
                try:
                    names = list_dir(base)
                except RuntimeError as e:
                    errors.append(e)
                    log("%s: listing %s failed, skipping it: %r" % (model, base, e))
                    continue
                if names is not None:
                    init = dt.datetime(d.year, d.month, d.day, int(hh), tzinfo=UTC)
                    runs.append(Run(model, init, base))
        if errors and len(errors) == tried:
            raise errors[-1]
    return runs


class Job:
    def __init__(self, run, var, minute, member, url):
        self.run, self.var, self.minute, self.member, self.url = run, var, minute, member, url

    @property
    def fname(self):
        return "%s__%d__%s.npy" % (self.var, self.minute, "all" if self.member is None else self.member)


def plan_icon(run, want_vars):
    """(expected {var: [minute]}, jobs) from the listings of member 01 of every variable. Jobs are ordered by step,
    so a capped call holds a time-contiguous part of every variable."""
    base, rq = run.base[0], run.base[1]
    cfg = run.cfg
    names_by_var = {}

    def one(v):
        return v, list_dir("%s/%s/r/%s/e/01/s/" % (base, v, urllib.parse.quote(rq)))

    with ThreadPoolExecutor(max_workers=8) as ex:
        for v, names in ex.map(one, want_vars):
            steps = []
            for n in names or []:
                m = STEP_RE.match(n)
                if m and int(m.group(1)) * 60 + int(m.group(2)) <= cfg["max_min"]:
                    steps.append((int(m.group(1)) * 60 + int(m.group(2)), n))
            if steps:
                names_by_var[v] = sorted(steps)
    expected = {v: [s for s, _ in steps] for v, steps in names_by_var.items()}
    jobs = []
    for minute in sorted({s for steps in expected.values() for s in steps}):
        for v, steps in names_by_var.items():
            for s, n in steps:
                if s != minute:
                    continue
                for mem in cfg["members"]:
                    url = "%s/%s/r/%s/e/%02d/s/%s" % (base, v, urllib.parse.quote(rq), mem, n)
                    jobs.append(Job(run, v, minute, mem, url))
    return expected, jobs


def plan_geps(run, want_vars):
    """Steps up to the model's max_min only (the 12-07 00 run lists steps to 936 h; the archive keeps 384 h)."""
    base = run.base
    sdirs = [n for n in (list_dir(base) or []) if re.match(r"\d{3}/$", n)]

    def one(sd):
        return sd, list_dir(base + sd)

    expected, jobs = {}, []
    with ThreadPoolExecutor(max_workers=8) as ex:
        for sd, names in ex.map(one, sdirs):
            minute = int(sd[:3]) * 60
            if minute > run.cfg["max_min"]:
                continue
            for n in names or []:
                m = GEPS_RE.match(n)
                if m and m.group(1) in GEPS_MAP and GEPS_MAP[m.group(1)] in want_vars:
                    v = GEPS_MAP[m.group(1)]
                    expected.setdefault(v, []).append(minute)
                    jobs.append(Job(run, v, minute, None, base + sd + urllib.parse.quote(n)))
    for v in expected:
        expected[v] = sorted(set(expected[v]))
    jobs.sort(key=lambda j: (j.minute, j.var))
    return expected, jobs


# ----------------------------------------------------------------------------------------------- decoding
def grib_messages(data):
    """Each GRIB message of a buffer (GRIB edition 2 length in bytes 8..15). eccodes gets bytes, not the file:
    on Windows a file opened by eccodes stays locked, so the temp file could not be deleted."""
    pos = 0
    while True:
        i = data.find(b"GRIB", pos)
        if i < 0:
            return
        n = int.from_bytes(data[i + 8:i + 16], "big")
        if n <= 0 or data[i + n - 4:i + n] != b"7777":
            raise ValueError("bad GRIB message at %d (length %d, no 7777 trailer)" % (i, n))
        yield data[i:i + n]
        pos = i + n


def read_bytes(path):
    with open(path, "rb") as f:
        return f.read()


def quantize(vals, var):
    """(int array, number out of range). NaN and out-of-range values become the sentinel (dtype minimum)."""
    scale, offset, dtype, _ = QUANT[var]
    info = np.iinfo(dtype)
    with np.errstate(invalid="ignore", over="ignore"):
        q = np.rint((np.asarray(vals, dtype=np.float64) - offset) / scale)
    bad = ~np.isfinite(q)
    oor = (~bad) & ((q < info.min + 1) | (q > info.max))
    q = np.where(bad | oor, info.min, np.clip(q, info.min + 1, info.max)).astype(dtype)
    return q, int(oor.sum())


def decode_bytes(data, var, member, idx, geps):
    """({member: quantized values at the locations idx}, number out of range) for every message of a file's bytes.
    Runs in a worker PROCESS (see work()): eccodes is not thread-safe (concurrent use crashed the interpreter in its
    flex parser), and decoding a JPEG-packed field takes ~40-80 ms, so decoding runs in parallel processes."""
    out, oor = {}, 0
    arr_idx = np.asarray(idx, dtype=np.int64)
    for msg in grib_messages(data):
        gid = ec.codes_new_from_message(msg)
        try:
            mem = int(ec.codes_get(gid, "perturbationNumber")) if geps else member
            vals = np.asarray(ec.codes_get_array(gid, "values"), dtype=np.float64)[arr_idx]
        finally:
            ec.codes_release(gid)
        out[mem], n = quantize(vals, var)
        oor += n
    if not out:
        raise ValueError("no GRIB message")
    return out, oor


def read_field(url, tmp):
    """(uuidOfHGrid, all values) of the first message of a file (grid fields CLAT / CLON)."""
    p = os.path.join(tmp, hashlib.md5(url.encode()).hexdigest())
    fetch_to(url, p)
    try:
        msg = next(grib_messages(read_bytes(p)))
    finally:
        os.remove(p)
    with _ec_lock:
        gid = ec.codes_new_from_message(msg)
        try:
            return ec.codes_get(gid, "uuidOfHGrid"), np.asarray(ec.codes_get_array(gid, "values"), float)
        finally:
            ec.codes_release(gid)


def read_icon_grid(run, tmp):
    """(uuidOfHGrid, CLAT, CLON) of a run (grid fields of member 01, step 0)."""
    base, rq = run.base
    q = urllib.parse.quote(rq)
    uuid_, clat = read_field("%s/CLAT/r/%s/e/01/s/PT000H00M.grib2" % (base, q), tmp)
    uuid2, clon = read_field("%s/CLON/r/%s/e/01/s/PT000H00M.grib2" % (base, q), tmp)
    if uuid_ != uuid2:
        raise RuntimeError("CLAT and CLON are on different grids")
    return uuid_, clat, clon


def unit_xyz(lat, lon):
    la, lo = np.radians(lat), np.radians(lon)
    return np.stack([np.cos(la) * np.cos(lo), np.cos(la) * np.sin(lo), np.sin(la)], axis=-1)


def haversine_km(la1, lo1, la2, lo2):
    la1, lo1, la2, lo2 = map(math.radians, (la1, lo1, la2, lo2))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371.0 * math.asin(min(1.0, math.sqrt(h)))


def in_box(la, lo):
    return BOX["lat"][0] <= la <= BOX["lat"][1] and BOX["lon"][0] <= lo <= BOX["lon"][1]


def icon_grid(model, uuid_, clat, clon, points, state_dir):
    """Nearest ICON cell per point (3-D unit vector, once per grid and point set) and every cell centre in BOX.
    Cached in state: {"points": [...], "box": [...]}."""
    ph = hashlib.sha1(json.dumps([[p["id"], p["lat"], p["lon"]] for p in points]).encode()).hexdigest()[:12]
    cache = os.path.join(state_dir, "grid_%s_%s.json" % (model, hashlib.sha1((uuid_ + ph).encode()).hexdigest()[:12]))
    if os.path.exists(cache):
        with open(cache, encoding="utf-8") as f:
            return json.load(f)
    cells = unit_xyz(clat, clon)
    res = []
    for p in points:
        d = cells @ unit_xyz(p["lat"], p["lon"])
        i = int(np.argmax(d))
        res.append({"id": p["id"], "name": p["name"], "lat": p["lat"], "lon": p["lon"], "cell": i,
                    "cell_lat": round(float(clat[i]), 5), "cell_lon": round(float(clon[i]), 5),
                    "dist_km": round(haversine_km(p["lat"], p["lon"], float(clat[i]), float(clon[i])), 2)})
    box = []
    for i in np.nonzero((clat >= BOX["lat"][0]) & (clat <= BOX["lat"][1]) &
                         (clon >= BOX["lon"][0]) & (clon <= BOX["lon"][1]))[0].tolist():
        box.append({"cell": i, "lat": round(float(clat[i]), 5), "lon": round(float(clon[i]), 5)})
    doc = {"grid_uuid": uuid_, "points_hash": ph, "points": res, "box": box}
    atomic_json(cache, doc)
    return doc


def geps_grid(points):
    """GEPS 0.5 deg grid: cell = j * 720 + i, lat = -90 + 0.5 j, lon = 0.5 i. Nearest node per point and box nodes."""
    res = []
    for p in points:
        j = int(round((p["lat"] + 90.0) / 0.5))
        i = int(round((p["lon"] % 360.0) / 0.5)) % 720
        j = min(max(j, 0), 360)
        la, lo = -90.0 + 0.5 * j, 0.5 * i
        res.append({"id": p["id"], "name": p["name"], "lat": p["lat"], "lon": p["lon"], "cell": j * 720 + i,
                    "cell_lat": la, "cell_lon": lo, "dist_km": round(haversine_km(p["lat"], p["lon"], la, lo), 2)})
    box = []
    for j in range(361):
        la = -90.0 + 0.5 * j
        if not BOX["lat"][0] <= la <= BOX["lat"][1]:
            continue
        for i in range(720):
            lo = 0.5 * i
            if BOX["lon"][0] <= lo <= BOX["lon"][1]:
                box.append({"cell": j * 720 + i, "lat": la, "lon": lo})
    return {"points": res, "box": box}


# ----------------------------------------------------------------------------------------------- state & output
def atomic_write(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, path)


def atomic_json(path, doc):
    atomic_write(path, json.dumps(doc, separators=(",", ":")).encode("utf-8"))


def atomic_npy(path, arr):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        np.save(f, arr)
    os.replace(tmp, path)


def state_path(out, run):
    return os.path.join(out, "state", "ens_grib", run.key + ".json.gz")


def units_dir(out, run):
    return os.path.join(out, "state", "ens_grib", "units", run.key)


def load_state(out, run):
    p = state_path(out, run)
    if os.path.exists(p):
        with gzip.open(p, "rb") as f:
            st = json.loads(f.read().decode("utf-8"))
        if st.get("v") == 2:
            return st
        # v1 (jsonl collector, 203 points, values inline): not resumable here; start the run fresh
        log("  %s: discarding v1 partial state, run starts fresh" % run.key)
    return {"v": 2, "model": run.model, "init": run.init.isoformat(), "expected": {}, "grid": None}


def save_state(out, run, st):
    atomic_write(state_path(out, run), gzip.compress(json.dumps(st, separators=(",", ":")).encode(), 6))


def out_paths(out, run, fmt):
    d = os.path.join(out, "data", "ens_grib", run.model, run.init.strftime("%Y/%m/%d"))
    if fmt == "jsonl":
        return [os.path.join(d, "%s.jsonl.gz" % run.key)]
    return [os.path.join(d, "%s_points.npz" % run.key), os.path.join(d, "%s_box.npz" % run.key)]


IDX = [None]  # archive_index.WrittenIndex (DIR/state/), set in main()


def stored(out, p):
    """Already archived: the file exists, or it is in the written-index (a fresh CI runner has no data files)."""
    return os.path.exists(p) or IDX[0].has(os.path.relpath(p, out))


def dewpoint_K(t, rh):
    """Magnus (over water) dew point in K from T in K and RH in % (arrays)."""
    with np.errstate(invalid="ignore", divide="ignore"):
        tc = t - 273.15
        g = np.log(rh / 100.0) + 17.62 * tc / (243.12 + tc)
        return 243.12 * g / (17.62 - g) + 273.15


def dequant(arr, var):
    """Float values (NaN = missing) of a quantized array."""
    scale, offset, _, _ = QUANT[var]
    sent = np.iinfo(arr.dtype).min
    f = arr.astype(np.float64) * scale + offset
    f[arr == sent] = np.nan
    return f


def missing_units(out, run, st):
    """Expected units without a unit file, as 'VAR|minute|member' (GEPS: member -1)."""
    udir = units_dir(out, run)
    members = run.cfg["members"]
    missing = []
    for v, steps in st["expected"].items():
        for s in steps:
            if run.cfg["kind"] == "geps":
                if not os.path.exists(os.path.join(udir, "%s__%d__all.npy" % (v, s))):
                    missing.append("%s|%d|-1" % (v, s))
            else:
                missing += ["%s|%d|%d" % (v, s, m) for m in members
                            if not os.path.exists(os.path.join(udir, "%s__%d__%d.npy" % (v, s, m)))]
    return missing


def assemble(out, run, st):
    """Quantized [member, step, location] per variable (locations = points + box cells), the missing list, and
    TD_2M for GEPS (derived, Magnus over water from T_2M and RELHUM_2M, on the T_2M step grid)."""
    members = run.cfg["members"]
    grid = st["grid"]
    nloc = len(grid["points"]) + len(grid["box"])
    udir = units_dir(out, run)
    arrays, vmeta, missing = {}, {}, []
    for v, steps in st["expected"].items():
        scale, offset, dtype, unit = QUANT[v]
        sent = np.iinfo(dtype).min
        arr = np.full((len(members), len(steps), nloc), sent, dtype=dtype)
        for si, s in enumerate(steps):
            if run.cfg["kind"] == "geps":
                f = os.path.join(udir, "%s__%d__all.npy" % (v, s))
                if os.path.exists(f):
                    arr[:, si, :] = np.load(f)
                else:
                    missing.append("%s|%d|-1" % (v, s))
            else:
                for mi, m in enumerate(members):
                    f = os.path.join(udir, "%s__%d__%d.npy" % (v, s, m))
                    if os.path.exists(f):
                        arr[mi, si, :] = np.load(f)[0]
                    else:
                        missing.append("%s|%d|%d" % (v, s, m))
        arrays[v] = arr
        vmeta[v] = {"scale": scale, "offset": offset, "dtype": np.dtype(dtype).name, "sentinel": int(sent),
                    "units": unit, "steps_min": list(steps), "derived": False}
    if run.cfg["kind"] == "geps" and "T_2M" in arrays and "RELHUM_2M" in arrays:
        ts, rs = st["expected"]["T_2M"], st["expected"]["RELHUM_2M"]
        rpos = {s: i for i, s in enumerate(rs)}
        T, R = dequant(arrays["T_2M"], "T_2M"), dequant(arrays["RELHUM_2M"], "RELHUM_2M")
        td = np.full((len(members), len(ts), nloc), np.nan)
        for si, s in enumerate(ts):
            if s in rpos:
                td[:, si, :] = dewpoint_K(T[:, si, :], R[:, rpos[s], :])
        arrays["TD_2M"], _ = quantize(td, "TD_2M")
        vmeta["TD_2M"] = {"scale": QUANT["TD_2M"][0], "offset": QUANT["TD_2M"][1], "dtype": "int16",
                          "sentinel": int(np.iinfo(np.int16).min), "units": "K", "steps_min": list(ts),
                          "derived": True}
    return arrays, vmeta, missing


def write_npz(out, run, st, arrays, vmeta, missing, complete, paths):
    """Two files: points (first P locations) and box (the rest). Returns the bytes written per file."""
    grid = st["grid"]
    P = len(grid["points"])
    os.makedirs(os.path.dirname(paths[0]), exist_ok=True)
    base = {"format": "ens_grib_npz 1", "model": run.model, "init": run.init.isoformat(),
            "members": run.cfg["members"], "complete": complete, "missing": missing if not complete else [],
            "n_missing": len(missing), "built_utc": dt.datetime.now(UTC).isoformat(timespec="seconds")}
    sizes = []
    parts = [("points", slice(0, P), {
        "id": [p["id"] for p in grid["points"]], "name": [p["name"] for p in grid["points"]],
        "lat": [p["lat"] for p in grid["points"]], "lon": [p["lon"] for p in grid["points"]],
        "cell": [p["cell"] for p in grid["points"]], "cell_lat": [p["cell_lat"] for p in grid["points"]],
        "cell_lon": [p["cell_lon"] for p in grid["points"]], "dist_km": [p["dist_km"] for p in grid["points"]]}),
        ("box", slice(P, None), {
            "cell": [b["cell"] for b in grid["box"]], "lat": [b["lat"] for b in grid["box"]],
            "lon": [b["lon"] for b in grid["box"]]})]
    for (kind, sl, locs), path in zip(parts, paths):
        meta = dict(base, kind=kind, locations=locs, variables=vmeta)
        meta["box_bounds"] = {"lat": BOX["lat"], "lon": BOX["lon"]} if kind == "box" else None
        arrs = {v: np.ascontiguousarray(a[:, :, sl]) for v, a in arrays.items()}
        tmp = path + ".tmp"
        with open(tmp, "wb") as f:
            np.savez_compressed(f, meta=np.array([json.dumps(meta, separators=(",", ":"))]), **arrs)
        os.replace(tmp, path)
        IDX[0].add(os.path.relpath(path, out))
        sizes.append(os.path.getsize(path))
    return sizes


def write_jsonl(out, run, st, arrays, vmeta, missing, complete, path):
    """Debugging layout (points only, old row format, values rounded to 4 decimals)."""
    members = run.cfg["members"]
    P = len(st["grid"]["points"])
    floats = {v: dequant(a[:, :, :P], v) for v, a in arrays.items()}
    rows = []
    for pi, p in enumerate(st["grid"]["points"]):
        vars_out = {v: [[None if not np.isfinite(x) else round(float(x), 4) for x in row] for row in f[:, :, pi]]
                    for v, f in floats.items()}
        steps_out = {v: list(vmeta[v]["steps_min"]) for v in arrays}
        rows.append({"point": p["id"], "name": p["name"], "model": run.model, "init": run.init.isoformat(),
                     "grid": {"lat": p["cell_lat"], "lon": p["cell_lon"], "cell": p["cell"], "dist_km": p["dist_km"]},
                     "members": members, "steps": steps_out, "vars": vars_out,
                     "derived": [v for v in arrays if vmeta[v]["derived"]], "complete": complete,
                     "missing": missing if not complete else []})
    data = gzip.compress(("\n".join(json.dumps(r, separators=(",", ":")) for r in rows) + "\n").encode("utf-8"), 6)
    atomic_write(path, data)
    IDX[0].add(os.path.relpath(path, out))
    return [len(data)]


# ----------------------------------------------------------------------------------------------- lock & points
def acquire_lock(lock):
    for _ in range(2):
        try:
            fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, str(os.getpid()).encode())
            os.close(fd)
            return True
        except FileExistsError:
            if time.time() - os.path.getmtime(lock) > LOCK_STALE_S:
                os.remove(lock)
                continue
            return False
    return False


def convex_hull(P):
    """Counter-clockwise hull (monotone chain) of an (n, 2) array."""
    pts = sorted(set(map(tuple, P.tolist())))

    def cross(o, a, b):
        return (a[0] - o[0]) * (b[1] - o[1]) - (a[1] - o[1]) * (b[0] - o[0])
    lower, upper = [], []
    for p in pts:
        while len(lower) >= 2 and cross(lower[-2], lower[-1], p) <= 0:
            lower.pop()
        lower.append(p)
    for p in reversed(pts):
        while len(upper) >= 2 and cross(upper[-2], upper[-1], p) <= 0:
            upper.pop()
        upper.append(p)
    return np.array(lower[:-1] + upper[:-1])


def inside_domain(clat, clon, lat, lon):
    """Points inside the convex hull of the grid cell centres (equirectangular projection around the grid centre).
    The hull is the domain up to about one cell at the edge."""
    la0, lo0 = float(np.mean(clat)), float(np.mean(clon))
    k = math.cos(math.radians(la0))
    hull = convex_hull(np.stack([(clon - lo0) * k, clat - la0], axis=1))
    px, py = (np.asarray(lon) - lo0) * k, np.asarray(lat) - la0
    inside = np.ones(len(px), dtype=bool)
    for i in range(len(hull)):
        ax, ay = hull[i]
        bx, by = hull[(i + 1) % len(hull)]
        inside &= (bx - ax) * (py - ay) - (by - ay) * (px - ax) >= 0
    return inside, len(hull)


def dwd_active_stations(today):
    """DWD hourly air temperature stations (recent) whose end date is within ACTIVE_DAYS. Returns (total, stations)."""
    raw = fetch_bytes(DWD_TU_URL).decode("latin-1")
    cutoff = (today - dt.timedelta(days=ACTIVE_DAYS)).strftime("%Y%m%d")
    total, out = 0, []
    for line in raw.splitlines()[2:]:
        m = DWD_TU_RE.match(line)
        if not m:
            continue
        total += 1
        sid, von, bis, _, la, lo, name, _ = m.groups()
        if bis < cutoff:
            continue
        out.append({"id": "dwd_" + sid, "name": name.strip(), "lat": float(la), "lon": float(lo),
                    "end": "%s-%s-%s" % (bis[:4], bis[4:6], bis[6:])})
    return total, out


def road_meta_stations():
    """All DWD road weather stations of the repo's metadata (seed first, then the BUFR positions for the rest)."""
    out = {}
    for fn in ("dwd_road_station_seed.json", "dwd_road_station_bufr.json"):
        src = json.load(open(os.path.join(HERE, fn), encoding="utf-8"))["stations"]
        for k, v in src.items():
            if not k or k in out or v.get("lat") is None or v.get("lon") is None:
                continue
            la, lo = float(v["lat"]), float(v["lon"])
            if not (math.isfinite(la) and math.isfinite(lo) and -90 <= la <= 90 and -180 <= lo <= 180):
                continue
            out[k] = {"id": "road_" + k, "name": v.get("name", k), "lat": la, "lon": lo}
    return list(out.values())


def build_points(path, fmt_tmp):
    """Union of: bench100, home stations, the road sample (ens_road_stations.json), all DWD hourly air temperature
    stations active in the last ACTIVE_DAYS days, all DWD road weather stations in the repo metadata.
    Same coordinates within DEDUPE_KM: the first point stays, the others are recorded as aliases. Then per model
    domain (DOMAIN_MODELS, from the grid of the newest run): points outside are dropped for that model and recorded."""
    bench = json.load(open(os.path.join(HERE, "stations_bench100.json"), encoding="utf-8"))
    road_sample = json.load(open(os.path.join(HERE, "ens_road_stations.json"), encoding="utf-8"))["stations"]
    mos = {m["mosmix_id"]: m for m in json.load(open(os.path.join(HERE, "mosmix_stations.json"), encoding="utf-8"))}
    today = dt.datetime.now(UTC).date()
    cand = [{"id": b["id"], "name": b["name"], "lat": b["lat"], "lon": b["lon"], "source": "bench100"} for b in bench]
    cand += [{"id": "home_" + mid, "name": mos[mid]["name"], "lat": mos[mid]["lat"], "lon": mos[mid]["lon"],
              "source": "home"} for mid in HOME_MOSMIX]
    cand += [{"id": "road_" + r["id"], "name": r["name"], "lat": r["lat"], "lon": r["lon"], "source": "road_sample"}
             for r in road_sample]
    total_dwd, dwd = dwd_active_stations(today)
    cand += [dict(s, source="dwd_hourly_t") for s in dwd]
    road = road_meta_stations()
    cand += [dict(s, source="road_meta") for s in road]
    seen_ids, kept, dropped, aliases = set(), [], [], {}
    by_source = {}
    for c in cand:
        if c["id"] in seen_ids:
            continue
        seen_ids.add(c["id"])
        by_source.setdefault(c["source"], [0, 0])[0] += 1
        close = [k for k in kept if abs(k["lat"] - c["lat"]) < 0.01
                 and haversine_km(c["lat"], c["lon"], k["lat"], k["lon"]) < DEDUPE_KM]
        if close:
            dropped.append([c["id"], close[0]["id"]])
            aliases.setdefault(close[0]["id"], []).append(c["id"])
        else:
            kept.append(c)
    # model domains: grid of the newest run that can be read
    domains, dropped_outside = {}, {m: [] for m in DOMAIN_MODELS}
    for m in DOMAIN_MODELS:
        runs = sorted(list_runs(m), key=lambda r: r.init, reverse=True)
        grid = None
        for r in runs[:3]:
            try:
                _, clat, clon = read_icon_grid(r, fmt_tmp)
                grid = (r, clat, clon)
                break
            except Exception as e:  # noqa: BLE001
                log("  grid of %s %s failed: %r" % (m, r.key, e))
        if grid is None:
            raise RuntimeError("no grid for %s" % m)
        r, clat, clon = grid
        inside, nhull = inside_domain(clat, clon, np.array([p["lat"] for p in kept]),
                                      np.array([p["lon"] for p in kept]))
        for p, ok in zip(kept, inside.tolist()):
            if not ok:
                dropped_outside[m].append(p["id"])
        domains[m] = {"run": r.key, "cells": int(len(clat)), "hull_vertices": nhull, "inside": int(inside.sum()),
                      "outside": int((~inside).sum())}
        log("  domain %s (run %s): %d cells, hull %d vertices, %d points inside, %d outside"
            % (m, r.key, len(clat), nhull, int(inside.sum()), int((~inside).sum())))
    points = []
    for p in kept:
        models = [m for m in MODELS if m not in DOMAIN_MODELS or p["id"] not in dropped_outside[m]]
        points.append({"id": p["id"], "name": p["name"], "lat": p["lat"], "lon": p["lon"], "source": p["source"],
                       "models": models})
    for p in kept:
        by_source[p["source"]][1] += 1
    doc = {"note": "Points for fetch_ens_grib.py, built by build_points(): bench100, home stations (HOME_MOSMIX), "
                   "road sample (ens_road_stations.json), DWD hourly air temperature stations active within %d days "
                   "(%s), all road weather stations of dwd_road_station_seed.json / dwd_road_station_bufr.json. "
                   "Points within %g km of an earlier point are dropped (aliases). 'models' = models whose domain "
                   "contains the point (ICON-D2 / ICON-EU: inside the convex hull of the cell centres, GEPS global)."
                   % (ACTIVE_DAYS, DWD_TU_URL, DEDUPE_KM),
           "built": today.isoformat(), "counts": {"candidates_by_source": by_source,
                                                  "dwd_hourly_t_listed": total_dwd, "points": len(points),
                                                  "per_model": {m: sum(1 for p in points if m in p["models"])
                                                                for m in MODELS}},
           "domains": domains, "dropped_outside": dropped_outside, "dropped_duplicates": dropped,
           "aliases": aliases, "points": points}
    atomic_json(path, doc)
    log("points: %d kept, %d dropped as duplicates, per model %s -> %s"
        % (len(points), len(dropped), doc["counts"]["per_model"], path))
    log("candidates by source: %s" % by_source)


def load_points(path):
    return json.load(open(path, encoding="utf-8"))["points"]


def points_for(points, model):
    return [p for p in points if model in p.get("models", [])]


# ----------------------------------------------------------------------------------------------- main loop
class Ctx:
    def __init__(self, a, tmp, points, deadline):
        self.a, self.tmp, self.points, self.deadline = a, tmp, points, deadline
        self.ok_units = 0
        self.failed = 0
        self.listed = []  # runs listed on the server (grid fallback candidates)
        self.bytes = 0
        self.oor = 0
        self.grid = {}  # model -> {"doc": {"points", "box"}, "idx": [...]} (per invocation)

    def expired(self):
        return time.monotonic() > self.deadline

    def limit(self):
        return self.a.max_units is not None and self.ok_units >= self.a.max_units


def work(job, ctx):
    if ctx.expired() or ctx.limit():
        return job, "skip", 0, None
    path = os.path.join(ctx.tmp, hashlib.md5((job.url + str(time.time())).encode()).hexdigest())
    try:
        fetch_to(job.url, path)
        n = os.path.getsize(path)
        data = read_bytes(path)
        os.remove(path)
        res = ctx.pool.submit(decode_bytes, data, job.var, job.member, ctx.grid[job.run.model]["idx"],
                              job.run.cfg["kind"] == "geps").result()
        return job, "ok", n, res
    except Absent:
        return job, "absent", 0, None
    except Exception as e:  # noqa: BLE001 - one unit must not stop the run
        return job, "error", 0, "%s: %r" % (job.url[-60:], e)
    finally:
        if os.path.exists(path):
            os.remove(path)


def ensure_grid(model, run, ctx):
    """Nearest-cell and box-cell lookup for the model, once per invocation (cached per grid and point set)."""
    if model in ctx.grid:
        return
    pts = points_for(ctx.points, model)
    if MODELS[model]["kind"] == "geps":
        doc = geps_grid(pts)
    else:
        # the ICON grid is the same for every run of a model: fall back to other listed runs if this one expired
        cands = [run] + sorted((r for r in ctx.listed if r.model == model and r.listed and r is not run),
                               key=lambda r: r.init, reverse=True)
        for i, cand in enumerate(cands):
            try:
                uuid_, clat, clon = read_icon_grid(cand, ctx.tmp)
                break
            except Exception as e:  # noqa: BLE001 - try the next run's grid
                if i == len(cands) - 1:
                    raise
                log("  grid of %s not readable (%r), trying next run" % (cand.key, e))
        doc = icon_grid(model, uuid_, clat, clon, pts, os.path.join(ctx.a.out_dir, "state", "ens_grib"))
        log("  grid %s: uuidOfHGrid %s, %d cells in box" % (model, uuid_, len(doc["box"])))
    idx = [p["cell"] for p in doc["points"]] + [b["cell"] for b in doc["box"]]
    ctx.grid[model] = {"doc": {"points": doc["points"], "box": doc["box"]}, "idx": idx}


def store_unit(udir, job, res, members):
    """Write one downloaded unit as a quantized npy file (ICON: [1, loc] per member; GEPS: [members, loc])."""
    q = res
    if job.member is not None:
        arr = q[job.member][None, :]
    else:
        dtype = next(iter(q.values())).dtype
        sent = np.iinfo(dtype).min
        arr = np.stack([q.get(m, np.full(len(next(iter(q.values()))), sent, dtype=dtype)) for m in members])
    atomic_npy(os.path.join(udir, job.fname), arr)


def process_run(run, ctx, st, now, fmt):
    """Plan (listed runs only), download the missing units, then write the output when complete or too old."""
    a = ctx.a
    age = run.age_h(now)
    jobs = []
    udir = units_dir(a.out_dir, run)
    if run.listed:
        try:
            ensure_grid(run.model, run, ctx)
        except Exception as e:  # noqa: BLE001
            log("  %s: grid failed: %r" % (run.key, e))
            ctx.failed += 1
            return "retry"
        st["grid"] = ctx.grid[run.model]["doc"]
        if run.cfg["kind"] == "icon":
            exp, jobs = plan_icon(run, a.vars or run.cfg["vars"])
        else:
            exp, jobs = plan_geps(run, a.vars or list(GEPS_MAP.values()))
        for v, steps in exp.items():
            st["expected"][v] = sorted(set(st["expected"].get(v, [])) | set(steps))
        if not exp:
            log("  %s: listing empty (not published yet?)" % run.key)
    os.makedirs(udir, exist_ok=True)
    todo = [j for j in jobs if not os.path.exists(os.path.join(udir, j.fname))]
    log("%s: %d units to fetch (%d planned, age %.1f h)" % (run.key, len(todo), len(jobs), age))
    interrupted = False
    nbytes0 = ctx.bytes
    last_flush = time.monotonic()
    if todo and ctx.grid.get(run.model):
        with ThreadPoolExecutor(max_workers=a.workers) as ex:
            futs = [ex.submit(work, j, ctx) for j in todo]
            for fut in as_completed(futs):
                if fut.cancelled():
                    continue
                job, status, n, res = fut.result()
                if status == "ok":
                    decoded, oor = res
                    store_unit(udir, job, decoded, run.cfg["members"])
                    with _lock:
                        ctx.ok_units += 1
                        ctx.bytes += n
                        ctx.oor += oor
                elif status == "error":
                    ctx.failed += 1
                    log("  FAILED %s" % res)
                elif status == "skip":
                    interrupted = True
                    for f in futs:
                        f.cancel()
                if time.monotonic() - last_flush > 120:
                    save_state(a.out_dir, run, st)
                    last_flush = time.monotonic()
    mx = max([max(ss) for ss in st["expected"].values() if ss] or [0])
    log("  %s: downloaded %.1f MB this call, %d variables, last step %dh" %
        (run.key, (ctx.bytes - nbytes0) / 1e6, len(st["expected"]), mx // 60))
    missing = missing_units(a.out_dir, run, st) if st["expected"] else []
    complete = bool(st["expected"]) and mx >= run.cfg["max_min"] and not missing
    too_old = age > run.cfg["partial_after_h"]
    if complete or (too_old and st["expected"]) or (too_old and not run.listed) or a.force_write:
        if not st["expected"] or st["grid"] is None:
            log("  %s: nothing expected, no output" % run.key)
            if os.path.exists(state_path(a.out_dir, run)):
                os.remove(state_path(a.out_dir, run))
            return "wait"
        arrays, vmeta, missing = assemble(a.out_dir, run, st)
        paths = out_paths(a.out_dir, run, fmt)
        if fmt == "jsonl":
            sizes = write_jsonl(a.out_dir, run, st, arrays, vmeta, missing, complete, paths[0])
        else:
            sizes = write_npz(a.out_dir, run, st, arrays, vmeta, missing, complete, paths)
        try:
            os.remove(state_path(a.out_dir, run))
        except FileNotFoundError:
            pass
        shutil.rmtree(udir, ignore_errors=True)
        log("  %s: wrote %s (%.2f MB, %s, %d missing units)" %
            (run.key, [os.path.basename(p) for p in paths], sum(sizes) / 1e6,
             "complete" if complete else "PARTIAL", len(missing)))
        return "done"
    save_state(a.out_dir, run, st)
    return "interrupted" if interrupted else "wait"


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--out-dir", default=os.path.join(HERE, "..", "..", "..", "road-ice-data"))
    ap.add_argument("--models", default=",".join(MODELS))
    ap.add_argument("--vars", default="", help="comma list of output variables (default: all of a model)")
    ap.add_argument("--points", default=os.path.join(HERE, "ens_grib_points.json"))
    ap.add_argument("--max-minutes", type=float, default=150)
    ap.add_argument("--workers", type=int, default=16, help="parallel downloads")
    ap.add_argument("--decoders", type=int, default=min(8, os.cpu_count() or 2), help="parallel GRIB decoders")
    ap.add_argument("--format", choices=["npz", "jsonl"], default="npz", help="jsonl: points only, debugging")
    ap.add_argument("--max-units", type=int, default=None, help="test flag: stop after N downloaded units")
    ap.add_argument("--only-init", default="", help="test flag: only the run with this init (yyyymmddThh)")
    ap.add_argument("--force-write", action="store_true", help="test flag: write the output of every processed run now")
    ap.add_argument("--build-points", action="store_true")
    a = ap.parse_args()
    a.vars = [v for v in a.vars.split(",") if v]
    if a.build_points:
        build_points(a.points, tempfile.mkdtemp(prefix="ens_grib_pts_"))
        return 0
    a.out_dir = os.path.abspath(a.out_dir)
    IDX[0] = archive_index.WrittenIndex(a.out_dir, "ens_grib")
    lock = os.path.join(tempfile.gettempdir(), "ens_grib_%s.lock" % hashlib.sha1(a.out_dir.encode()).hexdigest()[:12])
    if not acquire_lock(lock):
        log("another run holds the lock (%s); exiting" % lock)
        return 3
    tmp = tempfile.mkdtemp(prefix="ens_grib_")
    try:
        return run_all(a, tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
        try:
            os.remove(lock)
        except OSError:
            pass


def run_all(a, tmp):
    deadline = time.monotonic() + a.max_minutes * 60
    points = load_points(a.points)
    ctx = Ctx(a, tmp, points, deadline)
    ctx.pool = ProcessPoolExecutor(max_workers=a.decoders)
    models = [m for m in a.models.split(",") if m]
    now = dt.datetime.now(UTC)
    runs, listing_failed = [], 0
    for m in models:
        try:
            rs = list_runs(m)
        except Exception as e:  # noqa: BLE001
            log("%s: listing failed: %r" % (m, e))
            listing_failed += 1
            rs = []
        log("%s: %d runs listed on the server" % (m, len(rs)))
        runs += rs
    listed_keys = {r.key for r in runs}
    ctx.listed = [r for r in runs if r.listed]
    # runs that vanished from the server but still have partial state: finish them as partial output
    sdir = os.path.join(a.out_dir, "state", "ens_grib")
    if os.path.isdir(sdir):
        for fn in os.listdir(sdir):
            m = re.match(r"(icon_d2_eps|icon_eu_eps|cmc_geps)_(\d{8}T\d{2})\.json\.gz$", fn)
            if m and m.group(0)[:-8] not in listed_keys and m.group(1) in models:
                init = dt.datetime.strptime(m.group(2), "%Y%m%dT%H").replace(tzinfo=UTC)
                runs.append(Run(m.group(1), init, None, listed=False))
    runs.sort(key=lambda r: (r.init, r.model))  # oldest first: they disappear from the server first
    for run in runs:
        if ctx.expired() or ctx.limit():
            log("stopping: %s" % ("time limit" if ctx.expired() else "--max-units reached"))
            break
        if a.only_init and run.init.strftime("%Y%m%dT%H") != a.only_init:
            continue
        if all(stored(a.out_dir, p) for p in out_paths(a.out_dir, run, a.format)):
            continue
        st = load_state(a.out_dir, run)
        try:
            res = process_run(run, ctx, st, now, a.format)
        except Exception as e:  # noqa: BLE001
            log("%s: FAILED %r" % (run.key, e))
            ctx.failed += 1
            res = "error"
        log("  -> %s %s" % (run.key, res))
    ctx.pool.shutdown(wait=True, cancel_futures=True)
    log("done: %d units downloaded (%.1f MB), %d failed, %d values out of range"
        % (ctx.ok_units, ctx.bytes / 1e6, ctx.failed, ctx.oor))
    IDX[0].prune()
    return 1 if (ctx.failed or listing_failed) else 0


if __name__ == "__main__":
    sys.exit(main())
