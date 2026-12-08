#!/usr/bin/env py
"""Archive collector for the ensemble GRIB fields of three models, as point series, straight from the national
servers (no Open-Meteo). Every run is archived, one output file per run. See ens_grib_archive.md.

  py fetch_ens_grib.py --out-dir DIR [--models icon_d2_eps,icon_eu_eps,cmc_geps] [--max-minutes 150] [--workers 16]
                       [--decoders 8] [--vars T_2M,TOT_PREC] [--max-units N] [--only-init yyyymmddThh] [--points FILE]
  (--max-units and --only-init are test flags; a capped call can overshoot by a few units already in flight.)
  py fetch_ens_grib.py --build-points          # (re)writes ens_grib_points.json from the station files

Sources:
  icon_d2_eps  https://opendata.dwd.de/weather/nwp/v1/m/icon-d2-eps/p/<VAR>/r/<run>/e/<mm>/s/PT<hhh>H<mm>M.grib2
               8 runs/day (every 3 h), members 01..20, 0..48 h, hourly steps only (the 15-min files are skipped).
               Native ICON icosahedral grid (CLAT/CLON, same uuidOfHGrid as the data).
  icon_eu_eps  same layout with icon-eu-eps: 4 runs/day (00/06/12/18), members 01..40, 0..120 h.
  cmc_geps     https://dd.weather.gc.ca/<YYYYMMDD>/WXO-DD/ensemble/geps/grib2/raw/<hh>/<hhh>/
               CMC_geps-raw_<VAR>_latlon0p5x0p5_<YYYYMMDDhh>_P<hhh>_allmbrs.grib2
               runs 00/12, one file per variable and step with all 21 members (member 0 = control), 0.5 deg grid.
Not archived here (permanent archives exist elsewhere): ICON-EPS global, ECMWF IFS ENS, GEFS, AIFS.

Variables, output names and DWD / MSC names: see VARS_ICON / GEPS_MAP below and ens_grib_archive.md.
Missing in a model (skipped, documented in the doc): ICON-EU has no TD_2M, CLCL, RELHUM_2M, H_SNOW; GEPS has no
VMAX_10M, CLCL, LPI..; T_SO, W_SO, W_SO_ICE have no files on the server (directories empty).

Output (--out-dir DIR, used by CI):
  DIR/data/ens_grib/<model>/YYYY/MM/DD/<model>_<init yyyymmddThh>.jsonl.gz   one file per run (DD = init day, UTC),
      one JSON row per point: {"point","name","model","init","grid":{"lat","lon","cell","dist_km"},"members":[..],
      "steps":{VAR:[minutes since init]},"vars":{VAR:[member][step] values},"derived":[..],"complete":bool,"missing":[..]}
      Values: K, Pa, m/s, %, mm (TOT_PREC/SNOW_*/WEASD are ACCUMULATED since init, except WEASD = state and
      H_SNOW = state), rounded per variable (see DECIMALS). null = not available. "missing" entries are
      "VAR|step|member" (member -1 = all members of a GEPS file), listed for partial runs only.
  DIR/state/ens_grib/<model>_<init>.json.gz   partial state of a run (resume across invocations; deleted when the
      output is written). DIR/state/ens_grib/grid_<model>_<hash>.json   nearest-cell cache per grid and point set.

Resume: a unit (VAR, step, member) is downloaded once; its point values are kept in the state, so a re-run only
fetches what is still missing. A run is written as complete when all listed units are present and the last step
is reached. A run that is older than its partial_after_h (close to the server retention, ~24 h) is written as
partial with the missing list, then never touched again. A run that is still listed but not finished is kept.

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
LOCK_STALE_S = 2 * 3600
STEP_RE = re.compile(r"PT(\d{3})H(\d{2})M\.grib2$")
GEPS_RE = re.compile(r"CMC_geps-raw_(.+?)_latlon0p5x0p5_\d{10}_P\d{3}_allmbrs\.grib2$")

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
# decimals per variable (values are rounded before they are written)
DECIMALS = {"T_2M": 2, "TD_2M": 2, "T_G": 2, "TOT_PREC": 2, "SNOW_GSP": 2, "SNOW_CON": 2, "WEASD": 2,
            "U_10M": 1, "V_10M": 1, "VMAX_10M": 1, "CLCT": 0, "CLCL": 0, "RELHUM_2M": 1, "PMSL": 0,
            "H_SNOW": 3, "LPI": 2, "LPI_MAX": 2, "UH_MAX": 1, "CEILING": 0, "SDI_2": 2,
            "CAPE_ML": 1, "DBZ_CMAX": 1, "W_CTMAX": 2}
# home stations, by MOSMIX id in mosmix_stations.json (coordinates from there)
HOME_MOSMIX = ["10536", "10544", "L595", "P025", "10658", "N3729", "P022", "L592"]
DEDUPE_KM = 1.0
_lock = threading.Lock()  # counters
_ec_lock = threading.Lock()  # eccodes calls


def log(*a):
    print(*a, flush=True)


class Absent(Exception):
    """HTTP 404: the file is not (yet) on the server."""


# ----------------------------------------------------------------------------------------------- network
def fetch_text(url, tries=5):
    back, err = 2.0, None
    for _ in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise Absent(url)
            err = e
        except (urllib.error.URLError, OSError) as e:
            err = e
        time.sleep(back)
        back *= 2
    raise RuntimeError("GET failed %s: %r" % (url, err))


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
        today = dt.datetime.now(UTC).date()
        for d in (today - dt.timedelta(days=1), today):
            for hh in ("00", "12"):
                base = GEPS % (d.strftime("%Y%m%d"), hh)
                if list_dir(base) is not None:
                    init = dt.datetime(d.year, d.month, d.day, int(hh), tzinfo=UTC)
                    runs.append(Run(model, init, base))
    return runs


def plan_icon(run, want_vars):
    """(expected {var: [(minute, fname)]}, jobs) from the listings of member 01 of every variable."""
    base, rq = run.base[0], run.base[1]
    cfg = run.cfg
    expected, jobs = {}, []
    names_by_var = {}

    def one(v):
        return v, list_dir("%s/%s/r/%s/e/01/s/" % (base, v, urllib.parse.quote(rq)))

    with ThreadPoolExecutor(max_workers=8) as ex:
        for v, names in ex.map(one, want_vars):
            steps = []
            for n in names or []:
                m = STEP_RE.match(n)
                # full hours only: the HH:00 files cover the whole hour (VMAX_10M stepRange "1-2", type max;
                # TOT_PREC accumulated since init), so the 15-min files (~60 % of the D2 download) add nothing hourly
                if m and m.group(2) == "00" and int(m.group(1)) * 60 <= cfg["max_min"]:
                    steps.append((int(m.group(1)) * 60 + int(m.group(2)), n))
            if steps:
                names_by_var[v] = sorted(steps)
    for v, steps in names_by_var.items():
        expected[v] = [s for s, _ in steps]
        for mem in cfg["members"]:
            for minute, n in steps:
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
    return expected, jobs


class Job:
    def __init__(self, run, var, minute, member, url):
        self.run, self.var, self.minute, self.member, self.url = run, var, minute, member, url

    @property
    def unit(self):
        return "%s|%d" % (self.var, self.minute)


# ----------------------------------------------------------------------------------------------- decoding
def rnd(v, dec):
    return round(float(v), dec) if math.isfinite(float(v)) else None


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


def decode_bytes(data, var, member, idx, geps):
    """{member: [value per point]} for every message of a file's bytes. Runs in a worker PROCESS (see work()):
    eccodes is not thread-safe (concurrent use crashed the interpreter in its flex parser), and decoding a
    JPEG-packed field takes ~40-80 ms, so decoding runs in parallel processes while downloads use threads."""
    out = {}
    dec = DECIMALS.get(var, 2)
    arr_idx = np.asarray(idx, dtype=np.int64)
    for msg in grib_messages(data):
        gid = ec.codes_new_from_message(msg)
        try:
            mem = int(ec.codes_get(gid, "perturbationNumber")) if geps else member
            vals = np.asarray(ec.codes_get_array(gid, "values"))
            sel = np.round(vals[arr_idx], dec)
            out[mem] = [None if not np.isfinite(x) else float(x) for x in sel.tolist()]
        finally:
            ec.codes_release(gid)
    if not out:
        raise ValueError("no GRIB message")
    return out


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


def unit_xyz(lat, lon):
    la, lo = np.radians(lat), np.radians(lon)
    return np.stack([np.cos(la) * np.cos(lo), np.cos(la) * np.sin(lo), np.sin(la)], axis=-1)


def haversine_km(la1, lo1, la2, lo2):
    la1, lo1, la2, lo2 = map(math.radians, (la1, lo1, la2, lo2))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371.0 * math.asin(min(1.0, math.sqrt(h)))


def icon_grid(model, uuid_, clat, clon, points, state_dir):
    """Nearest ICON cell per point (3-D unit vector, once per grid and point set; cached in state)."""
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
        res.append({"cell": i, "lat": round(float(clat[i]), 5), "lon": round(float(clon[i]), 5),
                    "dist_km": round(haversine_km(p["lat"], p["lon"], float(clat[i]), float(clon[i])), 2)})
    doc = {"grid_uuid": uuid_, "points_hash": ph, "cells": res}
    atomic_json(cache, doc)
    return doc


def geps_grid(points):
    res = []
    for p in points:
        j = int(round((p["lat"] + 90.0) / 0.5))
        i = int(round((p["lon"] % 360.0) / 0.5)) % 720
        j = min(max(j, 0), 360)
        la, lo = -90.0 + 0.5 * j, 0.5 * i
        res.append({"cell": j * 720 + i, "lat": la, "lon": lo,
                    "dist_km": round(haversine_km(p["lat"], p["lon"], la, lo), 2)})
    return res


# ----------------------------------------------------------------------------------------------- state & output
def atomic_write(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, path)


def atomic_json(path, doc):
    atomic_write(path, json.dumps(doc, separators=(",", ":")).encode("utf-8"))


def state_path(out, run):
    return os.path.join(out, "state", "ens_grib", run.key + ".json.gz")


def load_state(out, run):
    p = state_path(out, run)
    if os.path.exists(p):
        with gzip.open(p, "rb") as f:
            return json.loads(f.read().decode("utf-8"))
    return {"v": 1, "model": run.model, "init": run.init.isoformat(), "expected": {}, "units": {}, "absent": []}


def save_state(out, run, st):
    atomic_write(state_path(out, run), gzip.compress(json.dumps(st, separators=(",", ":")).encode(), 6))


def out_path(out, run):
    return os.path.join(out, "data", "ens_grib", run.model, run.init.strftime("%Y/%m/%d"),
                        "%s.jsonl.gz" % run.key)


IDX = [None]  # archive_index.WrittenIndex (DIR/state/), set in main()


def stored(out, p):
    """Already archived: the file exists, or it is in the written-index (a fresh CI runner has no data files)."""
    return os.path.exists(p) or IDX[0].has(os.path.relpath(p, out))


def dewpoint_K(t, rh):
    """Magnus (over water) dew point in K from T in K and RH in %."""
    tc = t - 273.15
    g = math.log(rh / 100.0) + 17.62 * tc / (243.12 + tc)
    return 243.12 * g / (17.62 - g) + 273.15


def build_rows(run, st, points):
    """One row per point. Units are looked up in the state; a missing unit gives null."""
    expected = st["expected"]
    members = run.cfg["members"]
    grid = st["grid_meta"]
    missing = []
    for v, steps in expected.items():
        for s in steps:
            have = st["units"].get("%s|%d" % (v, s), {})
            if run.cfg["kind"] == "geps":
                if not have:
                    missing.append("%s|%d|-1" % (v, s))
            else:
                missing += ["%s|%d|%d" % (v, s, m) for m in members if str(m) not in have]
    complete = not missing and bool(expected)
    rows = []
    for pi, p in enumerate(points):
        vars_out = {}
        for v, steps in expected.items():
            vars_out[v] = [[st["units"].get("%s|%d" % (v, s), {}).get(str(m), [None] * len(points))[pi]
                            for s in steps] for m in members]
        derived, steps_out = [], {v: list(s) for v, s in expected.items()}
        if run.cfg["kind"] == "geps" and "T_2M" in expected and "RELHUM_2M" in expected:
            # TD_2M is derived for GEPS (no dew point in the files): Magnus over water, on the T_2M step grid
            ts, rh = expected["T_2M"], expected["RELHUM_2M"]
            vars_out["TD_2M"] = []
            for mi in range(len(members)):
                row = []
                for si, s in enumerate(ts):
                    t = vars_out["T_2M"][mi][si]
                    r = vars_out["RELHUM_2M"][mi][rh.index(s)] if s in rh else None
                    row.append(None if t is None or not r or r <= 0 else round(dewpoint_K(t, r), 2))
                vars_out["TD_2M"].append(row)
            steps_out["TD_2M"] = list(ts)
            derived.append("TD_2M")
        g = grid[pi]
        rows.append({"point": p["id"], "name": p["name"], "model": run.model, "init": run.init.isoformat(),
                     "grid": {"lat": g["lat"], "lon": g["lon"], "cell": g["cell"], "dist_km": g["dist_km"]},
                     "members": members, "steps": steps_out, "vars": vars_out, "derived": derived,
                     "complete": complete, "missing": missing if not complete else []})
    return rows


def write_output(out, run, st, points):
    rows = build_rows(run, st, points)
    lines = [json.dumps(r, separators=(",", ":")) for r in rows]
    data = gzip.compress(("\n".join(lines) + "\n").encode("utf-8"), 6)
    atomic_write(out_path(out, run), data)
    IDX[0].add(os.path.relpath(out_path(out, run), out))
    return len(data)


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


def build_points(path):
    """Union of bench100 + road sample + home stations, deduplicated within DEDUPE_KM (first one wins)."""
    bench = json.load(open(os.path.join(HERE, "stations_bench100.json"), encoding="utf-8"))
    road = json.load(open(os.path.join(HERE, "ens_road_stations.json"), encoding="utf-8"))["stations"]
    mos = {m["mosmix_id"]: m for m in json.load(open(os.path.join(HERE, "mosmix_stations.json"), encoding="utf-8"))}
    cand = [{"id": b["id"], "name": b["name"], "lat": b["lat"], "lon": b["lon"], "source": "bench100"} for b in bench]
    cand += [{"id": "home_" + mid, "name": mos[mid]["name"], "lat": mos[mid]["lat"], "lon": mos[mid]["lon"],
              "source": "home"} for mid in HOME_MOSMIX]
    cand += [{"id": "road_" + r["id"], "name": r["name"], "lat": r["lat"], "lon": r["lon"], "source": "road"}
             for r in road]
    kept, dropped = [], []
    for c in cand:
        close = [k for k in kept if haversine_km(c["lat"], c["lon"], k["lat"], k["lon"]) < DEDUPE_KM]
        (dropped.append((c["id"], close[0]["id"])) if close else kept.append(c))
    doc = {"note": "Points for fetch_ens_grib.py, built by build_points() from stations_bench100.json, "
                   "ens_road_stations.json and the home stations in mosmix_stations.json (HOME_MOSMIX). "
                   "Points closer than %g km to an earlier point are dropped." % DEDUPE_KM,
           "built": dt.datetime.now(UTC).date().isoformat(), "dropped": dropped, "points": kept}
    atomic_json(path, doc)
    log("points: %d kept, %d dropped as duplicates -> %s" % (len(kept), len(dropped), path))


def load_points(path):
    return json.load(open(path, encoding="utf-8"))["points"]


# ----------------------------------------------------------------------------------------------- main loop
class Ctx:
    def __init__(self, a, tmp, points, deadline):
        self.a, self.tmp, self.points, self.deadline = a, tmp, points, deadline
        self.ok_units = 0
        self.failed = 0
        self.bytes = 0
        self.grid = {}  # model -> list of point grid dicts (per invocation)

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
    """Nearest-cell lookup for the model, once per invocation (ICON: CLAT/CLON of this run, checked per grid)."""
    if model in ctx.grid:
        return
    if MODELS[model]["kind"] == "geps":
        meta = geps_grid(ctx.points)
    else:
        base, rq = run.base
        q = urllib.parse.quote(rq)
        uuid_, clat = read_field("%s/CLAT/r/%s/e/01/s/PT000H00M.grib2" % (base, q), ctx.tmp)
        uuid2, clon = read_field("%s/CLON/r/%s/e/01/s/PT000H00M.grib2" % (base, q), ctx.tmp)
        if uuid_ != uuid2:
            raise RuntimeError("CLAT and CLON are on different grids")
        meta = icon_grid(model, uuid_, clat, clon, ctx.points, os.path.join(ctx.a.out_dir, "state", "ens_grib"))["cells"]
        log("  grid %s: uuidOfHGrid %s" % (model, uuid_))
    ctx.grid[model] = {"idx": [g["cell"] for g in meta], "meta": meta}


def process_run(run, ctx, st, now):
    """Plan (listed runs only), download the missing units, then write the output when complete or too old."""
    a = ctx.a
    age = run.age_h(now)
    jobs = []
    if run.listed:
        try:
            ensure_grid(run.model, run, ctx)
        except Exception as e:  # noqa: BLE001
            log("  %s: grid failed: %r" % (run.key, e))
            ctx.failed += 1
            return "retry"
        st["grid_meta"] = ctx.grid[run.model]["meta"]
        if run.cfg["kind"] == "icon":
            exp, jobs = plan_icon(run, a.vars or run.cfg["vars"])
        else:
            exp, jobs = plan_geps(run, a.vars or list(GEPS_MAP.values()))
        for v, steps in exp.items():
            st["expected"][v] = sorted(set(st["expected"].get(v, [])) | set(steps))
        if not exp:
            log("  %s: listing empty (not published yet?)" % run.key)
    # ICON: one URL per (var, step, member); GEPS: one URL per (var, step) with all members
    todo = []
    for j in jobs:
        have = st["units"].get(j.unit, {})
        if (run.cfg["kind"] == "geps" and not have) or (run.cfg["kind"] != "geps" and str(j.member) not in have):
            todo.append(j)
    log("%s: %d units to fetch (%d planned, age %.1f h)" % (run.key, len(todo), len(jobs), age))
    interrupted = False
    nbytes0 = ctx.bytes
    last_flush = time.monotonic()
    if todo:
        with ThreadPoolExecutor(max_workers=a.workers) as ex:
            futs = [ex.submit(work, j, ctx) for j in todo]
            for fut in as_completed(futs):
                if fut.cancelled():
                    continue
                job, status, n, res = fut.result()
                if status == "ok":
                    with _lock:
                        ctx.ok_units += 1
                        ctx.bytes += n
                    for mem, vals in res.items():
                        st["units"].setdefault(job.unit, {})[str(mem)] = vals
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
    per_unit = 1 if run.cfg["kind"] == "geps" else len(run.cfg["members"])
    complete = bool(st["expected"]) and mx >= run.cfg["max_min"] and all(
        len(st["units"].get("%s|%d" % (v, s), {})) >= per_unit for v, ss in st["expected"].items() for s in ss)
    too_old = age > run.cfg["partial_after_h"]
    if complete or (too_old and st["expected"]) or (too_old and not run.listed):
        if not st["expected"]:
            log("  %s: nothing expected, no output" % run.key)
            if os.path.exists(state_path(a.out_dir, run)):
                os.remove(state_path(a.out_dir, run))
            return "wait"
        size = write_output(a.out_dir, run, st, ctx.points)
        try:
            os.remove(state_path(a.out_dir, run))
        except FileNotFoundError:
            pass
        log("  %s: wrote %s (%.2f MB, %s)" % (run.key, out_path(a.out_dir, run), size / 1e6,
                                             "complete" if complete else "PARTIAL"))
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
    ap.add_argument("--max-units", type=int, default=None, help="test flag: stop after N downloaded units")
    ap.add_argument("--only-init", default="", help="test flag: only the run with this init (yyyymmddThh)")
    ap.add_argument("--build-points", action="store_true")
    a = ap.parse_args()
    a.vars = [v for v in a.vars.split(",") if v]
    if a.build_points:
        build_points(a.points)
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
    # runs that vanished from the server but still have partial state: finish them as partial output
    sdir = os.path.join(a.out_dir, "state", "ens_grib")
    if os.path.isdir(sdir):
        for fn in os.listdir(sdir):
            m = re.match(r"(icon_d2_eps|icon_eu_eps|cmc_geps)_(\d{8}T\d{2})\.json\.gz$", fn)
            if m and m.group(0)[:-8] not in listed_keys and m.group(1) in models:
                init = dt.datetime.strptime(m.group(2), "%Y%m%dT%H").replace(tzinfo=UTC)
                runs.append(Run(m.group(1), init, None, listed=False))
    runs.sort(key=lambda r: (r.init, r.model))  # oldest first: they disappear from the server first
    rc = 0
    for run in runs:
        if ctx.expired() or ctx.limit():
            log("stopping: %s" % ("time limit" if ctx.expired() else "--max-units reached"))
            break
        if a.only_init and run.init.strftime("%Y%m%dT%H") != a.only_init:
            continue
        if stored(a.out_dir, out_path(a.out_dir, run)):
            continue
        st = load_state(a.out_dir, run)
        try:
            res = process_run(run, ctx, st, now)
        except Exception as e:  # noqa: BLE001
            log("%s: FAILED %r" % (run.key, e))
            ctx.failed += 1
            res = "error"
        log("  -> %s %s" % (run.key, res))
    ctx.pool.shutdown(wait=True, cancel_futures=True)
    log("done: %d units downloaded (%.1f MB), %d failed" % (ctx.ok_units, ctx.bytes / 1e6, ctx.failed))
    IDX[0].prune()
    if ctx.failed or listing_failed:
        rc = 1
    return rc


if __name__ == "__main__":
    sys.exit(main())
