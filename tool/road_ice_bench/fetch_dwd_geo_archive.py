#!/usr/bin/env python3
"""Archive short-lived DWD GeoServer products and the NOAA SWPC Kp forecast (stdlib only), hourly in CI.

    py fetch_dwd_geo_archive.py --out DIR [--max-minutes 50] [--poll-seconds 300]

The app shows these products but nobody archives them: the GeoServer keeps vectors for ~2 weeks and the ecwarn
runs for ~2.5 days, SWPC overwrites its files. Workflow: archive_repo/.github/workflows/dwd-geo-archive.yml.
Source: https://maps.dwd.de/geoserver/dwd/ows (DWD Open Data, (c) Deutscher Wetterdienst) and
https://services.swpc.noaa.gov (US government, public domain, "NOAA Space Weather Prediction Center").

PROBE FINDINGS (2026-12-10)
  Autowarn_Vorhersage  WFS vector (Polygon, 60 min motion forecast of NowCastMIX warnings, ~1200 features/day in winter).
                       GeoServer keeps ~14 days of history (TIME dimension in WMS 2026-11-26..now, PT5M, but WFS ignores
                       it). Attribute ID is a monotone sequence (same order as CREATED). Geometry axis order as served:
                       [lat, lon]. Full history 17255 features (~1.2 MB gz), +285 features per 75 min (~70 KB gz).
  Gewitterzellen       WFS vector (Point, NowCastMIX cells), 5-min runs (AUTOWARN_RUNTIME), ~14 days of history. Every run
                       without a cell is represented by ONE placeholder feature at [0,0] ("heartbeat"); real cells have
                       class II (31..46). Point coordinates as served are [lon, lat] (NOT lat,lon like Autowarn).
                       Full history 3833 features (100 KB), 41 real cells in 14 winter days.
  Blitzdichte          Raster (WMS/WCS), NowCastMIX lightning density, generic units 0..127 (non-linear map of 0..3000
                       flashes per 15 min and 100 km2), 5-min steps, TIME dimension 2025-07-02 .. now (PT5M, steps back
                       to 2025-07 are served: a one-off backfill is possible), bbox lat 46.95-54.91, lon 1.74-18.49.
  icon-d2-eps_ecwarn_reg002_fd_sl_{FP,FPW,pVMAX10MgtX}  rasters, 0.02 deg, 1024x720, EPSG:4326, extent lat 43.18-57.64,
                       lon -0.26-20.22. Runs every 3 h (REFERENCE_TIME), hourly TIME steps R+0 .. R+48 h; ~2.5 days of
                       runs online. Values: probability in %.
  icon-eu-eps_ecwarn_reg0125_fd_sl_{FP,FPW,pVMAX10MgtX} rasters, 0.125 deg, extent lat 29.4-70.6, lon -23.6-45.1. Runs every
                       6 h, hourly steps R+0 .. R+120 h. (WMS also lists a style named ...VMAX10M; it is the same layer
                       as pVMAX10MgtX.) All six are WCS coverages "dwd__<layer>" and are discovered from the WCS
                       GetCapabilities, so new ecwarn layers are archived automatically.
  Dimensions: the layer's `time` is the UNION over all runs; per run use subset=time("...") AND
  subset=REFERENCE_TIME("..."). A step outside the run answers 400 (XML ServiceException).
  Per-layer capabilities (13 KB instead of 1 MB): https://maps.dwd.de/geoserver/dwd/<layer>/wms?service=WMS&version=1.3.0&request=GetCapabilities
  WCS 2.0.1 GetCoverage format=image/tiff with geotiff:compression=DEFLATE works: full extent, bytes per step measured:
  D2 FP 14.8 KB (constant/empty field) .. 24.9 KB, D2 FPW 48 KB, D2 pVMAX 23 KB, EU FP 4.7 KB, EU FPW 15 KB, EU pVMAX
  4.6 KB, Blitzdichte 17-19 KB. All <= 200 KB, so the GeoTIFFs are stored AS SERVED (raw values, georeferenced).
  Without compression one D2 step is 1.65 MB and takes ~90 s: always request DEFLATE. A WFS answer without
  Accept-Encoding: gzip is cut off by the server; always send it. Requests are 0.5-2 s (WCS) when the server is calm.
  Kp: noaa-planetary-k-index-forecast.json (~10 KB, 3 h steps, 7 d observed + 3 d predicted) and 3-day-forecast.txt (~3 KB).
  Volume estimate per day: D2 ecwarn 3 layers x 49 steps x 8 runs ~ 1176 files ~ 35 MB, EU ecwarn 3 x 121 x 4 = 1452
  files ~ 12 MB, Blitzdichte 288 x ~18 KB ~ 5 MB (more with thunderstorms), Autowarn ~0.3 MB (winter, storms more),
  storm cells < 0.1 MB, Kp ~ 0.1 MB: about 50 MB/day, ~18 GB/year.

LAYOUT under --out (UTC)
  data/autowarn/YYYY/MM/DD/autowarn_<YYYYMMDDTHHMMZ>.geojson.gz     new features since the last stored file (ID > last), stamp = newest CREATED
  data/storm_cells/YYYY/MM/DD/storm_cells_<stamp>.geojson.gz        new runs since the last file, stamp = newest AUTOWARN_RUNTIME
  data/lightning/YYYY/MM/DD/blitzdichte_<YYYYMMDDTHHMMZ>.tif        one GeoTIFF per 5-min step (valid time)
  data/ecwarn/<layer>/<run YYYYMMDDTHH>/<valid YYYYMMDDTHHMM>.tif   one GeoTIFF per layer, run and step
  data/kp/YYYY/MM/DD/kp_forecast_<stamp>.json.gz, three_day_<stamp>.txt.gz   stamp = fetch time, only when content changed
The vector files are the GeoServer JSON as served plus a top-level key "archive" {"since", "until", ...} that names the
covered interval. They are DELTAS (not snapshots): the first run stores the whole history the server still has, later
files only what is new. Autowarn: files are written only when new warnings exist (a quiet time = no file). Storm cells:
a file is written when real cells are in the new runs, and ONCE when the latest run has no cell any more (heartbeat only),
so "no cells" is recorded without a file every 5 min. The delta approach also catches up after a missed job run (the
server keeps 2 weeks). Raster steps that are missing (job outage) are fetched later as long as the server still has them
(ecwarn: while the run is online; Blitzdichte: up to 24 h back).

An ecwarn run counts as finished only without errors and without unexpected absent steps (ECWARN_ABSENT_OK). Until then
every poll asks for the missing steps again; a run that leaves the server with gaps turns the job red once.

STATE: DIR/state/dwd_geo.json (cursors, hashes, finished and open ecwarn runs) and the written-index state/written_dwd_geo.txt
(a fresh CI runner has no data files, see archive_index.py). Files are write-once, written via .part and renamed.

SCHEDULE inside one invocation (--poll-seconds P, default 300): Gewitterzellen and Blitzdichte every P, Autowarn and ecwarn
every 3P (15 min; ecwarn again after 150 s if the poll failed), Kp once at the start. Loops until --max-minutes (default
50). Exit 1 if a product's last attempt failed for another reason than the server, if it had server errors only but no
success for RED_AFTER (3 h, counted across job runs in the state; before that a ::warning::), or if an ecwarn run was
lost with gaps.
"""
import argparse
import datetime as dt
import gzip
import hashlib
import json
import os
import re
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import archive_index

_gai = socket.getaddrinfo  # force IPv4 (IPv6 is flaky on CI runners)
socket.getaddrinfo = lambda h, p, family=0, *a, **k: _gai(h, p, socket.AF_INET, *a, **k)

UA = "SpreadCast-archive/1.0 " + os.environ.get("ARCHIVE_CONTACT_URL", "github.com/SpreadCast")
GEO = "https://maps.dwd.de/geoserver/dwd/"
OWS = GEO + "ows"
SWPC_KP = "https://services.swpc.noaa.gov/products/noaa-planetary-k-index-forecast.json"
SWPC_3D = "https://services.swpc.noaa.gov/text/3-day-forecast.txt"
TIMEOUT = 120
RETRIES = 4
ECWARN_LEAD_H = {"icon-d2-eps": 48, "icon-eu-eps": 120}  # last hourly step of a run (fallback: from the time dimension)
# Steps of R+0 .. R+lead that a complete run never has (measured 2026-12: D2 hourly without gaps, EU 90 of 121 steps).
# More absent steps mean the server does not serve the whole run yet: it stays open and is asked again.
ECWARN_ABSENT_OK = {"icon-d2-eps": 0, "icon-eu-eps": 31}
BLITZ_STEP = dt.timedelta(minutes=5)
BLITZ_MAX_BACKFILL = 288  # steps (24 h) per poll
WORKERS = 4
ECWARN_RETRY_S = 150  # wait after a failed ecwarn poll (the server's bad phases last minutes)
RED_AFTER = dt.timedelta(hours=3)  # server errors turn the job red only after this time without a success
KEEP_RUNS_DAYS = 10  # finished-run memory

_deadline = [None]
IDX = [None]
STATE = {}
LOST = []  # ecwarn runs that left the server with steps still missing: the job ends red once per run
_state_lock = threading.RLock()
OUT = [None]
ECWARN_MAX_RUNS = 0  # test flag: only the newest N runs per layer


def log(*a):
    print(*a, flush=True)


def expired():
    return _deadline[0] is not None and time.monotonic() > _deadline[0]


class Absent(Exception):
    """The server answered 4xx / a ServiceException: this step does not exist (yet)."""


class ServerTrouble(RuntimeError):
    """Network error, 5xx or incomplete metadata after all retries: usually gone some minutes later."""


def http_get(url):
    """Body bytes (gunzipped). Retries network errors and 5xx, then raises ServerTrouble; 4xx raises Absent."""
    last = None
    for i in range(RETRIES):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
                b = r.read()
                if r.headers.get("Content-Encoding") == "gzip":
                    b = gzip.decompress(b)
                return b
        except urllib.error.HTTPError as e:
            if 400 <= e.code < 500:
                raise Absent("HTTP %d %s" % (e.code, e.read()[:200].decode("utf-8", "replace")))
            last = e
        except Exception as e:  # network errors, timeouts, truncated gzip
            last = e
        time.sleep(3 * (i + 1))
    raise ServerTrouble("GET %s failed: %r" % (url[:150], last))


def gz(raw):
    import io
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=9, mtime=0) as g:
        g.write(raw)
    return buf.getvalue()


def utc(s):
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(dt.timezone.utc)


def iso_ms(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------- state and files
def state_path():
    return os.path.join(OUT[0], "state", "dwd_geo.json")


def load_state():
    p = state_path()
    if os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            STATE.update(json.load(f))


def set_state(key, value):
    with _state_lock:
        STATE[key] = value


def save_state():
    with _state_lock:
        p = state_path()
        os.makedirs(os.path.dirname(p), exist_ok=True)
        tmp = p + ".tmp"
        with open(tmp, "w", encoding="utf-8", newline="\n") as f:
            json.dump(STATE, f, sort_keys=True, indent=1)
            f.write("\n")
        os.replace(tmp, p)


def stored(path):
    return os.path.exists(path) or IDX[0].has(os.path.relpath(path, OUT[0]))


def write_once(path, data):
    """Write-once: .part then rename, recorded in the index. False if it already exists."""
    if stored(path):
        return False
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = "%s.%d.part" % (path, threading.get_ident())
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, path)
    IDX[0].add(os.path.relpath(path, OUT[0]))
    return True


def dated_path(product, prefix, stamp_t, ext):
    """data/<product>/YYYY/MM/DD/<prefix>_<YYYYMMDDTHHMMZ><ext>; a second file in the same minute gets seconds."""
    d = os.path.join(OUT[0], "data", product, stamp_t.strftime("%Y"), stamp_t.strftime("%m"), stamp_t.strftime("%d"))
    p = os.path.join(d, "%s_%s%s" % (prefix, stamp_t.strftime("%Y%m%dT%H%MZ"), ext))
    if stored(p):
        p = os.path.join(d, "%s_%s%s" % (prefix, stamp_t.strftime("%Y%m%dT%H%M%SZ"), ext))
    return p


# ---------------------------------------------------------------- WFS vectors
def wfs(layer, cql=None, sort=None):
    q = {"service": "WFS", "version": "2.0.0", "request": "GetFeature", "typeNames": "dwd:" + layer,
         "outputFormat": "application/json"}
    if cql:
        q["cql_filter"] = cql
    if sort:
        q["sortBy"] = sort
    body = http_get(OWS + "?" + urllib.parse.urlencode(q))
    try:
        doc = json.loads(body)
    except ValueError:
        raise RuntimeError("WFS %s: not JSON: %r" % (layer, body[:120]))
    if not isinstance(doc.get("features"), list):
        raise RuntimeError("WFS %s: no features list" % layer)
    return doc


def store_collection(product, prefix, doc, stamp_t, meta):
    doc = dict(doc)
    doc["archive"] = meta
    raw = json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    p = dated_path(product, prefix, stamp_t, ".geojson.gz")
    write_once(p, gz(raw))
    return p


def poll_autowarn():
    """Autowarn_Vorhersage: all features with ID > last stored ID (first run: the whole server history)."""
    last = STATE.get("autowarn_last_id")
    doc = wfs("Autowarn_Vorhersage", "ID > %d" % last if last is not None else None, "ID")
    fs = doc["features"]
    if not fs:
        log("autowarn: nothing new (last ID %s)" % last)
        return
    ids = [f["properties"]["ID"] for f in fs]
    created = max(f["properties"]["CREATED"] for f in fs)
    p = store_collection("autowarn", "autowarn", doc, utc(created), {
        "id_after": last, "id_max": max(ids), "features": len(fs), "newest_created": created})
    set_state("autowarn_last_id", max(ids))
    save_state()
    log("autowarn: %d new features -> %s" % (len(fs), os.path.relpath(p, OUT[0])))


def real_cell(f):
    g = f.get("geometry") or {}
    c = g.get("coordinates")
    return bool(c) and not (c[0] == 0 and c[1] == 0)


def poll_storm_cells():
    """Gewitterzellen: runs newer than the last seen one. A file when real cells appear, once when they are gone."""
    last = STATE.get("storm_last_runtime")
    doc = wfs("Gewitterzellen", "AUTOWARN_RUNTIME > '%s'" % last if last else None)
    fs = doc["features"]
    if not fs:
        log("storm cells: no new run (last %s)" % last)
        return
    newest = max(f["properties"]["AUTOWARN_RUNTIME"] for f in fs)
    cells_now = any(real_cell(f) for f in fs if f["properties"]["AUTOWARN_RUNTIME"] == newest)
    any_cells = any(real_cell(f) for f in fs)
    first = "storm_cells_now" not in STATE
    if any_cells or STATE.get("storm_cells_now") or first:
        p = store_collection("storm_cells", "storm_cells", doc, utc(newest), {
            "runtime_after": last, "runtime_max": newest, "features": len(fs),
            "real_cells": sum(1 for f in fs if real_cell(f))})
        log("storm cells: %d features (%d real) up to %s -> %s" % (
            len(fs), sum(1 for f in fs if real_cell(f)), newest, os.path.relpath(p, OUT[0])))
    else:
        log("storm cells: %d empty runs up to %s (not stored, still empty)" % (len(fs), newest))
    set_state("storm_last_runtime", newest)
    set_state("storm_cells_now", cells_now)
    save_state()


# ---------------------------------------------------------------- rasters
def layer_dims(layer):
    """(time start, end, step) and the REFERENCE_TIME list of one layer from its own (small) WMS capabilities."""
    xml = http_get(GEO + layer + "/wms?service=WMS&version=1.3.0&request=GetCapabilities").decode("utf-8", "replace")
    dims = {m.group(1).lower(): m.group(2).strip()
            for m in re.finditer(r'<Dimension[^>]*name="(\w+)"[^>]*>([^<]*)</Dimension>', xml)}
    if "time" not in dims:
        raise ServerTrouble("%s: no time dimension in capabilities" % layer)
    t = dims["time"]
    if "/" in t:
        a, b, step = t.split(",")[-1].split("/")  # last range of a list
        t = (utc(a), utc(b), step)
    else:
        v = sorted(utc(x) for x in t.split(","))
        t = (v[0], v[-1], None)
    refs = sorted(utc(x) for x in dims.get("reference_time", "").split(",") if x)
    return t, refs


def get_tif(layer, valid, ref=None):
    """GeoTIFF bytes of one step (full extent, DEFLATE). Raises Absent if the step does not exist."""
    q = [("service", "WCS"), ("version", "2.0.1"), ("request", "GetCoverage"), ("format", "image/tiff"),
         ("geotiff:compression", "DEFLATE"), ("coverageId", "dwd__" + layer),
         ("subset", 'time("%s")' % iso_ms(valid))]
    if ref is not None:
        q.append(("subset", 'REFERENCE_TIME("%s")' % iso_ms(ref)))
    b = http_get(OWS + "?" + urllib.parse.urlencode(q))
    if b[:4] not in (b"MM\x00*", b"II*\x00"):
        raise Absent("not a TIFF: %r" % b[:160])
    return b


def poll_lightning():
    layer = "Blitzdichte"
    (t0, t1, _), _ = layer_dims(layer)
    last = STATE.get("blitz_last")
    first = utc(last) + BLITZ_STEP if last else t1
    steps = []
    t = max(first, t1 - BLITZ_STEP * (BLITZ_MAX_BACKFILL - 1))
    while t <= t1:
        steps.append(t)
        t += BLITZ_STEP
    # The declared time range goes back to 2025-07, but only the last ~24 h hold granules; any other step
    # answers one identical "no granule" fill GeoTIFF (probed 2026-12-10). Fetch that fill once (a step before the
    # declared start) and treat equal answers as absent, so a long job outage never stores fill files.
    fill = None
    try:
        fill = get_tif(layer, t0 - dt.timedelta(days=30))
    except Exception as e:  # noqa: BLE001
        log("lightning: fill reference not available: %s" % str(e)[:100])
    n = 0
    for t in steps:
        if expired():
            break
        p = os.path.join(OUT[0], "data", "lightning", t.strftime("%Y"), t.strftime("%m"), t.strftime("%d"),
                         "blitzdichte_%s.tif" % t.strftime("%Y%m%dT%H%MZ"))
        if not stored(p):
            try:
                b = get_tif(layer, t)
                if fill is not None and b == fill:
                    raise Absent("no-granule fill answer")
            except Absent as e:
                if t == t1:
                    log("lightning: latest step %s not available yet: %s" % (iso(t), str(e)[:100]))
                    break
                log("lightning: step %s absent, skipped: %s" % (iso(t), str(e)[:100]))
                set_state("blitz_last", iso(t))
                continue
            write_once(p, b)
            n += 1
        set_state("blitz_last", iso(t))
    save_state()
    log("lightning: %d new steps (latest on server %s)" % (n, iso(t1)))


def ecwarn_layers():
    """Coverage ids with 'ecwarn' from the WCS GetCapabilities, without the 'dwd__' prefix."""
    xml = http_get(OWS + "?service=WCS&version=2.0.1&request=GetCapabilities").decode("utf-8", "replace")
    names = sorted(set(re.findall(r"<wcs:CoverageId>dwd__([^<]*ecwarn[^<]*)</wcs:CoverageId>", xml)))
    if not names:
        raise RuntimeError("no ecwarn coverage in the WCS capabilities")
    return names


def lead_hours(layer, tend, newest_ref):
    for k, v in ECWARN_LEAD_H.items():
        if layer.startswith(k):
            return v
    return int((tend - newest_ref).total_seconds() // 3600)


def absent_ok(layer):
    """Absent steps of a complete run; None = unknown model, any number is accepted."""
    return next((v for k, v in ECWARN_ABSENT_OK.items() if layer.startswith(k)), None)


def poll_ecwarn():
    with _state_lock:
        done = STATE.setdefault("ecwarn_done", {})
        open_runs = STATE.setdefault("ecwarn_open", {})  # layer -> runs begun but not complete
    errors = []
    hard = False  # an error that is not the server's
    for layer in ecwarn_layers():
        try:
            (_, tend, _), refs = layer_dims(layer)
            if not refs:
                raise ServerTrouble("no REFERENCE_TIME values")
            lead = lead_hours(layer, tend, refs[-1])
            finished = set(done.get(layer, []))
            pending = set(open_runs.get(layer, []))
            for key in sorted(k for k in pending if k < refs[0].strftime("%Y%m%dT%H")):
                pending.discard(key)
                LOST.append("%s %s" % (layer, key))
                log("::error::ecwarn %s run %s left the server with steps missing" % (layer, key))
            for ref in (refs[-ECWARN_MAX_RUNS:] if ECWARN_MAX_RUNS else refs):
                key = ref.strftime("%Y%m%dT%H")
                if key in finished or expired():
                    continue
                newest = ref == refs[-1]
                last_t = ref + dt.timedelta(hours=lead)
                try:  # run complete when its last step exists
                    get_tif(layer, last_t, ref)
                    complete = True
                except Absent:
                    complete = False
                if not complete and newest:
                    log("ecwarn %s run %s: not complete yet (step +%dh missing)" % (layer, key, lead))
                    continue
                n, absent, err, hard_err = fetch_run(layer, ref, lead)
                log("ecwarn %s run %s: %d new files, %d steps absent%s" % (layer, key, n, absent,
                                                                           ", %d errors" % err if err else ""))
                ok = absent_ok(layer)
                gap = ok is not None and absent > ok
                if err:
                    hard = hard or hard_err > 0
                    errors.append("%s %s: %d errors" % (layer, key, err))
                elif gap:
                    log("::warning::ecwarn %s run %s: %d steps absent, expected %d; run stays open" % (
                        layer, key, absent, ok))
                if err or gap or expired():
                    pending.add(key)
                else:
                    pending.discard(key)
                    finished.add(key)
            cutoff = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=KEEP_RUNS_DAYS)).strftime("%Y%m%dT%H")
            with _state_lock:
                done[layer] = sorted(k for k in finished if k >= cutoff)
                open_runs[layer] = sorted(pending)
            save_state()
        except Exception as e:
            hard = hard or not isinstance(e, ServerTrouble)
            errors.append("%s: %r" % (layer, e))
            log("ecwarn %s failed: %r" % (layer, e))
    if errors:
        raise (RuntimeError if hard else ServerTrouble)("; ".join(errors)[:300])


def fetch_run(layer, ref, lead):
    rk = ref.strftime("%Y%m%dT%H")
    cnt = {"n": 0, "absent": 0, "err": 0, "hard": 0}
    lock = threading.Lock()

    def one(h):
        if expired():
            return
        valid = ref + dt.timedelta(hours=h)
        p = os.path.join(OUT[0], "data", "ecwarn", layer, rk, valid.strftime("%Y%m%dT%H%M") + ".tif")
        if stored(p):
            return
        try:
            b = get_tif(layer, valid, ref)
            if write_once(p, b):
                with lock:
                    cnt["n"] += 1
        except Absent:
            with lock:
                cnt["absent"] += 1
        except Exception as e:
            with lock:
                cnt["err"] += 1
                cnt["hard"] += not isinstance(e, ServerTrouble)
            log("  ecwarn %s %s +%dh: %r" % (layer, rk, h, e))
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        list(ex.map(one, range(lead + 1)))
    return cnt["n"], cnt["absent"], cnt["err"], cnt["hard"]


# ---------------------------------------------------------------- Kp
def poll_kp():
    now = dt.datetime.now(dt.timezone.utc)
    with _state_lock:
        hashes = STATE.setdefault("kp_sha", {})
    errors = []
    hard = False
    for name, url, prefix, ext, check in (
            ("json", SWPC_KP, "kp_forecast", ".json.gz", lambda b: isinstance(json.loads(b), list)),
            ("text", SWPC_3D, "three_day", ".txt.gz", lambda b: len(b) > 100)):
        try:
            b = http_get(url)
            if not check(b):
                raise RuntimeError("unexpected content")
            h = hashlib.sha256(b).hexdigest()
            if hashes.get(name) == h:
                log("kp %s: unchanged" % name)
                continue
            p = dated_path("kp", prefix, now, ext)
            write_once(p, gz(b))
            with _state_lock:
                hashes[name] = h
            save_state()
            log("kp %s: changed -> %s" % (name, os.path.relpath(p, OUT[0])))
        except Exception as e:
            hard = hard or not isinstance(e, ServerTrouble)
            errors.append("%s: %r" % (name, e))
            log("kp %s failed: %r" % (name, e))
    if errors:
        raise (RuntimeError if hard else ServerTrouble)("; ".join(errors))


# ---------------------------------------------------------------- main loop
def red_products(status, now):
    """Products that turn the job red. status: True ok, "server" = ServerTrouble, False = other error, None = the first
    attempt did not end in time (slow server). Keeps STATE["trouble_since"] (product -> first job run without success)."""
    red = []
    with _state_lock:
        since = STATE.setdefault("trouble_since", {})
        for k, v in status.items():
            if v is True:
                since.pop(k, None)
                continue
            t = utc(since.setdefault(k, iso(now)))
            if v is False or now - t >= RED_AFTER:
                red.append(k)
            else:
                log("::warning::%s: server trouble since %s, retried in the next run" % (k, iso(t)))
    save_state()
    return red


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--max-minutes", type=float, default=50)
    ap.add_argument("--poll-seconds", type=float, default=300,
                    help="interval of the storm cell and lightning polls; autowarn and ecwarn use 3x (test flag)")
    ap.add_argument("--ecwarn-max-runs", type=int, default=0, help="test flag: only the newest N ecwarn runs per layer")
    a = ap.parse_args()
    global ECWARN_MAX_RUNS
    ECWARN_MAX_RUNS = a.ecwarn_max_runs
    OUT[0] = a.out
    os.makedirs(os.path.join(a.out, "state"), exist_ok=True)
    _deadline[0] = time.monotonic() + a.max_minutes * 60
    IDX[0] = archive_index.WrittenIndex(a.out, "dwd_geo")
    load_state()
    p = a.poll_seconds
    # name -> [function, interval seconds (None = once), next due]; ecwarn runs in its own thread because a run takes
    # minutes (hundreds of rasters) and must not delay the 5-min polls
    tasks = {
        "kp": [poll_kp, None, 0.0],
        "storm_cells": [poll_storm_cells, p, 0.0],
        "lightning": [poll_lightning, p, 0.0],
        "autowarn": [poll_autowarn, 3 * p, 0.0],
    }
    status = {k: None for k in list(tasks) + ["ecwarn"]}  # last attempt, values see red_products
    log("dwd-geo archive: out=%s poll=%ds max=%.0f min contact=%s" % (a.out, p, a.max_minutes, UA.split(" ", 1)[1]))

    def run_task(k, fn):
        try:
            fn()
            status[k] = True
        except Exception as e:
            status[k] = "server" if isinstance(e, ServerTrouble) else False
            log("PRODUCT %s FAILED: %r" % (k, e))

    def ecwarn_loop():
        while not expired():
            run_task("ecwarn", poll_ecwarn)
            end = time.monotonic() + (3 * p if status["ecwarn"] is True else min(ECWARN_RETRY_S, 3 * p))
            while time.monotonic() < end and not expired():
                time.sleep(min(1.0, max(0.0, end - time.monotonic())))
    th = threading.Thread(target=ecwarn_loop, daemon=True)
    th.start()
    while True:
        now = time.monotonic()
        for k in [k for k, t in tasks.items() if t[2] is not None and t[2] <= now]:
            if expired():
                break
            run_task(k, tasks[k][0])
            tasks[k][2] = None if tasks[k][1] is None else time.monotonic() + tasks[k][1]
        nxt = [t[2] for t in tasks.values() if t[2] is not None]
        if expired() or not nxt or min(nxt) > _deadline[0]:
            break
        wait = min(nxt) - time.monotonic()
        if wait > 0:
            time.sleep(wait)
    while time.monotonic() < _deadline[0] and th.is_alive():  # let ecwarn use the remaining time
        time.sleep(1)
    th.join(timeout=180)  # in-flight requests finish; no new ones start after the deadline
    IDX[0].prune()
    bad = red_products(status, dt.datetime.now(dt.timezone.utc))
    log("done: %s" % ", ".join("%s=%s" % (k, {True: "ok", False: "FAILED", "server": "SERVER TROUBLE", None: "never ended"}[v]) for k, v in status.items()))
    if LOST:
        log("ecwarn runs lost with gaps: %s" % ", ".join(LOST))
    return 1 if bad or LOST else 0


if __name__ == "__main__":
    sys.exit(main())
