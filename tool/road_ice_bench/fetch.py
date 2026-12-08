#!/usr/bin/env python3
"""Fetch DWD 10-min station observations + Open-Meteo previous-runs forecasts
and write a normalized hourly dataset (one jsonl per station).

Run:  py tool/road_ice_bench/fetch.py [--refresh-dwd] [--stations 05371,01526]
Standard library only (the project has neither package:http nor package:archive).
See README.md in this folder.
"""
import datetime as dt
import http.client
import io
import json
import random
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(os.environ.get("LOCALAPPDATA", os.path.expanduser("~")),
                    "WeatherEnsemble", "road_ice_bench")
RAW = os.path.join(ROOT, "raw")
OUT = os.path.join(ROOT, "dataset")

DWD = "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/10_minutes"
PREV_API = "https://previous-runs-api.open-meteo.com/v1/forecast"
HIST_API = "https://historical-forecast-api.open-meteo.com/v1/forecast"

MODELS = ["icon_d2", "ecmwf_ifs025"]
# output key -> Open-Meteo variable
VARS = {
    "t2m": "temperature_2m", "td": "dew_point_2m", "rh": "relative_humidity_2m",
    "wind": "wind_speed_10m", "cloud": "cloud_cover", "cloud_low": "cloud_cover_low",
    "cloud_mid": "cloud_cover_mid", "cloud_high": "cloud_cover_high",
    "sw": "shortwave_radiation", "precip": "precipitation", "rain": "rain",
    "snowfall": "snowfall", "snow_depth": "snow_depth",
    "skin": "soil_temperature_0cm", "weather_code": "weather_code",
}
CHUNK_DAYS = 40

today = dt.datetime.now(dt.timezone.utc).date()
yesterday = today - dt.timedelta(days=1)
PERIODS = [(dt.date(2025, 11, 1), dt.date(2026, 3, 31)),
           (dt.date(2026, 11, 1), yesterday)]
PERIODS = [(a, min(b, yesterday)) for a, b in PERIODS if a <= yesterday]

DWD_WORKERS = 6        # parallel downloads from opendata.dwd.de
OM_WORKERS = 4         # parallel Open-Meteo requests
OM_MAX_PER_SEC = 8.0   # overall Open-Meteo request rate cap
_lock = threading.Lock()
_next_slot = 0.0       # earliest time the next Open-Meteo request may start
_pause_until = 0.0     # global back-off after 429/5xx
n_requests = 0


def log(*a):
    print(*a, flush=True)


OM_BUDGET = None   # (no client-side pacing; only OM_MAX_PER_SEC). Weights are estimated for logging only.
LOC_NAMES = {}     # str(latitude) -> station id, for log lines
OM_LOG = False     # opt-in: one timestamped log line per successful Open-Meteo request / limit error / probe / resume
_wlog = []         # (unix time, weight) of successful requests
_w_start = [0, 0.0]


def _count_ok(url):
    w = om_weight(url)
    now = time.time()
    with _lock:
        _wlog.append((now, w))
        _w_start[0] += 1
        _w_start[1] += w
        while _wlog and now - _wlog[0][0] > 3600:
            _wlog.pop(0)
        n60, w60 = len(_wlog), sum(x for _, x in _wlog)
        ns, ws = _w_start
    if OM_LOG:
        log("%s OK %s | last60min %d req %.1f calls | since start %d req %.1f calls" % (utc(), _describe(url), n60, w60, ns, ws))


def om_weight(url):
    """API-call weight of an Open-Meteo URL: locations * max(1, vars/10) * max(1, days/14)."""
    q = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
    try:
        nv = len((q.get("hourly") or [""])[0].split(","))
        a = dt.date.fromisoformat(q["start_date"][0])
        b = dt.date.fromisoformat(q["end_date"][0])
        days = (b - a).days + 1
        nl = len((q.get("latitude") or ["0"])[0].split(","))
    except (KeyError, ValueError):
        return 1.0
    return nl * max(1.0, nv / 10.0) * max(1.0, days / 14.0)


def _om_slot(url=None):
    global _next_slot
    _quota_ok.wait()
    with _lock:
        t = max(time.time(), _next_slot, _pause_until)
        _next_slot = t + 1.0 / OM_MAX_PER_SEC
    d = t - time.time()
    if d > 0:
        time.sleep(d)


quota_hit = False

# Opt-in (default None = unchanged behaviour): when set to N seconds, an Open-Meteo quota/limit error (HTTP 429 or a
# "limit" error body) pauses ALL Open-Meteo requests; every N s one minimal probe request is sent, and as soon as it
# succeeds the paused request and all other workers resume. No give-up timeout for quota waits.
QUOTA_WAIT_POLL_S = None
_quota_ok = threading.Event()
_quota_ok.set()
_quota_poll_lock = threading.Lock()


def utc():
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%SZ")


def _describe(url):
    q = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
    base = url.split("?")[0].split("//")[1].split(".")[0]
    lat = (q.get("latitude") or ["?"])[0]
    return "%s %s %s lat=%s %s..%s w=%.2f" % (base, (q.get("models") or ["-"])[0], LOC_NAMES.get(lat, "-"), lat,
                                              (q.get("start_date") or ["?"])[0], (q.get("end_date") or ["?"])[0], om_weight(url))


def _reason(body):
    try:
        return json.loads(body).get("reason", body)
    except Exception:
        return body


def _quota_probe(url):
    """The SAME request as the paused one (same size; a tiny probe may pass while real requests still fail).
    Returns (data or None, message)."""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "road-ice-bench/1.0"})
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r:
            data = r.read()
        if b'"hourly"' in data:
            return data, "ok"
        return None, "no hourly: %s" % data[:200]
    except urllib.error.HTTPError as e:
        return None, "HTTP %d %s" % (e.code, _reason(e.read().decode("utf-8", "replace")[:400]))
    except Exception as e:
        return None, "%s: %s" % (type(e).__name__, str(e)[:100])


def quota_wait(url):
    """Block all Open-Meteo workers until a real-size probe (the paused request itself) succeeds.
    Returns the response bytes of the probe, or None if another thread did the polling."""
    if not _quota_poll_lock.acquire(blocking=False):
        _quota_ok.wait()          # another thread is already polling
        return None
    try:
        _quota_ok.clear()
        while True:
            time.sleep(QUOTA_WAIT_POLL_S)
            data, msg = _quota_probe(url)
            log("%s PROBE %s -> %s" % (utc(), _describe(url), msg))
            if data is not None:
                log("%s RESUME full speed" % utc())
                return data
    finally:
        _quota_ok.set()
        _quota_poll_lock.release()


class QuotaExceeded(RuntimeError):
    """Open-Meteo daily limit reached: stop requesting, resume tomorrow."""


# --- network robustness -------------------------------------------------------------------
HTTP_TIMEOUT = 60            # s, connect and each socket read
BACKOFF_BASE, BACKOFF_MAX = 2.0, 120.0
OUTAGE_LIMIT_S = 2 * 3600    # keep retrying this long without a single success, then give up on the unit
_last_ok = time.time()
_net_errors = (urllib.error.URLError, OSError, http.client.HTTPException, TimeoutError)


_T0 = time.time()
_FAULT_S = float(os.environ.get("RIB_FAULT_SECONDS", "0"))  # test hook: simulate an outage for the first N seconds


def _fault():
    if _FAULT_S and time.time() - _T0 < _FAULT_S:
        raise urllib.error.URLError("simulated outage (RIB_FAULT_SECONDS=%g)" % _FAULT_S)


def backoff(attempt, retry_after=None):
    """Exponential backoff with full jitter (min 1 s); Retry-After wins when given."""
    if retry_after:
        return min(float(retry_after), 3600) + random.uniform(0, 3)
    return random.uniform(1.0, min(BACKOFF_MAX, BACKOFF_BASE * 2 ** min(attempt, 10)))


def retry_call(fn, what="call", outage_limit=None):
    """Run fn() until it succeeds. Any Exception (network, store, timeout) is retried with exponential
    backoff + jitter; gives up (re-raises) only after `outage_limit` seconds (default 2 h) without a success
    of ANY retry-wrapped call in this process. QuotaExceeded and KeyboardInterrupt are never retried."""
    global _last_ok
    limit = OUTAGE_LIMIT_S if outage_limit is None else outage_limit
    attempt = 0
    while True:
        try:
            _fault()
            r = fn()
            _last_ok = time.time()
            return r
        except (QuotaExceeded, KeyboardInterrupt):
            raise
        except Exception as e:
            down = time.time() - _last_ok
            if down > limit:
                raise
            w = backoff(attempt)
            log("  %s failed (%s: %s); retry in %.0f s (no success for %.0f s)" % (
                what, type(e).__name__, str(e)[:80], w, down))
            attempt += 1
            time.sleep(w)


def http_get(url, retries=None, allow_404=False):
    """GET with timeouts, backoff + jitter, Retry-After, outage tolerance (up to OUTAGE_LIMIT_S).
    404 -> None if allow_404 else RuntimeError; other 4xx -> RuntimeError (no retry)."""
    global n_requests, _pause_until, _last_ok
    om = "open-meteo" in url
    attempt = 0
    while True:
        if om:
            _om_slot(url)
        retry_after = None
        try:
            _fault()
            req = urllib.request.Request(url, headers={"User-Agent": "road-ice-bench/1.0"})
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r:
                data = r.read()
                cl = r.headers.get("Content-Length")
                if cl and cl.isdigit() and len(data) != int(cl):
                    raise http.client.IncompleteRead(data, int(cl) - len(data))
            with _lock:
                n_requests += 1
            _last_ok = time.time()
            if om:
                _count_ok(url)
            return data
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")[:300]
            if om and QUOTA_WAIT_POLL_S and (e.code == 429 or "limit" in body.lower()):
                if OM_LOG:
                    log("%s LIMIT %s -> HTTP %d %s" % (utc(), _describe(url), e.code, _reason(body)))
                pd = quota_wait(url)
                _last_ok = time.time()
                if pd is not None:
                    _count_ok(url)
                    return pd
                continue
            if om and "daily" in body.lower() and "limit" in body.lower():
                raise QuotaExceeded("Open-Meteo daily limit: " + body)
            if e.code == 404 and allow_404:
                return None
            if not (e.code == 429 or e.code >= 500):
                raise RuntimeError("HTTP %d for %s: %s" % (e.code, url, body))
            retry_after = e.headers.get("Retry-After")
            if e.code == 429 and not retry_after:
                retry_after = 65
            err = "HTTP %d %s" % (e.code, body[:80])
        except _net_errors as e:
            err = "%s: %s" % (type(e).__name__, str(e)[:80])
        down = time.time() - _last_ok
        if down > OUTAGE_LIMIT_S:
            raise RuntimeError("giving up on %s after %.0f s without success (%s)" % (url, down, err))
        w = backoff(attempt, retry_after)
        if om and retry_after:
            with _lock:
                _pause_until = max(_pause_until, time.time() + w)
        log("  %s; retry in %.0f s (no success for %.0f s)" % (err, w, down))
        attempt += 1
        if not (om and retry_after):
            time.sleep(w)


def verify_bytes(path, data):
    """Integrity check before a file is renamed into place (gzip, json, jsonl.gz, zip)."""
    import gzip as _gz
    if path.endswith(".gz"):
        raw = _gz.decompress(data)
        if path.endswith(".json.gz"):
            json.loads(raw)
        elif path.endswith(".jsonl.gz"):
            for ln in raw.splitlines():
                json.loads(ln)
    elif path.endswith(".zip"):
        z = zipfile.ZipFile(io.BytesIO(data))
        if z.testzip() is not None:
            raise ValueError("corrupt zip")
    elif path.endswith(".json"):
        json.loads(data)


def atomic_write(path, data):
    """Write to <path>.part (unique per thread), verify, fsync, rename."""
    verify_bytes(path, data)
    tmp = "%s.%d.part" % (path, threading.get_ident())
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def clean_parts(root):
    """Delete stale .part files (interrupted writes) below root."""
    n = 0
    for d, _, fs in os.walk(root):
        for f in fs:
            if f.endswith(".part"):
                try:
                    os.remove(os.path.join(d, f))
                    n += 1
                except OSError:
                    pass
    if n:
        log("removed %d stale .part files in %s" % (n, root))


def load_stations(path=None):
    return json.load(open(path or os.path.join(HERE, "stations.json"), encoding="utf-8"))


def run_parallel(fn, jobs, workers):
    """Run fn(*job) with bounded concurrency. A failing job is logged and returned, never aborts the others.
    Returns the list of (job, exception) that failed."""
    failed = []
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(fn, *j): j for j in jobs}
        for f in as_completed(futs):
            if f.exception():
                log("  FAILED %s: %r" % (str(futs[f])[:100], f.exception()))
                failed.append((futs[f], f.exception()))
    return failed


# --------------------------------------------------------------------- DWD
def dwd_zip(kind, folder, sid, refresh):
    d = os.path.join(RAW, "dwd")
    os.makedirs(d, exist_ok=True)
    fn = "10minutenwerte_%s_%s_akt.zip" % (kind, sid)
    p = os.path.join(d, fn)
    if refresh or not os.path.exists(p):
        log("  download", fn)
        atomic_write(p, http_get("%s/%s/recent/%s" % (DWD, folder, fn)))
    return p


def read_product(path):
    z = zipfile.ZipFile(path)
    n = [x for x in z.namelist() if x.startswith("produkt")][0]
    lines = z.read(n).decode("latin1").splitlines()
    head = [c.strip() for c in lines[0].split(";")]
    rows = {}
    for l in lines[1:]:
        c = l.split(";")
        if len(c) < len(head) - 1:
            continue
        t = dt.datetime.strptime(c[1].strip(), "%Y%m%d%H%M")  # UTC, interval END for sums
        rows[t] = {h: c[i].strip() for i, h in enumerate(head)}
    return rows


def num(s):
    try:
        v = float(s)
    except (TypeError, ValueError):
        return None
    return None if v <= -999 else v


def hourly_obs(sid, has_solar, refresh):
    """Return {hour(datetime, UTC): obs dict}."""
    tu = read_product(dwd_zip("TU", "air_temperature", sid, refresh))
    ni = read_product(dwd_zip("nieder", "precipitation", sid, refresh))
    so = read_product(dwd_zip("SOLAR", "solar", sid, refresh)) if has_solar else {}
    hours = {}
    H = dt.timedelta(hours=1)
    stamps = {t.replace(minute=0, second=0) for t in tu} | {t.replace(minute=0, second=0) for t in ni}
    for t in tu:  # hours with stamp at the full hour or the following
        stamps.add((t + dt.timedelta(minutes=50)).replace(minute=0, second=0))
    for h in sorted(stamps):
        inst = tu.get(h, {})
        win = [h - dt.timedelta(minutes=10 * k) for k in range(6)]  # stamps in (h-1h, h]
        tm5 = [num(tu[w].get("TM5_10")) for w in win if w in tu]
        tm5 = [v for v in tm5 if v is not None]
        pr = [num(ni[w].get("RWS_10")) if w in ni else None for w in win]
        ind = [num(ni[w].get("RWS_IND_10")) if w in ni else None for w in win]
        o = {
            "t2m": num(inst.get("TT_10")), "t5cm": num(inst.get("TM5_10")),
            "t5cm_min": min(tm5) if tm5 else None,
            "td": num(inst.get("TD_10")), "rh": num(inst.get("RF_10")),
            "precip": round(sum(pr), 3) if all(v is not None for v in pr) else None,
            "precip_n": sum(1 for v in ind if v == 1) if all(v is not None for v in ind) else None,
            "lw_down": None, "sw_down": None,
        }
        if so:
            for key, col in (("lw_down", ("LS_10", "ATMO_LBERG")), ("sw_down", ("GS_10",))):
                vals = []
                for w in win:
                    r = so.get(w)
                    v = None
                    if r:
                        for c in col:
                            if c in r:
                                v = num(r[c])
                                break
                    vals.append(v)
                if all(v is not None for v in vals):
                    # J/cm2 per 10 min -> W/m2 : *10000/600 ; hourly mean
                    o[key] = round(sum(v * 10000 / 600 for v in vals) / 6, 1)
        if any(v is not None for v in o.values()):
            hours[h] = o
    return hours


# ------------------------------------------------------------- Open-Meteo
def chunks(a, b):
    while a <= b:
        e = min(b, a + dt.timedelta(days=CHUNK_DAYS - 1))
        yield a, e
        a = e + dt.timedelta(days=1)


def om_request(api, tag, st, model, a, b, hourly):
    d = os.path.join(RAW, "openmeteo")
    os.makedirs(d, exist_ok=True)
    p = os.path.join(d, "%s_%s_%s_%s_%s.json" % (tag, model, st["id"], a, b))
    if os.path.exists(p):
        return json.load(open(p, encoding="utf-8"))
    q = {"latitude": st["lat"], "longitude": st["lon"], "elevation": st["elevation"],
         "start_date": a.isoformat(), "end_date": b.isoformat(), "timezone": "GMT",
         "models": model, "wind_speed_unit": "ms", "hourly": ",".join(hourly)}
    data = http_get(api + "?" + urllib.parse.urlencode(q, safe=","))
    js = json.loads(data)
    if "hourly" not in js:
        raise RuntimeError("no hourly in response: %s" % data[:200])
    atomic_write(p, data)
    return js


def forecasts(st):
    """Return {hour: {model: {lead: {field: value}}}} and availability report."""
    res = {}
    avail = {}
    for model in MODELS:
        for a0, b0 in PERIODS:
            for a, b in chunks(a0, b0):
                names = list(VARS.values())
                hourly = [n + "_previous_day1" for n in names] + names
                js = om_request(PREV_API, "prev", st, model, a, b, hourly)["hourly"]
                missing = []  # d1 variables that are entirely null in this chunk
                for key, var in VARS.items():
                    if all(v is None for v in js.get(var + "_previous_day1", [])):
                        missing.append(key)
                    avail.setdefault((model, "d1", key), 0)
                    avail.setdefault((model, "d0", key), 0)
                for i, ts in enumerate(js["time"]):
                    h = dt.datetime.strptime(ts, "%Y-%m-%dT%H:%M")
                    m = res.setdefault(h, {}).setdefault(model, {})
                    for lead, sfx in (("d1", "_previous_day1"), ("d0", "")):
                        f = {}
                        for key, var in VARS.items():
                            v = js.get(var + sfx, [None] * len(js["time"]))[i]
                            f[key] = v
                            if v is not None:
                                avail[(model, lead, key)] += 1
                        m[lead] = f
                if missing:  # fallback: Historical Forecast API (stitched short-lead runs)
                    mv = [VARS[k] for k in missing]
                    hj = om_request(HIST_API, "hist", st, model, a, b, mv)["hourly"]
                    for i, ts in enumerate(hj["time"]):
                        h = dt.datetime.strptime(ts, "%Y-%m-%dT%H:%M")
                        f = {k: hj[VARS[k]][i] for k in missing}
                        if any(v is not None for v in f.values()):
                            res.setdefault(h, {}).setdefault(model, {})["hist"] = f
                            for k, v in f.items():
                                if v is not None:
                                    avail[(model, "hist", k)] = avail.get((model, "hist", k), 0) + 1
    return res, avail


def prefetch(stations, refresh):
    """Download everything missing in parallel; cached files are skipped (resumable)."""
    dwd = []
    for st in stations:
        for kind, folder, need in (("TU", "air_temperature", True), ("nieder", "precipitation", True),
                                   ("SOLAR", "solar", st["solar"])):
            if need:
                dwd.append((kind, folder, st["id"], refresh))
    log("DWD: %d files, %d workers" % (len(dwd), DWD_WORKERS))
    run_parallel(dwd_zip, dwd, DWD_WORKERS)
    names = list(VARS.values())
    hourly = [n + "_previous_day1" for n in names] + names
    jobs = [(PREV_API, "prev", st, m, a, b, hourly) for st in stations for m in MODELS
            for a0, b0 in PERIODS for a, b in chunks(a0, b0)]
    log("Open-Meteo previous-runs: %d requests, %d workers, <= %.0f req/s" % (len(jobs), OM_WORKERS, OM_MAX_PER_SEC))
    run_parallel(om_request, jobs, OM_WORKERS)
    hjobs = []
    for api, tag, st, m, a, b, _ in jobs:
        js = om_request(api, tag, st, m, a, b, hourly)["hourly"]  # cached
        mv = [v for v in VARS.values() if all(x is None for x in js.get(v + "_previous_day1", []))]
        if mv:
            hjobs.append((HIST_API, "hist", st, m, a, b, mv))
    log("Open-Meteo historical fallback: %d requests" % len(hjobs))
    run_parallel(om_request, hjobs, OM_WORKERS)


# -------------------------------------------------------------------- main
def main():
    refresh = "--refresh-dwd" in sys.argv
    only = None
    for i, a in enumerate(sys.argv):
        if a == "--stations":
            only = set(sys.argv[i + 1].split(","))
    stations = json.load(open(os.path.join(HERE, "stations.json"), encoding="utf-8"))
    os.makedirs(OUT, exist_ok=True)
    log("periods:", [(str(a), str(b)) for a, b in PERIODS])
    prefetch([s for s in stations if not only or s["id"] in only], refresh)
    summary = []
    for st in stations:
        if only and st["id"] not in only:
            continue
        log("== %s %s (%d m)" % (st["id"], st["name"], st["elevation"]))
        obs = hourly_obs(st["id"], st["solar"], refresh)
        fc, avail = forecasts(st)
        n_rows = n_both = n_frost = 0
        path = os.path.join(OUT, st["id"] + ".jsonl")
        with open(path, "w", encoding="utf-8", newline="\n") as f:
            for a0, b0 in PERIODS:
                h = dt.datetime.combine(a0, dt.time())
                end = dt.datetime.combine(b0, dt.time(23))
                while h <= end:
                    o = obs.get(h)
                    c = fc.get(h)
                    if o or c:
                        n_rows += 1
                        t5 = o and o["t5cm"]
                        if t5 is not None and c:
                            n_both += 1
                        if t5 is not None and t5 <= 0:
                            n_frost += 1
                        f.write(json.dumps({"time": h.strftime("%Y-%m-%dT%H:%M:%SZ"),
                                            "obs": o, "fc": c}, ensure_ascii=False,
                                           separators=(",", ":")) + "\n")
                    h += dt.timedelta(hours=1)
        log("  rows=%d  t5cm&fc=%d  t5cm<=0: %d" % (n_rows, n_both, n_frost))
        summary.append((st["id"], st["name"], n_rows, n_both, n_frost))
        with open(os.path.join(OUT, "_availability_%s.json" % st["id"]), "w") as f:
            json.dump({"%s|%s|%s" % k: v for k, v in avail.items()}, f, indent=0)
    log("\nstation  name                         rows  t5cm+fc  t5cm<=0")
    for s in summary:
        log("%-8s %-26s %6d %8d %8d" % (s[0], s[1][:26], s[2], s[3], s[4]))
    log("HTTP requests this run: %d" % n_requests)


if __name__ == "__main__":
    main()
