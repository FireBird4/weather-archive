#!/usr/bin/env python3
"""Archive the DWD MOSMIX_L point forecasts at the benchmark stations (plus home stations), daily in CI.

    py fetch_mosmix_archive.py --build-map                       # once: write mosmix_stations.json
    py fetch_mosmix_archive.py --out DIR [--max-minutes 20] [--check]

The DWD keeps only the last ~2 days of MOSMIX_L runs (03/09/15/21 UTC) per station on opendata.dwd.de, so they must be
COLLECTED FORWARD (see archive_repo/.github/workflows/ens-archive.yml). Source per station:
https://opendata.dwd.de/weather/local_forecasts/mos/MOSMIX_L/single_stations/<ID>/kml/MOSMIX_L_<YYYYMMDDHH>_<ID>.kmz
(the nginx directory listing gives the available runs; the LATEST file is ignored).

--build-map downloads the MOSMIX station catalog (fixed width, latin-1; lat/lon are degrees.minutes, 50.33 = 50 deg 33'),
maps every bench100 station to its nearest MOSMIX station (haversine, dropped if > 15 km), adds the home stations (Fulda,
Wasserkuppe, Gersfeld, Bad Neustadt, Kissingen, Bischofsheim, Ostheim, Tann) and writes mosmix_stations.json (deduped by
mosmix_id): {mosmix_id,name,lat,lon,elevation,bench_id,distance_km,elevation_diff_m}.

Daily mode keeps the elements in ELEMENTS and the time steps up to 72 h lead. Units are DWD's own: temperatures TTT Td T5cm
TG TN TX in K; RR* precipitation in kg/m2 (R101 R105 R602 R610 = probabilities in %; RRhc/RRdc and other R1xx/R6xx dropped for size); ww* = WMO
codes; N* cloud cover %; FF FX1 m/s; DD deg; PPPP Pa; Rad1h kJ/m2; SunD1 s; VV m. Missing ("-") becomes null.
Output  DIR/mosmix_archive/<mosmix_id>/<YYYY-MM-DD>.json.gz  (day = run date UTC):
        {"station","name","lat","lon","day","runs":{"03":{"issue":ISO,"time":[ISO...],"TTT":[...],...},...},"missing_runs":[...]}
Append-only: a day is written only when day < today UTC and (all 4 runs present or day <= today-2, i.e. no more can
appear); existing files are never rewritten. Output is deterministic (sorted keys, compact, gzip mtime=0).
Stops starting requests after --max-minutes. --check prints archived days per station. Exit 1 only on total failure.

--product S (default L) archives the HOURLY MOSMIX_S runs instead (all stations in ONE ~36 MB kmz per run, 240 h, kept ~48 h):
https://opendata.dwd.de/weather/local_forecasts/mos/MOSMIX_S/all_stations/kml/MOSMIX_S_<YYYYMMDDHH>_240.kmz
    py fetch_mosmix_archive.py --product S --out DIR [--max-minutes 60]
Every run that is still online and not stored yet is stream-parsed (iterparse, ~600 MB xml, low memory); the 105 stations of
mosmix_stations.json are kept with ALL elements and ALL lead hours. Output (same layout as L, runs "00".."23"):
        DIR/mosmix_s_archive/<mosmix_id>/<YYYY-MM-DD>.json.gz   (day = run date UTC)
Append-only design: each new run first becomes ONE immutable file DIR/state/mosmix_s_partial/<YYYYMMDDHH>.jsonl.gz (one
json line per station, sorted by id). A day is assembled into the 105 day files (and its partial files deleted) once it is
closed (06:00 UTC of the next day passed) and no run of it is still online without a partial file (or it is >= 4 days old);
existing day files are never rewritten. A run whose day file exists is never fetched again.

RAW (default on, --no-raw turns it off): every hourly kmz is also kept UNCHANGED (byte copy, same bytes that are parsed)
at DIR/data/mosmix_s_raw/YYYY/MM/DD/MOSMIX_S_<YYYYMMDDHH>_240.kmz (day = run date UTC, ~36 MB each, all ~5400 stations).
The raw files are registered in the written-index like the point files, so a fresh runner (only state/ and meta/
restored) never downloads a run again. Read: zipfile -> the single .kml inside (see extra_archive.md).
--max-files N is a test flag (at most N runs downloaded per invocation).
"""
import argparse
import datetime as dt
import gzip
import io
import json
import math
import os
import re
import shutil
import socket
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
import zlib
from concurrent.futures import ThreadPoolExecutor

import archive_index

_gai = socket.getaddrinfo  # force IPv4 (IPv6 is flaky on CI runners)
socket.getaddrinfo = lambda h, p, family=0, *a, **k: _gai(h, p, socket.AF_INET, *a, **k)

HERE = os.path.dirname(os.path.abspath(__file__))
CATALOG = "https://www.dwd.de/DE/leistungen/met_verfahren_mosmix/mosmix_stationskatalog.cfg?view=nasPublication&nn=16102"
BASE = "https://opendata.dwd.de/weather/local_forecasts/mos/MOSMIX_L/single_stations/%s/kml/"
HOME = ["10536", "L585", "10544", "L595", "P025", "10658", "N3729", "P022", "L592"]
MAX_KM = 15.0
MAX_LEAD_H = 72
WORKERS = 8
TIMEOUT = 30
RETRIES = 3
ELEMENTS = ("TTT Td T5cm TG TN TX RR1c RRS1c RR3c RRS3c R101 R105 R602 R610 ww ww3 W1W2 wwM wwP wwS wwL wwF wwZ "
            "wwD wwC wwT N Neff Nh Nm Nl FF DD FX1 PPPP Rad1h RadL3 SunD1 VV").split()
RUN_HOURS = ("03", "09", "15", "21")
NS = {"dwd": "https://opendata.dwd.de/weather/lib/pointforecast_dwd_extension_V1_0.xsd",
      "kml": "http://www.opengis.net/kml/2.2"}
_deadline = [None]
_lock = threading.Lock()
_missing_logged = set()


def log(*a):
    print(*a, flush=True)


def expired():
    return _deadline[0] is not None and time.monotonic() > _deadline[0]


def http_get(url):
    last = None
    for i in range(RETRIES):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "road-ice-bench/1.0"})
            with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            last = e
        except Exception as e:  # network errors, timeouts
            last = e
        time.sleep(2 * (i + 1))
    raise RuntimeError("GET %s failed: %r" % (url, last))


# ---------------------------------------------------------------- station map
def parse_catalog(text):
    rows = []
    for ln in text.splitlines()[2:]:
        if len(ln) < 47 or not ln.strip():
            continue
        m = re.match(r"^\s*(\S+)\s+(\S+)\s+(.*?)\s+(-?\d+\.\d+)\s+(-?\d+\.\d+)\s+(-?\d+)\s*$", ln)
        if not m:
            continue

        def deg(s):  # degrees.minutes -> decimal degrees
            v = float(s)
            sign = -1 if v < 0 else 1
            d = int(abs(v))
            return sign * (d + (abs(v) - d) * 100 / 60)
        rows.append({"mosmix_id": m.group(1), "name": m.group(3), "lat": round(deg(m.group(4)), 4),
                     "lon": round(deg(m.group(5)), 4), "elevation": float(m.group(6))})
    return rows


def haversine(a, b, c, d):
    p = math.pi / 180
    h = math.sin((c - a) * p / 2) ** 2 + math.cos(a * p) * math.cos(c * p) * math.sin((d - b) * p / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(h))


def build_map(path):
    cat = parse_catalog(http_get(CATALOG).decode("latin-1"))
    log("catalog: %d stations" % len(cat))
    bench = json.load(open(os.path.join(HERE, "stations_bench100.json"), encoding="utf-8"))
    res = {}
    dropped = 0
    for b in bench:
        best = min(cat, key=lambda s: haversine(b["lat"], b["lon"], s["lat"], s["lon"]))
        km = haversine(b["lat"], b["lon"], best["lat"], best["lon"])
        if km > MAX_KM:
            dropped += 1
            log("  drop %s %s: nearest %s %.1f km" % (b["id"], b["name"], best["name"], km))
            continue
        e = dict(best, bench_id=b["id"], distance_km=round(km, 2),
                 elevation_diff_m=round(best["elevation"] - b["elevation"], 1))
        old = res.get(best["mosmix_id"])
        if old is None or e["distance_km"] < old["distance_km"]:
            res[best["mosmix_id"]] = e
    by_id = {s["mosmix_id"]: s for s in cat}
    for hid in HOME:
        if hid not in res:
            if hid not in by_id:
                raise SystemExit("home station %s not in catalog" % hid)
            res[hid] = dict(by_id[hid], bench_id=None, distance_km=0.0, elevation_diff_m=0.0)
    out = sorted(res.values(), key=lambda s: s["mosmix_id"])
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
        f.write("\n")
    log("wrote %s: %d stations (%d bench stations dropped > %.0f km)" % (path, len(out), dropped, MAX_KM))


IDX = [None]  # archive_index.WrittenIndex (DIR/state/), set in main() per product


def stored(out, p):
    """Already archived: the file exists, or it is in the written-index (a fresh CI runner has no data files)."""
    return os.path.exists(p) or IDX[0].has(os.path.relpath(p, out))


# ---------------------------------------------------------------- daily archive
def path_of(out, sid, day):
    return os.path.join(out, "mosmix_archive", sid, "%s.json" % day + ".gz")


def list_runs(sid):
    """{'YYYYMMDDHH': filename} from the nginx index; None if the directory does not exist."""
    html = http_get(BASE % sid)
    if html is None:
        return None
    return {m.group(1): m.group(0) for m in re.finditer(r"MOSMIX_L_(\d{10})_%s\.kmz" % re.escape(sid),
                                                         html.decode("utf-8", "replace"))}


def parse_kmz(data):
    z = zipfile.ZipFile(io.BytesIO(data))
    root = ET.fromstring(z.read(z.namelist()[0]))
    issue = root.find(".//dwd:IssueTime", NS).text
    times = [t.text for t in root.findall(".//dwd:ForecastTimeSteps/dwd:TimeStep", NS)]
    iss = dt.datetime.fromisoformat(issue.replace("Z", "+00:00"))
    n = sum(1 for t in times
            if (dt.datetime.fromisoformat(t.replace("Z", "+00:00")) - iss).total_seconds() <= MAX_LEAD_H * 3600)
    run = {"issue": issue, "time": times[:n]}
    for fc in root.iter("{%s}Forecast" % NS["dwd"]):
        name = fc.get("{%s}elementName" % NS["dwd"])
        if name not in ELEMENTS:
            continue
        vals = fc.find("dwd:value", NS).text.split()
        run[name] = [None if v == "-" else float(v) for v in vals[:n]]
    return run


def station_job(st, out, today):
    sid = st["mosmix_id"]
    if expired():
        return sid, 0, "timeout"
    runs = list_runs(sid)
    if runs is None:
        return sid, 0, "no directory"
    days = {}
    for k in runs:
        days.setdefault(k[:8], {})[k[8:]] = k
    n = 0
    for ds, hh in sorted(days.items()):
        day = dt.datetime.strptime(ds, "%Y%m%d").date()
        p = path_of(out, sid, day)
        if stored(out, p) or day >= today:
            continue
        if not (all(h in hh for h in RUN_HOURS) or day <= today - dt.timedelta(days=2)):
            continue
        if expired():
            return sid, n, "timeout"
        doc_runs = {}
        for h in RUN_HOURS:
            if h not in hh:
                continue
            data = http_get(BASE % sid + "MOSMIX_L_%s_%s.kmz" % (hh[h], sid))
            if data is None:
                continue
            run = parse_kmz(data)
            with _lock:
                for e in ELEMENTS:
                    if e not in run and e not in _missing_logged:
                        _missing_logged.add(e)
                        log("  element %s missing (first seen at %s)" % (e, sid))
            doc_runs[h] = run
        if not doc_runs:
            continue
        doc = {"station": sid, "name": st["name"], "lat": st["lat"], "lon": st["lon"], "day": day.isoformat(),
               "runs": doc_runs, "missing_runs": [h for h in RUN_HOURS if h not in doc_runs]}
        raw = json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=9, mtime=0) as g:
            g.write(raw)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        tmp = "%s.%d.part" % (p, threading.get_ident())
        with open(tmp, "wb") as f:
            f.write(buf.getvalue())
        os.replace(tmp, p)
        IDX[0].add(os.path.relpath(p, out))
        n += 1
    return sid, n, None


# ---------------------------------------------------------------- MOSMIX_S (hourly, all stations in one kmz)
S_LIST_URL = "https://opendata.dwd.de/weather/local_forecasts/mos/MOSMIX_S/all_stations/kml/"
S_TIMEOUT = 120
S_CLOSE_AFTER_H = 6   # a day is closed this many hours after its end (the 23 UTC run appears ~00:45)
S_GIVE_UP_DAYS = 4    # older days are assembled even if a run could not be stored
S_INCOMPLETE_GRACE_H = 3  # a broken kmz of a run younger than this is probably still being uploaded


def s_valid_kmz(path):
    """True if the file is a complete zip with exactly one member (guards against truncated downloads)."""
    try:
        with zipfile.ZipFile(path) as z:
            return len(z.namelist()) == 1 and z.testzip() is None
    except (zipfile.BadZipFile, OSError, EOFError, zlib.error):
        return False


def s_list_runs():
    """{'YYYYMMDDHH': filename} of the runs online (the LATEST alias is ignored)."""
    html = http_get(S_LIST_URL)
    if html is None:
        raise RuntimeError("MOSMIX_S listing not found")
    return {m.group(1): m.group(0) for m in re.finditer(r"MOSMIX_S_(\d{10})_240\.kmz", html.decode("utf-8", "replace"))}


def s_download(url, path):
    """Stream a kmz to a file; returns False on 404."""
    last = None
    for i in range(RETRIES):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "road-ice-bench/1.0"})
            with urllib.request.urlopen(req, timeout=S_TIMEOUT) as r, open(path, "wb") as f:
                shutil.copyfileobj(r, f, 1 << 20)
            return True
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return False
            last = e
        except Exception as e:
            last = e
        time.sleep(5 * (i + 1))
    raise RuntimeError("GET %s failed: %r" % (url, last))


def parse_kmz_stream(path, wanted):
    """Stream-parse a MOSMIX kmz (iterparse, elements cleared) -> (issue, times, {station_id: {element: [values]}}).
    All elements and all time steps of the wanted stations are kept; '-' becomes None."""
    k, d = "{%s}" % NS["kml"], "{%s}" % NS["dwd"]
    issue, times, st = None, [], {}
    with zipfile.ZipFile(path) as z, z.open(z.namelist()[0]) as f:
        for _, el in ET.iterparse(f, events=("end",)):
            tag = el.tag
            if tag == d + "IssueTime":
                issue = el.text
            elif tag == d + "TimeStep":
                times.append(el.text)
            elif tag == k + "Placemark":
                sid = (el.findtext(k + "name") or "").strip()
                if sid in wanted:
                    els = {}
                    for fc in el.iter(d + "Forecast"):
                        v = fc.find(d + "value")
                        if v is not None and v.text:
                            els[fc.get(d + "elementName")] = [None if t == "-" else float(t) for t in v.text.split()]
                    st[sid] = els
                el.clear()
    if issue is None or not times:
        raise ValueError("no IssueTime/ForecastTimeSteps in kmz")
    return issue, times, st


def _gz(raw):
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=9, mtime=0) as g:
        g.write(raw)
    return buf.getvalue()


def _write(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".part"
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, path)


def _js(o):
    return json.dumps(o, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def s_partial_dir(out):
    return os.path.join(out, "state", "mosmix_s_partial")


def s_store_run(out, key, issue, times, st):
    lines = []
    for sid in sorted(st):
        row = dict(st[sid])
        row["station"], row["issue"], row["time"] = sid, issue, times
        lines.append(_js(row))
    _write(os.path.join(s_partial_dir(out), key + ".jsonl.gz"), _gz(("\n".join(lines) + "\n").encode("utf-8")))


def s_assemble_day(out, day, keys, stations):
    """Merge the partial files of one day (streamed line by line, one per run) into the per-station day files."""
    files = {k[8:]: os.path.join(s_partial_dir(out), k + ".jsonl.gz") for k in keys}
    streams = {h: gzip.open(p, "rt", encoding="utf-8") for h, p in files.items()}
    heads = {}

    def advance(h):
        ln = streams[h].readline()
        heads[h] = json.loads(ln) if ln.strip() else None
    try:
        for h in streams:
            advance(h)
        n = 0
        for st in sorted(stations, key=lambda s: s["mosmix_id"]):
            sid = st["mosmix_id"]
            runs = {}
            for h in sorted(streams):
                row = heads[h]
                if row is not None and row["station"] == sid:
                    runs[h] = {k: v for k, v in row.items() if k != "station"}
                    advance(h)
            if not runs:
                continue
            doc = {"station": sid, "name": st["name"], "lat": st["lat"], "lon": st["lon"], "day": day,
                   "runs": runs, "missing_runs": ["%02d" % h for h in range(24) if "%02d" % h not in runs]}
            p = os.path.join(out, "mosmix_s_archive", sid, day + ".json.gz")
            _write(p, _gz(_js(doc).encode("utf-8")))
            IDX[0].add(os.path.relpath(p, out))
            n += 1
    finally:
        for f in streams.values():
            f.close()
    for p in files.values():
        os.remove(p)
    return n


def run_s(a, stations):
    out = a.out
    wanted = {s["mosmix_id"] for s in stations}
    now = dt.datetime.now(dt.timezone.utc)
    closed_before = (now - dt.timedelta(hours=S_CLOSE_AFTER_H)).date()
    runs = s_list_runs()
    pdir = s_partial_dir(out)
    have = {f[:-len(".jsonl.gz")] for f in os.listdir(pdir) if f.endswith(".jsonl.gz")} if os.path.isdir(pdir) else set()
    log("mosmix_s: %d runs online, %d partial runs stored, %d stations" % (len(runs), len(have), len(wanted)))

    def day_done(key):  # a day file of any station exists => the day was assembled
        d = "%s-%s-%s" % (key[:4], key[4:6], key[6:8])
        return any(stored(out, os.path.join(out, "mosmix_s_archive", sid, d + ".json.gz")) for sid in wanted)

    raw = not a.no_raw

    def raw_path(key):
        return os.path.join(out, "data", "mosmix_s_raw", key[:4], key[4:6], key[6:8], "MOSMIX_S_%s_240.kmz" % key)

    def need_raw(key):
        return raw and not stored(out, raw_path(key))

    # a run needs its partial file (parsed from the kmz) unless its day is already assembled; it needs its raw kmz
    # while it is online and not stored. A run whose partial exists is never parsed again.
    need_partial = {k for k in runs if k not in have and not day_done(k)}
    todo = sorted(k for k in runs if k in need_partial or need_raw(k))
    if a.max_files:
        todo = todo[:a.max_files]
    log("  to fetch: %d (raw %s)" % (len(todo), "on" if raw else "off"))
    ok = fail = 0
    tmpdir = tempfile.mkdtemp(prefix="mosmix_s_")
    try:
        for key in todo:
            if expired():
                log("--max-minutes reached, stopped cleanly")
                break
            tmp = os.path.join(tmpdir, key + ".kmz")
            try:
                if not s_download(S_LIST_URL + runs[key], tmp):
                    continue
                if not s_valid_kmz(tmp):
                    run_t = dt.datetime.strptime(key, "%Y%m%d%H").replace(tzinfo=dt.timezone.utc)
                    if run_t + dt.timedelta(hours=S_INCOMPLETE_GRACE_H) > now:
                        log("  run %s: kmz incomplete (still uploading?), retry next time" % key)
                    else:
                        fail += 1
                        log("  run %s failed: invalid kmz (%d bytes)" % (key, os.path.getsize(tmp)))
                    continue
                if raw:  # the downloaded bytes are kept unchanged (same file as parsed below)
                    archive_index.store_raw(out, IDX[0], "mosmix_s_raw", key[:8], "MOSMIX_S_%s_240.kmz" % key, tmp)
                if key in need_partial:
                    issue, times, st = parse_kmz_stream(tmp, wanted)
                    s_store_run(out, key, issue, times, st)
                    have.add(key)
                    log("  run %s: %d/%d stations, %d steps, %d elements" % (
                        key, len(st), len(wanted), len(times), len(next(iter(st.values()))) if st else 0))
                else:
                    log("  run %s: raw only" % key)
                ok += 1
            except Exception as e:
                fail += 1
                log("  run %s failed: %r" % (key, e))
            finally:
                if os.path.exists(tmp):
                    os.remove(tmp)
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)
    # assemble closed days
    days = {}
    for k in have:
        days.setdefault(k[:8], []).append(k)
    assembled = 0
    for ds, keys in sorted(days.items()):
        day = dt.datetime.strptime(ds, "%Y%m%d").date()
        if day >= closed_before:
            continue
        pending = [k for k in runs if k[:8] == ds and (k not in have or need_raw(k))]
        if pending and day > now.date() - dt.timedelta(days=S_GIVE_UP_DAYS):
            continue
        n = s_assemble_day(out, day.isoformat(), sorted(keys), stations)
        assembled += 1
        log("  assembled %s: %d station files from %d runs" % (day, n, len(keys)))
    log("done: %d runs stored, %d failed, %d days assembled" % (ok, fail, assembled))
    return 1 if fail and not ok else 0


def check(out, stations):
    tot_n = tot_b = 0
    for st in stations:
        d = os.path.join(out, "mosmix_archive", st["mosmix_id"])
        fs = [f for f in os.listdir(d) if f.endswith(".json.gz")] if os.path.isdir(d) else []
        b = sum(os.path.getsize(os.path.join(d, f)) for f in fs)
        tot_n += len(fs)
        tot_b += b
        log("%-6s %-24s %4d days %8.1f KB" % (st["mosmix_id"], st["name"][:24], len(fs), b / 1024))
    log("total: %d day files, %.2f MB, %d stations" % (tot_n, tot_b / 1e6, len(stations)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--build-map", action="store_true")
    ap.add_argument("--out")
    ap.add_argument("--stations-file", default=os.path.join(HERE, "mosmix_stations.json"))
    ap.add_argument("--max-minutes", type=float, default=20)
    ap.add_argument("--product", choices=("L", "S"), default="L", help="MOSMIX_L (default, 4 runs/day) or MOSMIX_S (hourly)")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--no-raw", action="store_true", help="--product S: do not keep the hourly kmz files (data/mosmix_s_raw/)")
    ap.add_argument("--max-files", type=int, default=0, help="test flag: at most N new runs downloaded per invocation")
    a = ap.parse_args()
    if a.build_map:
        build_map(a.stations_file)
        return 0
    if not a.out:
        ap.error("--out is required")
    stations = json.load(open(a.stations_file, encoding="utf-8"))
    if a.check:
        check(a.out, stations)
        return 0
    _deadline[0] = time.monotonic() + a.max_minutes * 60
    IDX[0] = archive_index.WrittenIndex(a.out, "mosmix_s" if a.product == "S" else "mosmix_l")
    if a.product == "S":
        rc = run_s(a, stations)
        IDX[0].prune()
        return rc
    today = dt.datetime.now(dt.timezone.utc).date()
    log("mosmix_archive: %d stations, today %s UTC" % (len(stations), today))

    def safe(st):
        try:
            return station_job(st, a.out, today)
        except Exception as e:
            return st["mosmix_id"], 0, repr(e)[:150]

    files = ok = 0
    errs = []
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for sid, n, err in ex.map(safe, stations):
            files += n
            if err:
                errs.append((sid, err))
                if err != "timeout":
                    log("  %s: %s" % (sid, err))
            else:
                ok += 1
    log("done: %d day files written, %d/%d stations ok, %d problems" % (files, ok, len(stations), len(errs)))
    if expired():
        log("--max-minutes reached, stopped cleanly")
    IDX[0].prune()
    return 1 if ok == 0 else 0


if __name__ == "__main__":
    sys.exit(main())
