#!/usr/bin/env py
"""Collector for DWD road-weather-station observations (quality-assured, 15 min).

Source : https://opendata.dwd.de/weather/weather_reports/road_weather_stations/quality-assured/
         observation_<ID>.xml.bz2 (one rolling ~24 h file per station, ~1400 stations)
Meta   : https://www.dwd.de/DE/leistungen/opendata/help/stationen/sws_stations_xls.xlsx
         (id, name, lat, lon, elevation, road, ...), optionally merged with
         dwd_road_station_bufr.json (regional folder + BUFR position, see --build-bufr-meta)

Output (--out-dir DIR, used by CI):
  DIR/data/road_stations/YYYY/MM/DD/road_stations_<run yyyymmddThhmm>.jsonl.gz   rows new in that run (append-only)
  DIR/meta/road_stations.json                                         station metadata (daily refresh)
  DIR/state/road_stations_files.txt                                   remote file name -> mtime/size seen
Without --out-dir everything goes to <ROAD_ICE_BENCH_ROOT>/dataset/road_stations/ (same layout).

Pure standard library. See dwd_road_stations.md.

  py dwd_road_stations.py --out-dir DIR [--force] [--no-meta] [--workers 6]
  py dwd_road_stations.py --build-bufr-meta FILE   # needs eccodes (dev tool, not used in CI)
  py dwd_road_stations.py --build-seed XLSX OUT    # dev: fallback meta when dwd.de refuses the download

Exit codes: 0 ok, 1 too many download/parse failures, 3 another run holds the lock.
"""
import argparse
import bz2
import concurrent.futures as cf
import datetime as dt
import gzip
import hashlib
import json
import math
import os
import re
import sys
import tempfile
import time
import urllib.request
import xml.etree.ElementTree as ET
import zipfile

import archive_index  # noqa: E402  (WrittenIndex: fresh CI runner, see archive_index.py)

BASE = "https://opendata.dwd.de/weather/weather_reports/road_weather_stations/"
OBS_URL = BASE + "quality-assured/"
META_URL = "https://www.dwd.de/DE/leistungen/opendata/help/stationen/sws_stations_xls.xlsx?__blob=publicationFile&v=11"
DATA_ROOT = os.environ.get(
    "ROAD_ICE_BENCH_ROOT",
    os.path.join(os.environ.get("LOCALAPPDATA", os.path.expanduser("~")), "WeatherEnsemble", "road_ice_bench"),
)
DEFAULT_OUT = os.path.join(DATA_ROOT, "dataset", "road_stations")
BUFR_META = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dwd_road_station_bufr.json")
SEED_META = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dwd_road_station_seed.json")
UA = "road-ice-bench-collector/1.0"
LOCK_STALE_S = 2 * 3600
STATE_KEEP_S = 7 * 86400
MAX_FAIL_FRAC = 0.05        # more failed station files than this -> exit 1
CONFLICT_KM = 5.0           # xlsx vs BUFR position differing more than this is flagged
IDX = [None]                # archive_index.WrittenIndex of DIR/state/, set in main()


# --------------------------------------------------------------------- network
def http_get(url, tries=5, headers=None):
    """GET with exponential backoff (1,2,4,8 s) on network/5xx errors."""
    for k in range(tries):
        try:
            h = {"User-Agent": UA}
            h.update(headers or {})
            with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=60) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            code = getattr(e, "code", None)
            if k == tries - 1 or (code is not None and code < 500):
                raise
            time.sleep(2 ** k)


def list_remote():
    """name -> 'listing mtime|size' signature taken from the nginx directory listing."""
    html = http_get(OBS_URL).decode("latin-1")
    out = {}
    for m in re.finditer(r'href="(observation_([A-Za-z0-9]+)\.xml\.bz2)"[^\n]*?(\d\d-\w{3}-\d{4} \d\d:\d\d(?::\d\d)?)\s+(\d+)', html):
        out[m.group(1)] = f"{m.group(3)}|{m.group(4)}"
    if not out:  # listing format changed: still collect, just without change detection
        for n in re.findall(r'href="(observation_[A-Za-z0-9]+\.xml\.bz2)"', html):
            out[n] = ""
    return out


# ------------------------------------------------------------------------ parse
MISSING = 9999  # DWD marks a missing value as 9999 in these files -> stored as null


def _num(s):
    s = (s or "").strip()
    if not s:
        return None
    try:
        f = float(s.replace(",", "."))
    except ValueError:
        return s
    if f == MISSING:
        return None
    return int(f) if f == int(f) and "." not in s else f


def parse_observation(data):
    """bz2 XML bytes -> list of rows {station,time,at,td,st,<other tags sorted>}."""
    root = ET.fromstring(bz2.decompress(data))
    station = (root.findtext("header/road-station") or "").strip()
    if not station:
        raise ValueError("no road-station in header")
    rows = []
    for m in root.iter("measure"):
        t = (m.findtext("observation-time") or "").strip()
        if not t:
            continue
        vals = {c.tag: _num(c.text) for c in m if c.tag != "observation-time"}
        r = {"station": station, "time": t}
        for k in ("at", "td", "st"):
            r[k] = vals.pop(k, None)
        for k in sorted(vals):
            r[k] = vals[k]
        rows.append(r)
    return rows


# ------------------------------------------------------------- append-only run files
# Layout: data/road_stations/YYYY/MM/DD/road_stations_<run UTC yyyymmddThhmm>.jsonl.gz, DD = date of the RUN.
# A run only adds one new immutable file with the rows not stored yet; existing files are never rewritten
# (git history grows by the new rows only). Legacy daily files road_stations_YYYY-MM-DD.jsonl.gz
# (data/road_stations/YYYY/MM/) are still read.
def _root(out_dir):
    return os.path.join(out_dir, "data", "road_stations")


def _day_dir(out_dir, day):
    return os.path.join(_root(out_dir), day[:4], day[5:7], day[8:10])


def _key(r):
    return (r["station"], r["time"])


def _read_gz(path):
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            try:
                yield json.loads(line)
            except ValueError:
                continue


def _files_for_days(out_dir, days):
    """Stored files that may hold rows of the given dates (sorted by name = chronological):
    legacy daily files of those days and run files of run-date dirs from min(days) to max(days)+2."""
    first = dt.date.fromisoformat(min(days))
    last = dt.date.fromisoformat(max(days)) + dt.timedelta(days=2)
    out = []
    d = first
    while d <= last:
        s = d.isoformat()
        legacy = os.path.join(_root(out_dir), s[:4], s[5:7], f"road_stations_{s}.jsonl.gz")
        if s in days and os.path.exists(legacy):
            out.append(legacy)
        dd = _day_dir(out_dir, s)
        if os.path.isdir(dd):
            out.extend(os.path.join(dd, n) for n in sorted(os.listdir(dd)) if n.endswith(".jsonl.gz"))
        d += dt.timedelta(days=1)
    return out


def write_run(out, rows, run=None):
    """Add ONE new immutable gzip file with the rows whose (station,time) is not stored yet.

    Same (station,time) twice in one batch: first wins; a key that is already stored is never replaced (first
    wins, so a later DWD revision is ignored). Rows are sorted, gzip level 9, mtime 0, no file name; nothing is
    written when there are no new rows. Returns the number of new rows."""
    first = {}
    for r in rows:
        first.setdefault(_key(r), r)
    if not first:
        return 0
    days = {r["time"][:10] for r in first.values()}
    for p in _files_for_days(out, days):
        for r in _read_gz(p):
            first.pop(_key(r), None)
    if not first:
        return 0
    run = run or dt.datetime.now(dt.timezone.utc)
    dd = _day_dir(out, run.strftime("%Y-%m-%d"))
    os.makedirs(dd, exist_ok=True)
    stem = "road_stations_" + run.strftime("%Y%m%dT%H%M")
    path, n = os.path.join(dd, stem + ".jsonl.gz"), 1
    # two runs in the same minute; the index also covers a file that is on Drive but not restored locally
    while os.path.exists(path) or IDX[0].has(os.path.relpath(path, out)):
        n += 1
        path = os.path.join(dd, f"{stem}-{n}.jsonl.gz")
    tmp = path + ".tmp"
    with open(tmp, "wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=9, mtime=0) as gz:
            for k in sorted(first):
                gz.write((json.dumps(first[k], ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))
    os.replace(tmp, path)
    IDX[0].add(os.path.relpath(path, out))
    return len(first)


def read_rows(out_dir, start, end=None):
    """Reader helper: all rows with start <= observation date <= end (date or 'YYYY-MM-DD'; end defaults to
    start), from the append-only layout and legacy daily files, deduplicated on (station,time) with the FIRST
    stored row winning, sorted by (station,time). Example:
        import dwd_road_stations as d; rows = d.read_rows(r"DIR", "2026-12-03", "2026-12-04")"""
    s0 = dt.date.fromisoformat(str(start))
    e0 = dt.date.fromisoformat(str(end or start))
    days = {(s0 + dt.timedelta(days=i)).isoformat() for i in range((e0 - s0).days + 1)}
    seen = {}
    for p in _files_for_days(out_dir, days):
        for r in _read_gz(p):
            if r["time"][:10] in days:
                seen.setdefault(_key(r), r)
    return [seen[k] for k in sorted(seen)]


# --------------------------------------------------------------------- metadata
_M = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"


def read_xlsx_sheet(data, sheet_name):
    """Minimal xlsx reader (zipfile + ElementTree): list of {column letter: text}."""
    import io
    z = zipfile.ZipFile(io.BytesIO(data))
    rid = None
    wb = ET.fromstring(z.read("xl/workbook.xml"))
    for s in wb.iter(_M + "sheet"):
        if s.get("name") == sheet_name:
            rid = s.get("{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id")
    if rid is None:
        raise ValueError(f"sheet {sheet_name!r} not found")
    target = None
    for rel in ET.fromstring(z.read("xl/_rels/workbook.xml.rels")):
        if rel.get("Id") == rid:
            target = rel.get("Target")
    path = target.lstrip("/") if target.startswith("/") else "xl/" + target
    ss = []
    if "xl/sharedStrings.xml" in z.namelist():
        ss = ["".join(t.text or "" for t in si.iter(_M + "t")) for si in ET.fromstring(z.read("xl/sharedStrings.xml"))]
    rows = []
    for r in ET.fromstring(z.read(path)).iter(_M + "row"):
        d = {}
        for c in r:
            col = re.match(r"[A-Z]+", c.get("r")).group(0)
            v = c.find(_M + "v")
            if v is None:
                continue
            d[col] = ss[int(v.text)] if c.get("t") == "s" else v.text
        rows.append(d)
    return rows


def _f(s):
    try:
        return float(str(s).strip().replace(",", "."))
    except (TypeError, ValueError):
        return None


def _km(la1, lo1, la2, lo2):
    return math.hypot((la1 - la2) * 111.2, (lo1 - lo2) * 111.2 * math.cos(math.radians(la1)))


def build_meta(xlsx_bytes, ids):
    """Station metadata from the DWD station sheet ('Gesamt'), optionally merged with the BUFR file."""
    rows = read_xlsx_sheet(xlsx_bytes, "Gesamt")
    hdr = rows[0]
    col = {v.strip(): k for k, v in hdr.items()}
    need = {"id": "Kennung", "name": "Name", "lat": "Breite", "lon": "Länge", "elev": "Höhe",
            "road": "Straße / Fahrtrichtung", "state": "Bundesland", "type": "Streckentyp",
            "surface": "Streckenbelag", "operator": "Betreiber"}
    c = {k: col[v] for k, v in need.items()}
    bufr = {}
    if os.path.exists(BUFR_META):
        with open(BUFR_META, encoding="utf-8") as f:
            bufr = json.load(f).get("stations", {})
    out = {}
    for r in rows[1:]:
        sid = (r.get(c["id"]) or "").strip()
        if not sid or sid not in ids:
            continue
        lat, lon, el = _f(r.get(c["lat"])), _f(r.get(c["lon"])), _f(r.get(c["elev"]))
        if lat is None or lon is None or not (45 <= lat <= 56 and 5 <= lon <= 16):
            lat = lon = None
        m = {"id": sid, "name": (r.get(c["name"]) or "").strip(),
             "lat": round(lat, 6) if lat is not None else None,
             "lon": round(lon, 6) if lon is not None else None,
             "elevation": int(el) if el is not None else None,
             "road": (r.get(c["road"]) or "").strip() or None,
             "state": (r.get(c["state"]) or "").strip() or None,
             "bridge": (r.get(c["type"]) or "").strip() == "2",
             "concrete": (r.get(c["surface"]) or "").strip() == "2",
             "operator": (r.get(c["operator"]) or "").strip() or None}
        b = bufr.get(sid)
        if b:
            m["folders"] = b.get("folders", [])
            if lat is not None and b.get("lat") is not None and b.get("lon") is not None and b["lon"] != 0:
                d = _km(lat, lon, b["lat"], b["lon"])
                m["bufr_dist_km"] = round(d, 2)
                if d > CONFLICT_KM:
                    m["position_conflict"] = {"bufr_lat": b["lat"], "bufr_lon": b["lon"], "bufr_name": b.get("name")}
        out[sid] = m
    return out


def refresh_meta(out_dir, ids):
    """Rewrite meta/road_stations.json at most once per UTC day (field 'fetched')."""
    path = os.path.join(out_dir, "meta", "road_stations.json")
    today = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")
    old = {}
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            old = json.load(f)
        if old.get("fetched") == today:
            return old.get("stations", {})
    try:
        stations = build_meta(http_get(META_URL), set(ids) | set(old.get("stations", {})))
    except Exception as e:  # noqa: BLE001
        # dwd.de (not opendata.dwd.de) may refuse automated clients: fall back to the committed seed
        print("meta refresh failed:", e, file=sys.stderr)
        if old.get("stations") or not os.path.exists(SEED_META):
            return old.get("stations", {})
        with open(SEED_META, encoding="utf-8") as f:
            seed = json.load(f)["stations"]
        stations = {k: v for k, v in seed.items() if k in set(ids)}
        print(f"meta: using seed {SEED_META} ({len(stations)} stations)", file=sys.stderr)
    for k, v in old.get("stations", {}).items():  # keep stations that vanished from the sheet
        stations.setdefault(k, v)
    doc = {"source": META_URL, "fetched": today, "count": len(stations),
           "stations": dict(sorted(stations.items()))}
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        json.dump(doc, f, ensure_ascii=False, indent=0, separators=(",", ":"))
        f.write("\n")
    os.replace(tmp, path)
    withc = sum(1 for s in stations.values() if s.get("lat") is not None)
    print(f"meta: {len(stations)} stations, {withc} with coordinates -> {path}")
    return stations


def build_bufr_meta(target):
    """Dev tool: decode the newest BUFR file of every regional folder (needs eccodes) and write
    station -> folders + BUFR position/name. Run rarely, commit the result."""
    import eccodes
    top = http_get(BASE).decode("latin-1")
    stations = {}
    for fo in re.findall(r'href="([A-Z]{2})/"', top):
        names = re.findall(r'href="(swis2-[^"]+)"', http_get(BASE + fo + "/").decode("latin-1"))
        for n in [n for n in names if "_LATEST-" in n]:
            with tempfile.NamedTemporaryFile(suffix=".bin", delete=False) as tf:
                tf.write(http_get(BASE + fo + "/" + n))
            try:
                with open(tf.name, "rb") as f:
                    while True:
                        h = eccodes.codes_bufr_new_from_file(f)
                        if h is None:
                            break
                        eccodes.codes_set(h, "unpack", 1)
                        ids = list(eccodes.codes_get_array(h, "shortStationName"))
                        la = list(eccodes.codes_get_array(h, "latitude"))
                        lo = list(eccodes.codes_get_array(h, "longitude"))
                        nm = list(eccodes.codes_get_array(h, "stationOrSiteName"))
                        for i, s in enumerate(ids):
                            e = stations.setdefault(s.strip(), {"folders": [], "lat": round(float(la[i]), 5),
                                                                "lon": round(float(lo[i]), 5),
                                                                "name": nm[i].strip() if i < len(nm) else None})
                            if fo not in e["folders"]:
                                e["folders"].append(fo)
                        eccodes.codes_release(h)
            finally:
                try:
                    os.remove(tf.name)
                except OSError:
                    pass
    doc = {"note": "decoded from swis2-ISXD70_DW<xx>_LATEST BUFR files with eccodes; see dwd_road_stations.md",
           "built": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d"),
           "stations": dict(sorted(stations.items()))}
    with open(target, "w", encoding="utf-8", newline="\n") as f:
        json.dump(doc, f, ensure_ascii=False, separators=(",", ":"))
        f.write("\n")
    print(f"{len(stations)} stations -> {target}")


# ------------------------------------------------------------------- lock/state
def acquire_lock(lock):
    """Exclusive lock file; a lock older than 2 h is considered stale and taken over."""
    for _ in range(2):
        try:
            fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, str(os.getpid()).encode())
            os.close(fd)
            return True
        except FileExistsError:
            try:
                if time.time() - os.path.getmtime(lock) > LOCK_STALE_S:
                    os.remove(lock)
                    continue
            except OSError:
                pass
            return False
    return False


def load_state(path):
    """file name -> (signature, epoch seconds recorded)"""
    st, now = {}, time.time()
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                p = line.rstrip("\n").split("\t")
                if len(p) == 3 and p[2].isdigit() and now - int(p[2]) < STATE_KEEP_S:
                    st[p[0]] = (p[1], int(p[2]))
    return st


def save_state(path, st):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        for n, (sig, t) in sorted(st.items()):
            f.write(f"{n}\t{sig}\t{t}\n")
    os.replace(tmp, path)


# ------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out-dir", metavar="DIR", help="output root (default: %s)" % DEFAULT_OUT)
    ap.add_argument("--workers", type=int, default=6, help="parallel downloads (default 6, max 6)")
    ap.add_argument("--force", action="store_true", help="ignore the unchanged-file state and download everything")
    ap.add_argument("--no-meta", action="store_true", help="skip the metadata refresh")
    ap.add_argument("--build-seed", nargs=2, metavar=("XLSX", "OUT"),
                    help="dev: build the committed fallback meta (all sheet stations) from a downloaded sws_stations_xls.xlsx")
    ap.add_argument("--build-bufr-meta", metavar="FILE", help="dev: write BUFR folder/position map (needs eccodes)")
    a = ap.parse_args()
    if a.build_seed:
        with open(a.build_seed[0], "rb") as f:
            rows = read_xlsx_sheet(f.read(), "Gesamt")
            f.seek(0)
            st = build_meta(f.read(), {(r.get("A") or "").strip() for r in rows[1:]})
        with open(a.build_seed[1], "w", encoding="utf-8", newline="\n") as f:
            json.dump({"source": META_URL, "stations": dict(sorted(st.items()))}, f, ensure_ascii=False, separators=(",", ":"))
            f.write("\n")
        print(f"{len(st)} stations -> {a.build_seed[1]}")
        return 0
    if a.build_bufr_meta:
        return build_bufr_meta(a.build_bufr_meta)
    a.workers = max(1, min(6, a.workers))
    out = os.path.abspath(a.out_dir or DEFAULT_OUT)
    os.makedirs(os.path.join(out, "state"), exist_ok=True)
    IDX[0] = archive_index.WrittenIndex(out, "road_stations")
    # lock lives outside the (git) data dir so it can never be committed
    lock = os.path.join(tempfile.gettempdir(), "dwd_road_stations_%s.lock" % hashlib.sha1(out.encode()).hexdigest()[:12])
    if not acquire_lock(lock):
        print("another run holds the lock (%s); exiting" % lock, file=sys.stderr)
        return 3
    try:
        return work(a, out)
    finally:
        try:
            os.remove(lock)
        except OSError:
            pass


def work(a, out):
    remote = list_remote()
    state_path = os.path.join(out, "state", "road_stations_files.txt")
    state = {} if a.force else load_state(state_path)
    todo = [n for n, sig in sorted(remote.items()) if not sig or state.get(n, ("",))[0] != sig]
    print(f"remote files: {len(remote)}, changed/new: {len(todo)}")

    def fetch(n):
        try:
            return n, http_get(OBS_URL + n)
        except Exception as e:  # noqa: BLE001
            return n, e

    rows, ok, failed = [], {}, 0
    with cf.ThreadPoolExecutor(a.workers) as ex:
        for i in range(0, len(todo), 60):  # bounded batches keep memory small
            for n, data in ex.map(fetch, todo[i:i + 60]):
                if isinstance(data, Exception):
                    failed += 1
                    print("download failed", n, data, file=sys.stderr)
                    continue
                try:
                    rows.extend(parse_observation(data))
                except Exception as e:  # noqa: BLE001
                    failed += 1
                    print("parse failed", n, e, file=sys.stderr)
                    continue
                ok[n] = remote[n]
    added = write_run(out, rows)  # rows first, then state: a crash re-downloads, never loses data
    now = int(time.time())
    for n, sig in ok.items():
        state[n] = (sig, now)
    save_state(state_path, {n: v for n, v in state.items() if n in remote})
    if not a.no_meta:
        ids = [re.match(r"observation_(.+)\.xml\.bz2", n).group(1) for n in remote]
        refresh_meta(out, ids)
    print(f"done: downloaded {len(ok)} files, +{added} rows, {failed} failures -> {out}")
    if todo and failed > max(3, MAX_FAIL_FRAC * len(todo)):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
