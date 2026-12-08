#!/usr/bin/env python3
"""Archive collectors for short-lived DWD / MET Norway forecast and warning data (deleted after hours/days).

    py fetch_dwd_extras.py --out-dir DIR [--sources swsmos,cap,konrad,health,text,snow4,dmo,metno] [--max-minutes 60]

Pure standard library; see extra_archive.md for URLs, retention, layout and sizes. Run every 3 h in CI
(archive_repo/.github/workflows/extra-archive.yml). Layout in DIR (append-only, nothing is ever rewritten):
  DIR/data/<source>/.../YYYY/MM/DD/<file>     new files of one collector run (day = run date UTC, or the date in the name)
  DIR/meta/swsKatalog_<date>.csv.bz2          swsmos station catalog (only when its hash changed)
  DIR/state/<source>_files.txt                remote name -> signature seen (name TAB signature TAB epoch)
Each source is an independent function: one failing never stops the others. Exit codes: 0 ok, 1 every selected source
failed, 3 another run holds the lock. Downloads are limited to 4 in parallel (DWD politeness), MET Norway to ~8 req/s.
"""
import argparse
import bz2
import calendar
import concurrent.futures as cf
import datetime as dt
import email.utils
import gzip
import hashlib
import html
import io
import json
import os
import re
import socket
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile

import archive_index

_gai = socket.getaddrinfo  # force IPv4 (IPv6 is flaky on CI runners)
socket.getaddrinfo = lambda h, p, family=0, *a, **k: _gai(h, p, socket.AF_INET, *a, **k)

HERE = os.path.dirname(os.path.abspath(__file__))
DWD = "https://opendata.dwd.de/"
UA = "WeatherEnsemble-archive/1.0 (road-ice-bench collector)"
# MET Norway asks for a contact URL in the User-Agent. Set by the workflow (repo URL); the fallback is a project string.
UA_METNO = "WeatherEnsemble-archive/1.0 " + os.environ.get("ARCHIVE_CONTACT_URL", "github.com/WeatherEnsemble")
WORKERS = 4
TIMEOUT = 60
RETRIES = 4
LOCK_STALE_S = 3 * 3600
STATE_KEEP_S = 10 * 86400
SOURCES = ["swsmos", "cap", "konrad", "health", "text", "snow4", "dmo", "metno"]
HOME = ["10536", "L585", "10544", "L595", "P025", "10658", "N3729", "P022", "L592"]
_deadline = [None]
_MON = {m: i for i, m in enumerate(calendar.month_abbr) if m}


def log(*a):
    print(*a, flush=True)


def expired():
    return _deadline[0] is not None and time.monotonic() > _deadline[0]


# ------------------------------------------------------------------ shared helpers: HTTP
class NotFound(Exception):
    pass


def http(url, headers=None, timeout=TIMEOUT, tries=RETRIES, ua=UA):
    """GET -> (status, headers, body). 304 is returned as such, 404 raises NotFound, other 4xx raise immediately,
    network errors/5xx/429 are retried with backoff (2, 4, 8 s)."""
    last = None
    for k in range(tries):
        try:
            h = {"User-Agent": ua, "Accept-Encoding": "identity"}
            h.update(headers or {})
            with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as r:
                return r.status, dict(r.headers), r.read()
        except urllib.error.HTTPError as e:
            if e.code == 304:
                return 304, dict(e.headers), b""
            if e.code == 404:
                raise NotFound(url)
            if e.code < 500 and e.code != 429:
                raise
            last = e
        except Exception as e:  # noqa: BLE001  network errors, timeouts
            last = e
        time.sleep(2 ** (k + 1))
    raise RuntimeError("GET %s failed: %r" % (url, last))


def get(url, **kw):
    return http(url, **kw)[2]


_LIST_RE = re.compile(r'href="([^"]+)"[^\n]*?(\d\d)-(\w{3})-(\d{4}) (\d\d):(\d\d)(?::(\d\d))?\s+(\d+|-)\s*$', re.M)


def list_dir(url):
    """DWD nginx autoindex -> [{name, href, size (None for dirs), mtime (epoch UTC), dir}]. href is kept URL-encoded."""
    page = get(url).decode("utf-8", "replace")
    out = []
    for m in _LIST_RE.finditer(page):
        href = html.unescape(m.group(1))
        if href.startswith(("?", "/", "../", "http")):
            continue
        d, mon, y, hh, mm, ss = m.group(2), m.group(3), m.group(4), m.group(5), m.group(6), m.group(7) or "0"
        t = calendar.timegm((int(y), _MON[mon], int(d), int(hh), int(mm), int(ss)))
        isdir = href.endswith("/")
        out.append({"href": href, "name": urllib.parse.unquote(href.rstrip("/")), "mtime": t, "dir": isdir,
                    "size": None if m.group(8) == "-" else int(m.group(8))})
    return out


def fetch_many(url_items, workers=WORKERS):
    """[(item, url)] -> [(item, bytes | Exception)] in input order; at most `workers` downloads in parallel;
    items not started before --max-minutes expired come back as a TimeoutError."""
    def one(p):
        if expired():
            return p[0], TimeoutError("--max-minutes reached")
        try:
            return p[0], get(p[1])
        except Exception as e:  # noqa: BLE001
            return p[0], e
    with cf.ThreadPoolExecutor(workers) as ex:
        return list(ex.map(one, url_items))


# ------------------------------------------------------------------ shared helpers: files, state, lock
def gz_bytes(raw):
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", fileobj=buf, mode="wb", compresslevel=9, mtime=0) as g:
        g.write(raw)
    return buf.getvalue()


def tar_gz_bytes(entries):
    """[(name, data, mtime)] -> deterministic tar.gz (sorted names, fixed owner/mode, gzip mtime 0)."""
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w", format=tarfile.PAX_FORMAT) as t:
        for name, data, mtime in sorted(entries):
            ti = tarfile.TarInfo(name)
            ti.size, ti.mtime, ti.mode, ti.uname, ti.gname = len(data), int(mtime), 0o644, "", ""
            t.addfile(ti, io.BytesIO(data))
    return gz_bytes(raw.getvalue())


IDX = [None]  # archive_index.WrittenIndex (DIR/state/), set in main()
OUT = [None]  # output dir, for relative paths in the index


def write_atomic(path, data, overwrite=False):
    """Write bytes via tmp + rename; an existing file is kept (append-only) unless overwrite. Returns bytes written.
    "Already stored" = the file exists or the written-index has it (a fresh CI runner has no data files)."""
    rel = os.path.relpath(path, OUT[0])
    if not overwrite and (os.path.exists(path) or IDX[0].has(rel)):
        return 0
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = "%s.%d.tmp" % (path, os.getpid())
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, path)
    IDX[0].add(rel)
    return len(data)


def day_dir(out, *parts, day):
    """DIR/data/<parts>/YYYY/MM/DD for day 'YYYY-MM-DD' or 'YYYYMMDD'."""
    d = day.replace("-", "")
    return os.path.join(out, "data", *parts, d[:4], d[4:6], d[6:8])


def ymd(epoch):
    return dt.datetime.fromtimestamp(epoch, dt.timezone.utc).strftime("%Y%m%d")


class State:
    """name -> (signature, epoch recorded); entries older than STATE_KEEP_S are dropped unless keep_forever."""

    def __init__(self, out, source, keep_forever=False):
        self.path = os.path.join(out, "state", source + "_files.txt")
        self.keep_forever = keep_forever
        self.d = {}
        now = time.time()
        if os.path.exists(self.path):
            with open(self.path, encoding="utf-8") as f:
                for line in f:
                    p = line.rstrip("\n").split("\t")
                    if len(p) == 3 and p[2].isdigit() and (keep_forever or now - int(p[2]) < STATE_KEEP_S):
                        self.d[p[0]] = (p[1], int(p[2]))

    def sig(self, name):
        return self.d.get(name, (None,))[0]

    def set(self, name, sig):
        self.d[name] = (sig, int(time.time()))

    def save(self, listed=None):
        """Write the state; entries still in `listed` (names currently online) are refreshed so they never expire."""
        now = int(time.time())
        if listed is not None:
            for n in listed:
                if n in self.d:
                    self.d[n] = (self.d[n][0], now)
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8", newline="\n") as f:
            for n, (s, t) in sorted(self.d.items()):
                f.write("%s\t%s\t%d\n" % (n, s, t))
        os.replace(tmp, self.path)


def acquire_lock(lock):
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


class Ctx:
    def __init__(self, out, run):
        self.out, self.run = out, run
        self.runid = run.strftime("%Y%m%dT%H%M")
        self.today = run.strftime("%Y%m%d")
        self.files = 0
        self.bytes = 0
        self.failed = 0

    def wrote(self, n):
        if n:
            self.files += 1
            self.bytes += n

    def fail(self, what, err):
        self.failed += 1
        log("  failed %s: %s" % (what, str(err)[:160]))


def sig_ms(it):
    return "%d|%s" % (it["mtime"], it["size"])


def store_raw(ctx, state, items, base_url, folder_of, sig_of=sig_ms, skip=None):
    """Download every item not yet in state and store it RAW at folder_of(item)/<name>; returns #stored.
    items: list_dir entries. State is written after the files (a crash only re-downloads)."""
    todo = [it for it in items if state.sig(it["name"]) != sig_of(it)]
    got = 0
    for it, data in fetch_many([(it, base_url + it["href"]) for it in todo]):
        if isinstance(data, Exception):
            if not isinstance(data, TimeoutError):
                ctx.fail(it["name"], data)
            continue
        ctx.wrote(write_atomic(os.path.join(folder_of(it), it["name"]), data))
        state.set(it["name"], sig_of(it))
        got += 1
    return got


# ------------------------------------------------------------------ source: swsmos
def src_swsmos(ctx):
    base = DWD + "weather/local_forecasts/swsmos/"
    st = State(ctx.out, "swsmos")
    items = list_dir(base)
    files = [i for i in items if re.fullmatch(r"swsmos_\d{14}_opendata\.csv\.bz2", i["name"])]
    n = store_raw(ctx, st, files, base, lambda it: day_dir(ctx.out, "swsmos", day=it["name"][7:15]),
                  sig_of=lambda it: str(it["size"]))
    cat = get(base + "swsKatalog.csv.bz2")
    h = hashlib.sha256(cat).hexdigest()
    if st.sig("swsKatalog.csv.bz2") != h:
        ctx.wrote(write_atomic(os.path.join(ctx.out, "meta", "swsKatalog_%s.csv.bz2" % ctx.today), cat, overwrite=True))
        st.set("swsKatalog.csv.bz2", h)
        n += 1
    st.save(listed={i["name"] for i in files})
    return "%d new hourly files (+catalog if changed)" % n


# ------------------------------------------------------------------ source: cap
CAP_DIFF = ["DISTRICT_EVENT_DIFF", "DISTRICT_CELLS_DIFF", "DISTRICT_DWD_DIFF",
            "COMMUNEUNION_EVENT_DIFF", "COMMUNEUNION_CELLS_DIFF", "COMMUNEUNION_DWD_DIFF"]
CAP_STAT = "DISTRICT_DWD_STAT"
CAP_EMPTY_ZIP = 22  # an empty zip: "no change in this interval"


def _cap_day(name):
    m = re.search(r"_(\d{8})\d{6}_", name)
    return m.group(1) if m else None


def src_cap(ctx):
    base = DWD + "weather/alerts/cap/"
    st = State(ctx.out, "cap")
    new = empty = 0
    errs = []
    for feed in CAP_DIFF + [CAP_STAT]:
        try:
            items = [i for i in list_dir(base + feed + "/")
                     if i["name"].endswith("_DE.zip") and "LATEST" not in i["name"] and _cap_day(i["name"])]
            if feed == CAP_STAT:
                items = sorted(items, key=lambda i: i["name"])[-1:]  # one snapshot per run is the baseline
            keyed = [dict(i, name=i["name"]) for i in items]
            todo = []
            for i in keyed:
                key = feed + "/" + i["name"]
                if st.sig(key) is not None:
                    continue
                if i["size"] is not None and i["size"] <= CAP_EMPTY_ZIP:
                    st.set(key, "empty")
                    empty += 1
                else:
                    todo.append(i)
            for i, data in fetch_many([(i, base + feed + "/" + i["href"]) for i in todo]):
                if isinstance(data, Exception):
                    if not isinstance(data, TimeoutError):
                        ctx.fail(i["name"], data)
                    continue
                ctx.wrote(write_atomic(os.path.join(day_dir(ctx.out, "cap", feed, day=_cap_day(i["name"])), i["name"]), data))
                st.set(feed + "/" + i["name"], str(i["size"]))
                new += 1
        except Exception as e:  # noqa: BLE001  one feed failing does not stop the others
            errs.append("%s: %s" % (feed, str(e)[:100]))
            log("  feed %s failed: %s" % (feed, e))
    st.save()
    if len(errs) == len(CAP_DIFF) + 1:
        raise RuntimeError("all CAP feeds failed: " + "; ".join(errs[:2]))
    return "%d new zips (%d empty diffs skipped), %d feeds failed" % (new, empty, len(errs))


# ------------------------------------------------------------------ source: konrad (bundled per run and product)
def _bundle_source(ctx, source, folder_name, sub_urls):
    """Download all new files of sub_urls [(prefix, url)] and bundle them into ONE tar.gz for this run."""
    st = State(ctx.out, source)
    entries, listed, marks = [], set(), []
    for prefix, url, keep in sub_urls:
        items = [i for i in list_dir(url) if not i["dir"] and keep(i)]
        listed.update(prefix + i["name"] for i in items)
        todo = [i for i in items if st.sig(prefix + i["name"]) != sig_ms(i)]
        for i, data in fetch_many([(i, url + i["href"]) for i in todo]):
            if isinstance(data, Exception):
                if not isinstance(data, TimeoutError):
                    ctx.fail(i["name"], data)
                continue
            entries.append((prefix + i["name"], data, i["mtime"]))
            marks.append((prefix + i["name"], sig_ms(i)))
    if entries:
        path = os.path.join(day_dir(ctx.out, folder_name, day=ctx.today), "%s_%s.tar.gz" % (folder_name, ctx.runid))
        ctx.wrote(write_atomic(path, tar_gz_bytes(entries)))
    for n, s in marks:
        st.set(n, s)
    st.save(listed=listed)
    return len(entries)


def src_konrad(ctx):
    msg = []
    errs = 0
    for source, folder, sub in (("konrad3d", "konrad3d", "weather/radar/konrad3d/"),
                                ("mesocyclones", "mesocyclones", "weather/radar/mesocyclones/")):
        try:
            n = _bundle_source(ctx, source, folder, [("", DWD + sub, lambda i: i["name"].endswith(".xml"))])
            msg.append("%s %d files" % (source, n))
        except Exception as e:  # noqa: BLE001
            errs += 1
            log("  %s failed: %s" % (source, e))
    if errs == 2:
        raise RuntimeError("konrad3d and mesocyclones failed")
    return ", ".join(msg)


# ------------------------------------------------------------------ source: health (store only on content change)
HEALTH = DWD + "climate_environment/health/"
HEALTH_ALERTS = ["s31fg.json", "uvi.json", "biowetter.json", "gt.json"]
HEALTH_EXT = (".json", ".csv", ".xml")
HEALTH_MAX = 1 << 20


def _store_if_changed(ctx, st, group, name, data):
    h = hashlib.sha256(data).hexdigest()
    key = group + "/" + name
    if st.sig(key) == h:
        return 0
    stem, ext = os.path.splitext(name)
    path = os.path.join(day_dir(ctx.out, "health", group, day=ctx.today), "%s_%s%s.gz" % (stem, ctx.runid, ext))
    ctx.wrote(write_atomic(path, gz_bytes(data)))
    st.set(key, h)
    return 1


def src_health(ctx):
    st = State(ctx.out, "health", keep_forever=True)
    jobs = [("alerts", n, HEALTH + "alerts/" + n) for n in HEALTH_ALERTS]
    errs = []
    for group, rel in (("heat", "forecasts/heat/"), ("forecasts", "forecasts/"), ("pollen", "forecasts/pollen/")):
        try:
            for i in list_dir(HEALTH + rel):
                if i["dir"] or i["size"] is None or i["size"] >= HEALTH_MAX or not i["name"].lower().endswith(HEALTH_EXT):
                    continue
                if group == "heat" and not re.fullmatch(r"hwtrend_.*\.json", i["name"]):
                    continue
                jobs.append((group, i["name"], HEALTH + rel + i["href"]))
        except Exception as e:  # noqa: BLE001
            errs.append(rel)
            log("  listing %s failed: %s" % (rel, e))
    changed = 0
    for (group, name, _), data in fetch_many([(j, j[2]) for j in jobs]):
        if isinstance(data, Exception):
            if not isinstance(data, TimeoutError):
                ctx.fail(name, data)
            errs.append(name)
            continue
        changed += _store_if_changed(ctx, st, group, name, data)
    st.save()
    if len(errs) >= len(jobs) + 3:
        raise RuntimeError("all health downloads failed")
    return "%d of %d files changed" % (changed, len(jobs))


# ------------------------------------------------------------------ source: text forecasts
TEXT_TXT_MAX = 100 * 1024  # the big wst04-VHDL20 tables (~400 kB each) are not kept


def src_text(ctx):
    base = DWD + "weather/text_forecasts/"

    def keep_json(i):
        return (i["name"].endswith(".json") and "latest" not in i["name"].lower() and "schema" not in i["name"].lower())

    def keep_txt(i):
        return "LATEST" not in i["name"] and i["size"] is not None and i["size"] <= TEXT_TXT_MAX

    n = _bundle_source(ctx, "text_forecasts", "text_forecasts",
                       [("json/", base + "json/", keep_json), ("txt/", base + "txt/", keep_txt)])
    return "%d new bulletins" % n


# ------------------------------------------------------------------ source: snow4
def src_snow4(ctx):
    base = DWD + "weather/nwp/snow4/"
    st = State(ctx.out, "snow4")
    n = 0
    listed = set()
    for sub in [i for i in list_dir(base) if i["dir"]]:
        items = [i for i in list_dir(base + sub["href"]) if not i["dir"]]
        for i in items:
            i["name"] = sub["name"] + "/" + i["name"]
            listed.add(i["name"])
        # the grid definition is re-touched daily: store it only when its size changes
        sig = (lambda it: str(it["size"])) if sub["name"] == "grid" else sig_ms
        sname = sub["name"]
        for it in items:
            it["_leaf"] = it["name"].split("/", 1)[1]
        todo = [it for it in items if st.sig(it["name"]) != sig(it)]
        for it, data in fetch_many([(it, base + sub["href"] + it["href"]) for it in todo]):
            if isinstance(data, Exception):
                if not isinstance(data, TimeoutError):
                    ctx.fail(it["name"], data)
                continue
            ctx.wrote(write_atomic(os.path.join(day_dir(ctx.out, "snow4", sname, day=ymd(it["mtime"])), it["_leaf"]), data))
            st.set(it["name"], sig(it))
            n += 1
    st.save(listed=listed)
    return "%d new files" % n


# ------------------------------------------------------------------ source: dmo (ICON / ICON-EU point forecasts)
DMO = DWD + "weather/local_forecasts/dmo/"
DMO_PRODUCTS = [  # (folder, product dir, all_stations kmz name regexp, single file template)
    ("icon_gdmog_078_1", "icon", r"ptp_gdmog_078_1_(\d{6})\.kmz", "ptp_gdmog_%s_078_1_%s.kmz"),
    ("icon_gdmog_168_3", "icon", r"ptp_gdmog_168_3_(\d{6})\.kmz", "ptp_gdmog_%s_168_3_%s.kmz"),
    ("iconeu_ldmog_078_1", "icon-eu", r"ptp_ldmog_078_1_(\d{6})\.kmz", "ptp_ldmog_%s_078_1_%s.kmz"),
]
DMO_MISSING_AFTER_S = 6 * 3600  # a 404 for a station file is final only this long after the run was published
NS = {"dwd": "https://opendata.dwd.de/weather/lib/pointforecast_dwd_extension_V1_0.xsd",
      "kml": "http://www.opengis.net/kml/2.2"}


def _dmo_run_key(ddhhmm, published):
    """The DMO file names only carry DDHHMM: take year/month from the publication time (a run is published a few
    hours after its start; a larger day-of-month than the publication day means the previous month)."""
    p = dt.datetime.fromtimestamp(published, dt.timezone.utc)
    day = int(ddhhmm[:2])
    y, m = p.year, p.month
    if day > p.day:
        y, m = (y - 1, 12) if m == 1 else (y, m - 1)
    return "%04d%02d%02d%s" % (y, m, day, ddhhmm[2:4])


def parse_pointforecast(xml_bytes):
    """Small DWD point-forecast KML (DMO single station) -> {issue, time, <element>: [values]} ('-' -> None)."""
    d = "{%s}" % NS["dwd"]
    root = ET.fromstring(xml_bytes)
    row = {"issue": root.find(".//" + d + "IssueTime").text,
           "time": [t.text for t in root.iter(d + "TimeStep")]}
    for fc in root.iter(d + "Forecast"):
        v = fc.find(d + "value")
        if v is not None and v.text:
            row[fc.get(d + "elementName")] = [None if t == "-" else float(t) for t in v.text.split()]
    return row


def _read_kmz(data):
    z = zipfile.ZipFile(io.BytesIO(data))
    return z.read(z.namelist()[0])


def load_mosmix_stations():
    with open(os.path.join(HERE, "mosmix_stations.json"), encoding="utf-8") as f:
        return json.load(f)


def src_dmo(ctx):
    stations = load_mosmix_stations()
    st = State(ctx.out, "dmo")
    msgs, errs = [], 0
    for folder, pdir, rx, tmpl in DMO_PRODUCTS:
        try:
            runs = {}  # 'YYYYMMDDHH' -> (published epoch, 'DDHHMM' as used in the file names)
            for i in list_dir(DMO + pdir + "/all_stations/kmz/"):
                m = re.fullmatch(rx, i["name"])
                if m:
                    runs[_dmo_run_key(m.group(1), i["mtime"])] = (i["mtime"], m.group(1))
            rows, marks, now = [], [], time.time()
            for key in sorted(runs):
                todo = [s for s in stations if st.sig("%s/%s/%s" % (folder, key, s["mosmix_id"])) is None]
                if not todo:
                    continue
                jobs = [(s, DMO + pdir + "/single_stations/%s/kmz/" % s["mosmix_id"] + tmpl % (s["mosmix_id"], runs[key][1]))
                        for s in todo]
                for s, data in fetch_many(jobs):
                    mk = "%s/%s/%s" % (folder, key, s["mosmix_id"])
                    if isinstance(data, NotFound):
                        if now - runs[key][0] > DMO_MISSING_AFTER_S:
                            marks.append((mk, "absent"))
                        continue
                    if isinstance(data, Exception):
                        if not isinstance(data, TimeoutError):
                            ctx.fail(mk, data)
                        continue
                    try:
                        row = parse_pointforecast(_read_kmz(data))
                    except Exception as e:  # noqa: BLE001
                        ctx.fail(mk, e)
                        continue
                    row["station"] = s["mosmix_id"]
                    rows.append(row)
                    marks.append((mk, "ok"))
            if rows:
                rows.sort(key=lambda r: (r["issue"], r["station"]))
                raw = "".join(json.dumps(r, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n" for r in rows)
                path = os.path.join(day_dir(ctx.out, "dmo", folder, day=ctx.today), "%s_%s.jsonl.gz" % (folder, ctx.runid))
                ctx.wrote(write_atomic(path, gz_bytes(raw.encode("utf-8"))))
            for k, v in marks:
                st.set(k, v)
            msgs.append("%s %d rows" % (folder, len(rows)))
        except Exception as e:  # noqa: BLE001
            errs += 1
            log("  dmo %s failed: %s" % (folder, e))
    st.save(listed=None)
    if errs == len(DMO_PRODUCTS):
        raise RuntimeError("all DMO products failed")
    return ", ".join(msgs)


# ------------------------------------------------------------------ source: metno (MET Norway locationforecast)
METNO_URL = "https://api.met.no/weatherapi/locationforecast/2.0/complete?lat=%.4f&lon=%.4f&altitude=%d"
METNO_MIN_INTERVAL = 0.12  # <= ~8 requests/s (limit is 20/s)


def metno_locations():
    """100 bench stations + the home stations (coordinates rounded to 4 decimals as the MET terms require)."""
    locs = {}
    with open(os.path.join(HERE, "stations_bench100.json"), encoding="utf-8") as f:
        for b in json.load(f):
            locs[b["id"]] = (round(b["lat"], 4), round(b["lon"], 4), int(round(b.get("elevation") or 0)))
    for s in load_mosmix_stations():
        if s["mosmix_id"] in HOME:
            loc = (round(s["lat"], 4), round(s["lon"], 4), int(round(s.get("elevation") or 0)))
            if not any(v[:2] == loc[:2] for v in locs.values()):  # identical position as a bench station: skip
                locs["home_" + s["mosmix_id"]] = loc
    return locs


def src_metno(ctx):
    locs = metno_locations()
    st = State(ctx.out, "metno", keep_forever=True)
    rows, new, unchanged, cached, last_t = [], 0, 0, 0, 0.0
    errs = 0
    for sid in sorted(locs):
        if expired():
            break
        # state signature: updated_at;expires (epoch);Last-Modified header
        sig = (st.sig(sid) or "").split(";")
        upd, exp, lm = (sig + ["", "", ""])[:3]
        if exp.isdigit() and time.time() < int(exp):
            cached += 1
            continue
        lat, lon, alt = locs[sid]
        hdr = {"If-Modified-Since": lm} if lm else {}
        wait = METNO_MIN_INTERVAL - (time.monotonic() - last_t)
        if wait > 0:
            time.sleep(wait)
        last_t = time.monotonic()
        try:
            status, h, body = http(METNO_URL % (lat, lon, alt), headers=hdr, ua=UA_METNO)
        except Exception as e:  # noqa: BLE001
            errs += 1
            ctx.fail(sid, e)
            continue
        h = {k.lower(): v for k, v in h.items()}
        try:
            exp_ep = int(email.utils.parsedate_to_datetime(h["expires"]).timestamp()) if "expires" in h else 0
        except (TypeError, ValueError):
            exp_ep = 0
        lm_new = h.get("last-modified", lm)
        if status == 304:
            st.set(sid, ";".join([upd, str(exp_ep), lm_new]))
            unchanged += 1
            continue
        try:
            doc = json.loads(body)
            p = doc["properties"]
            updated = p["meta"]["updated_at"]
        except Exception as e:  # noqa: BLE001
            errs += 1
            ctx.fail(sid, e)
            continue
        st.set(sid, ";".join([updated, str(exp_ep), lm_new]))
        if updated == upd:
            unchanged += 1
            continue
        c = doc.get("geometry", {}).get("coordinates", [None, None, None])
        rows.append({"station": sid, "lat": lat, "lon": lon, "altitude": c[2] if len(c) > 2 else alt,
                     "updated_at": updated, "units": p["meta"].get("units"), "timeseries": p["timeseries"]})
        new += 1
    if rows:
        raw = "".join(json.dumps(r, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n" for r in rows)
        path = os.path.join(day_dir(ctx.out, "metno", day=ctx.today), "metno_%s.jsonl.gz" % ctx.runid)
        ctx.wrote(write_atomic(path, gz_bytes(raw.encode("utf-8"))))
    st.save()
    if errs and errs >= len(locs) - cached:
        raise RuntimeError("all MET Norway requests failed")
    return "%d locations new, %d unchanged, %d cached (Expires), %d errors" % (new, unchanged, cached, errs)


# ------------------------------------------------------------------ main
FUNCS = {"swsmos": src_swsmos, "cap": src_cap, "konrad": src_konrad, "health": src_health, "text": src_text,
         "snow4": src_snow4, "dmo": src_dmo, "metno": src_metno}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out-dir", required=True, metavar="DIR")
    ap.add_argument("--sources", default=",".join(SOURCES), help="comma separated, default all: " + ",".join(SOURCES))
    ap.add_argument("--max-minutes", type=float, default=60, help="stop starting downloads after this (default 60)")
    a = ap.parse_args()
    names = [s.strip() for s in a.sources.split(",") if s.strip()]
    bad = [s for s in names if s not in FUNCS]
    if bad:
        ap.error("unknown source(s): %s (known: %s)" % (",".join(bad), ",".join(SOURCES)))
    out = os.path.abspath(a.out_dir)
    os.makedirs(os.path.join(out, "state"), exist_ok=True)
    # lock lives outside the (git) data dir so it can never be committed
    lock = os.path.join(tempfile.gettempdir(), "dwd_extras_%s.lock" % hashlib.sha1(out.encode()).hexdigest()[:12])
    if not acquire_lock(lock):
        print("another run holds the lock (%s); exiting" % lock, file=sys.stderr)
        return 3
    try:
        _deadline[0] = time.monotonic() + a.max_minutes * 60
        OUT[0] = out
        IDX[0] = archive_index.WrittenIndex(out, "extras")
        ctx = Ctx(out, dt.datetime.now(dt.timezone.utc))
        okc = 0
        for s in names:
            f0, b0, t0 = ctx.files, ctx.bytes, time.monotonic()
            try:
                msg = FUNCS[s](ctx)
                okc += 1
                log("%-7s ok: %s; stored %d files, %d bytes (%.0f s)" % (s, msg, ctx.files - f0, ctx.bytes - b0,
                                                                         time.monotonic() - t0))
            except Exception as e:  # noqa: BLE001  one source never stops the others
                log("%-7s FAILED: %r" % (s, e))
        log("done: %d/%d sources ok, +%d files, %d bytes, %d download failures -> %s" % (
            okc, len(names), ctx.files, ctx.bytes, ctx.failed, out))
        IDX[0].prune()
        return 0 if okc else 1
    finally:
        try:
            os.remove(lock)
        except OSError:
            pass


if __name__ == "__main__":
    sys.exit(main())
