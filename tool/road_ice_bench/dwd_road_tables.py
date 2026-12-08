#!/usr/bin/env py
"""Collector + parser for DWD regional road-weather forecast tables (VHDL70).

Source : https://opendata.dwd.de/weather/text_forecasts/tables/VHDL70_<REGION>_<ddhhmm>.pdf
Output : <DATA_ROOT>/raw/dwd_road_tables/            raw PDFs (cache, skip-if-present)
         <DATA_ROOT>/dataset/dwd_road_tables.jsonl   one row per region x issue x valid hour
         <DATA_ROOT>/dataset/dwd_road_regions.json   region code -> name/band/stations

Pure standard library (the PDFs are Word exports: Flate text streams, WinAnsi
fonts, one absolutely positioned text chunk per cell, so a tiny extractor is
enough; no pypdf/pdfminer needed).

Usage (see dwd_road_tables.md):
  py dwd_road_tables.py                   # collect default states (L,M,P,Q), stations only
  py dwd_road_tables.py --all-regions     # also regions without a road station
  py dwd_road_tables.py --states LMPQ --regions PAMF,LBVR
  py dwd_road_tables.py --update-regions  # rebuild dwd_road_regions.json only
  py dwd_road_tables.py --reparse         # rebuild jsonl from cached raw PDFs
  py dwd_road_tables.py --show FILE.pdf   # print extracted text next to parsed rows
  py dwd_road_tables.py --no-raw --out-dir DIR   # data-repo mode (append-only run .jsonl.gz files, see md)
"""
import argparse
import concurrent.futures as cf
import datetime as dt
import gzip
import json
import os
import re
import sys
import urllib.request
import zlib

import archive_index  # noqa: E402  (WrittenIndex: fresh CI runner, see archive_index.py)

BASE = "https://opendata.dwd.de/weather/text_forecasts/tables/"
DATA_ROOT = os.environ.get(
    "ROAD_ICE_BENCH_ROOT",
    os.path.join(os.environ.get("LOCALAPPDATA", os.path.expanduser("~")), "WeatherEnsemble", "road_ice_bench"),
)
RAW_DIR = os.path.join(DATA_ROOT, "raw", "dwd_road_tables")
DS_DIR = os.path.join(DATA_ROOT, "dataset")
JSONL = os.path.join(DS_DIR, "dwd_road_tables.jsonl")
REGIONS_JSON = os.path.join(DS_DIR, "dwd_road_regions.json")
UA = "road-ice-bench-collector/1.0"

# First letter of the region code = Bundesland (group), 2nd letter = altitude band.
STATE = {"A": "SH", "B": "MV", "C": "HH", "D": "HB", "E": "NI", "F": "BB/BE",
         "H": "NW", "J": "SL", "K": "RP", "L": "HE", "M": "TH", "N": "ST",
         "O": "SN", "P": "BY", "Q": "BW"}
BAND = {"A": "0-200 m", "B": "200-400 m", "C": "400-600 m", "D": "600-800 m",
        "E": "800-1000 m", "F": ">1000 m"}
DEFAULT_STATES = "LMPQ"  # Hessen, Thueringen, Bayern, Baden-Wuerttemberg
IDX = [None]  # archive_index.WrittenIndex of DIR/state/ (out-dir mode), set in main()

# --------------------------------------------------------------------------- PDF
_STR = re.compile(rb"\(((?:\\.|[^\\)])*)\)")


def pdf_pages(data):
    """Return per page a list of (x, y, text) chunks."""
    pages = []
    for m in re.finditer(rb"<<([^>]*?/Filter/FlateDecode[^>]*?)>>\s*stream\r?\n(.*?)endstream", data, re.S):
        try:
            u = zlib.decompress(m.group(2))
        except zlib.error:
            continue
        if b" Tm" not in u:
            continue
        items = []
        for bt in re.finditer(rb"BT(.*?)ET", u, re.S):
            b = bt.group(1)
            tm = re.search(rb"[-\d.]+ [-\d.]+ [-\d.]+ [-\d.]+ ([-\d.]+) ([-\d.]+) Tm", b)
            if not tm:
                continue
            s = b""
            for tj in re.finditer(rb"\[(.*?)\]\s*TJ", b, re.S):
                for p in _STR.finditer(tj.group(1)):
                    s += p.group(1)
            s = re.sub(rb"\\(\d{3})", lambda k: bytes([int(k.group(1), 8)]), s)
            s = re.sub(rb"\\(.)", rb"\1", s)
            items.append((float(tm.group(1)), float(tm.group(2)), s.decode("cp1252", "replace")))
        pages.append(items)
    return pages


def page_lines(items, tol=2.0):
    rows = []
    for x, y, t in sorted(items, key=lambda i: (-i[1], i[0])):
        if not t.strip():
            continue
        if rows and abs(rows[-1][0] - y) < tol:
            rows[-1][1].append((x, t))
        else:
            rows.append([y, [(x, t)]])
    return [(y, sorted(c)) for y, c in rows]


# ------------------------------------------------------------------------ time
def _last_sunday(y, m):
    d = dt.date(y, m, 31)
    while d.weekday() != 6:
        d -= dt.timedelta(days=1)
    return d


def berlin_offset_h(naive_local):
    """UTC offset (1 or 2) of Europe/Berlin for a naive local datetime (EU DST rule)."""
    y = naive_local.year
    start = dt.datetime.combine(_last_sunday(y, 3), dt.time(2))   # 02:00 local -> 03:00
    end = dt.datetime.combine(_last_sunday(y, 10), dt.time(3))    # 03:00 local -> 02:00
    return 2 if start <= naive_local < end else 1


def local_to_utc(naive_local):
    return naive_local - dt.timedelta(hours=berlin_offset_h(naive_local))


def iso_utc(naive_utc):
    return naive_utc.strftime("%Y-%m-%dT%H:%MZ")


# ----------------------------------------------------------------------- parse
def _num(s):
    s = s.replace(" ", "").replace(",", ".")
    try:
        f = float(s)
    except ValueError:
        return None
    return int(f) if f == int(f) else f


def _label(c):
    return "".join(t for x, t in c if 45 <= x < 165).strip()


def _cells(c, xs):
    """Group value chunks (x>=165) into hour columns -> concatenated string."""
    out = [""] * len(xs)
    for x, t in c:
        if x < 165:
            continue
        i = max((k for k in range(len(xs)) if xs[k] <= x + 4), default=0)
        out[i] += t.strip()
    return out


def _hour_header(c):
    hs = [(x, t.strip()) for x, t in c if x >= 165 and re.fullmatch(r"\d\d", t.strip())]
    return hs if len(hs) >= 20 else None


def parse_pdf(data, fname):
    pages = pdf_pages(data)
    if not pages:
        raise ValueError("no text pages")
    m = re.match(r"VHDL70_([A-Z]{4})_(\d{6})\.pdf", os.path.basename(fname))
    code, ddhhmm = m.group(1), m.group(2)
    p0 = page_lines(pages[0])
    meta = {}
    for idx, (y, c) in enumerate(p0):
        txt = " ".join(t for x, t in c[1:]).strip()
        head = c[0][1]
        if head.startswith("ausgegeben"):
            mm = re.search(r"(\d\d)\.(\d\d)\.(\d{4}).*?(\d\d):(\d\d)", " ".join(t for x, t in c))
            meta["issue_local"] = dt.datetime(int(mm[3]), int(mm[2]), int(mm[1]), int(mm[4]), int(mm[5]))
        elif head.startswith("für das Gebiet"):
            meta["area"] = re.sub(r"\s+", " ", txt)
        elif head.startswith("beteilige"):
            st = txt
            for y2, c2 in p0[idx + 1:]:
                if c2[0][1].startswith("Vorhersage") or _hour_header(c2):
                    break
                st += " " + " ".join(t for x, t in c2)
            meta["stations"] = re.sub(r"\s+", " ", st).strip()
    if "issue_local" not in meta:
        raise ValueError("issue time not found")
    issue_local = meta["issue_local"]
    issue_utc = local_to_utc(issue_local)

    # nominal model run time (UTC) from the file name
    dd, hh, mi = int(ddhhmm[:2]), int(ddhhmm[2:4]), int(ddhhmm[4:])
    run = None
    for off in (0, -1):
        y, mo = issue_utc.year, issue_utc.month + off
        if mo == 0:
            y, mo = y - 1, 12
        try:
            cand = dt.datetime(y, mo, dd, hh, mi)
        except ValueError:
            continue
        if cand <= issue_utc + dt.timedelta(hours=1):
            run = cand
            break

    cols = {}      # col index -> dict of fields
    xs = None
    valid_utc = None
    section = None
    for page in pages:
        for y, c in page_lines(page):
            hh_ = _hour_header(c)
            lab = _label(c)
            if hh_:
                xs = [x for x, t in hh_]
                if valid_utc is None:
                    prev, day = None, issue_local.date()
                    valid_utc, valid_loc = [], []
                    for x, t in hh_:
                        h = int(t)
                        if prev is None and h < issue_local.hour:
                            day += dt.timedelta(days=1)
                        elif prev is not None and h < prev:
                            day += dt.timedelta(days=1)
                        prev = h
                        loc = dt.datetime.combine(day, dt.time(h))
                        valid_loc.append(loc)
                        valid_utc.append(local_to_utc(loc))
                    cols = {i: {"valid_local": valid_loc[i].strftime("%Y-%m-%dT%H:00"),
                                "valid_utc": iso_utc(valid_utc[i])} for i in range(len(xs))}
                if lab.startswith("Luftt"):
                    section = "air_t"
                elif lab.startswith("Regen"):
                    section = "rain_mm"
                elif lab.startswith("Schnee"):
                    section = "snow_cm"
                elif lab.startswith("Belag"):
                    section = "belag"
                elif lab.startswith("Bewölkung"):
                    section = "cloud_okta"
                elif lab.startswith("Win"):
                    section = "wind"
                continue
            if xs is None or not lab:
                continue
            if lab.startswith("Belagstemperatur"):
                section = "road_t"
                continue
            cells = _cells(c, xs)
            if section in ("air_t", "road_t", "rain_mm", "snow_cm", "cloud_okta") and lab in ("Max", "Mittel", "Min"):
                stat = {"Max": "max", "Mittel": "mean", "Min": "min"}[lab]
                for i, s in enumerate(cells):
                    cols[i][f"{section}_{stat}"] = _num(s) if s else None
            elif section == "wind":
                key = {"Richtung": "wind_dir", "Geschwindigkeit": "wind_kmh", "Böen": "gust_kmh"}.get(lab)
                if key:
                    for i, s in enumerate(cells):
                        cols[i][key] = (s or None) if key == "wind_dir" else (_num(s) if s else None)
            elif section == "belag":
                key = {"feucht/nass": "road_wet", "Schnee": "road_snow", "Reif": "road_frost",
                       "überfrierende Nässe": "road_freezing_wet", "Glatteis": "road_glaze"}.get(lab)
                if key:
                    for i, s in enumerate(cells):
                        cols[i][key] = 1 if "X" in s else 0
    area = meta.get("area", "")
    mband = re.search(r"(>?\s*\d+\s*(?:-\s*\d+)?\s*m)\s*$", area)
    name = re.sub(r"\s+", " ", area[:mband.start()] if mband else area).strip()
    band = BAND.get(code[1])
    if mband:  # header text wins over the code letter (e.g. QCEW is 800-1000 m)
        b = re.sub(r"\s+", "", mband.group(1)).replace("-", "-").replace("m", " m")
        band = b.replace(">", ">") if b.startswith(">") else b
    rows = []
    for i in sorted(cols):
        r = {"region": code, "region_name": name, "state": STATE.get(code[0]),
             "band_m": band,
             "run_utc": iso_utc(run) if run else None,
             "issue_utc": iso_utc(issue_utc),
             "issue_local": issue_local.strftime("%Y-%m-%dT%H:%M"),
             "lead_h": round((valid_utc[i] - issue_utc).total_seconds() / 3600, 2)}
        r.update(cols[i])
        rows.append(r)
    info = {"code": code, "area": area, "name": name, "band_m": band,
            "state": STATE.get(code[0]), "stations": meta.get("stations", ""),
            "has_station": "Keine Straßenwetterstation" not in meta.get("stations", "")}
    return rows, info


# --------------------------------------------------------------------- network
def http_get(url, tries=5):
    """GET with exponential backoff (1,2,4,8 s) on network/5xx errors."""
    import time
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            code = getattr(e, "code", None)
            if k == tries - 1 or (code is not None and code < 500):
                raise
            time.sleep(2 ** k)


def list_remote():
    html = http_get(BASE).decode("latin-1")
    out = {}
    for n, reg, ts in re.findall(r'href="(VHDL70_([A-Z]{4})_(\d{6})\.pdf)"', html):
        out.setdefault(reg, set()).add(n)
    return {k: sorted(v) for k, v in out.items()}


def load_regions():
    if os.path.exists(REGIONS_JSON):
        with open(REGIONS_JSON, encoding="utf-8") as f:
            return json.load(f)
    return {}


def save_regions(reg):
    os.makedirs(os.path.dirname(REGIONS_JSON), exist_ok=True)
    with open(REGIONS_JSON, "w", encoding="utf-8") as f:
        json.dump(dict(sorted(reg.items())), f, ensure_ascii=False, indent=1)


def update_regions(remote):
    """Download the newest table of every region and (re)build the region map."""
    reg = {}

    def one(item):
        code, names = item
        n = names[-1]
        try:
            return parse_pdf(http_get(BASE + n), n)[1]
        except Exception as e:  # noqa: BLE001
            print("  region", code, "failed:", e, file=sys.stderr)

    with cf.ThreadPoolExecutor(6) as ex:
        for info in ex.map(one, remote.items()):
            if info:
                reg[info["code"]] = info
    save_regions(reg)
    print(f"regions: {len(reg)} -> {REGIONS_JSON}")
    return reg


# ------------------------------------------------------------------------ main
LOCK = os.path.join(DS_DIR, "dwd_road_tables.lock")
STATE_FILE = os.path.join(DS_DIR, "dwd_road_tables_processed.txt")
LOCK_STALE_S = 2 * 3600
STATE_KEEP_S = 7 * 86400


def acquire_lock():
    """Exclusive lock file; a lock older than 2 h is considered stale and taken over."""
    import time
    for _ in range(2):
        try:
            fd = os.open(LOCK, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, str(os.getpid()).encode())
            os.close(fd)
            return True
        except FileExistsError:
            try:
                if time.time() - os.path.getmtime(LOCK) > LOCK_STALE_S:
                    os.remove(LOCK)
                    continue
            except OSError:
                pass
            return False
    return False


def release_lock():
    try:
        os.remove(LOCK)
    except OSError:
        pass


def load_state():
    """filename -> epoch seconds when it was recorded (successfully downloaded AND parsed)."""
    import time
    st, now = {}, time.time()
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, encoding="utf-8") as f:
            for line in f:
                parts = line.strip().split("\t")
                if len(parts) == 2 and parts[1].isdigit() and now - int(parts[1]) < STATE_KEEP_S:
                    st[parts[0]] = int(parts[1])
    return st


def save_state(st):
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        for n, t in sorted(st.items()):
            f.write(f"{n}\t{t}\n")
    os.replace(tmp, STATE_FILE)


def existing_keys():
    keys = set()
    if os.path.exists(JSONL):
        with open(JSONL, encoding="utf-8") as f:
            for line in f:
                try:
                    r = json.loads(line)
                except ValueError:
                    continue
                keys.add((r["region"], r["issue_utc"], r["valid_utc"]))
    return keys


def _day_dir(out_dir, day):
    return os.path.join(out_dir, "data", day[:4], day[5:7], day[8:10])


def _row_key(r):
    return (r["region"], r["issue_utc"], r["valid_utc"])


def _read_gz(path):
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            try:
                yield json.loads(line)
            except ValueError:
                continue


def stored_files(out_dir, first_day, last_day):
    """Stored files (chronological) of run-date dirs first_day..last_day (YYYY-MM-DD) plus legacy daily files
    DIR/data/YYYY/MM/dwd_road_tables_YYYY-MM-DD.jsonl.gz of those days."""
    d, end, out = dt.date.fromisoformat(first_day), dt.date.fromisoformat(last_day), []
    while d <= end:
        s = d.isoformat()
        legacy = os.path.join(out_dir, "data", s[:4], s[5:7], f"dwd_road_tables_{s}.jsonl.gz")
        if os.path.exists(legacy):
            out.append(legacy)
        dd = _day_dir(out_dir, s)
        if os.path.isdir(dd):
            out.extend(os.path.join(dd, n) for n in sorted(os.listdir(dd)) if n.endswith(".jsonl.gz"))
        d += dt.timedelta(days=1)
    return out


def write_run(out_dir, rows, run=None):
    """Append-only: add ONE new immutable file DIR/data/YYYY/MM/DD/dwd_road_tables_<run yyyymmddThhmm>.jsonl.gz
    (DD = date of the run) with the rows whose (region, issue_utc, valid_utc) is not stored yet. Existing files
    are never rewritten (git history grows by new rows only); first stored row wins. Sorted, gzip mtime=0, no
    file written without new rows. Returns the number of new rows."""
    new = {}
    for r in rows:
        new.setdefault(_row_key(r), r)
    if not new:
        return 0
    run = run or dt.datetime.now(dt.timezone.utc)
    days = sorted(r["issue_utc"][:10] for r in new.values())
    for p in stored_files(out_dir, days[0], max(days[-1], run.strftime("%Y-%m-%d"))):
        for r in _read_gz(p):
            new.pop(_row_key(r), None)
    if not new:
        return 0
    dd = _day_dir(out_dir, run.strftime("%Y-%m-%d"))
    os.makedirs(dd, exist_ok=True)
    stem = "dwd_road_tables_" + run.strftime("%Y%m%dT%H%M")
    path, n = os.path.join(dd, stem + ".jsonl.gz"), 1
    # two runs in the same minute; the index also covers a file that is on Drive but not restored locally
    while os.path.exists(path) or IDX[0].has(os.path.relpath(path, out_dir)):
        n += 1
        path = os.path.join(dd, f"{stem}-{n}.jsonl.gz")
    tmp = path + ".tmp"
    with open(tmp, "wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=9, mtime=0) as gz:
            for k in sorted(new):
                gz.write((json.dumps(new[k], ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))
    os.replace(tmp, path)
    IDX[0].add(os.path.relpath(path, out_dir))
    return len(new)


def read_rows(out_dir, first_day, last_day):
    """Reader helper: all rows of the run-date dirs first_day..last_day (YYYY-MM-DD) incl. legacy daily files,
    deduplicated on (region, issue_utc, valid_utc), first stored wins, sorted."""
    seen = {}
    for p in stored_files(out_dir, first_day, last_day):
        for r in _read_gz(p):
            seen.setdefault(_row_key(r), r)
    return [seen[k] for k in sorted(seen)]


def append_rows(rows, keys):
    new = [r for r in rows if (r["region"], r["issue_utc"], r["valid_utc"]) not in keys]
    if new:
        with open(JSONL, "a", encoding="utf-8", newline="\n") as f:
            for r in new:
                f.write(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n")
                keys.add((r["region"], r["issue_utc"], r["valid_utc"]))
    return len(new)


def show(path):
    data = open(path, "rb").read()
    for pi, items in enumerate(pdf_pages(data)):
        print(f"===== raw extracted text, page {pi} (y | x:text ...) =====")
        for y, c in page_lines(items):
            print(f"{y:7.1f} | " + " ".join(f"{x:.0f}:{t}" for x, t in c))
    rows, info = parse_pdf(data, path)
    print("===== region info =====")
    print(json.dumps(info, ensure_ascii=False, indent=1))
    print("===== parsed rows =====")
    for r in rows:
        print(json.dumps(r, ensure_ascii=False))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--states", default=DEFAULT_STATES, help="first letters of region codes (default LMPQ = HE,TH,BY,BW)")
    ap.add_argument("--regions", default="", help="comma separated explicit region codes (overrides --states)")
    ap.add_argument("--all-regions", action="store_true", help="include regions without road-weather station")
    ap.add_argument("--no-raw", action="store_true", help="do not keep raw PDFs (then re-runs re-download)")
    ap.add_argument("--update-regions", action="store_true", help="only rebuild region map")
    ap.add_argument("--reparse", action="store_true", help="rebuild jsonl from cached raw PDFs")
    ap.add_argument("--show", metavar="PDF", help="print raw text + parsed rows for one PDF")
    ap.add_argument("--out-dir", metavar="DIR", help="data-repo mode: daily gzip files in DIR/data, state in DIR/state, "
                    "region map in DIR/meta (no raw PDFs, no jsonl)")
    ap.add_argument("--workers", type=int, default=6, help="parallel downloads (default 6, max 6)")
    a = ap.parse_args()
    a.workers = max(1, min(6, a.workers))

    if a.show:
        return show(a.show)
    global LOCK, STATE_FILE, REGIONS_JSON
    if a.out_dir:
        if a.reparse:
            ap.error("--reparse is not supported with --out-dir")
        a.no_raw = True
        out = os.path.abspath(a.out_dir)
        os.makedirs(os.path.join(out, "state"), exist_ok=True)
        os.makedirs(os.path.join(out, "meta"), exist_ok=True)
        STATE_FILE = os.path.join(out, "state", "processed.txt")
        REGIONS_JSON = os.path.join(out, "meta", "dwd_road_regions.json")
        IDX[0] = archive_index.WrittenIndex(out, "road_tables")
        import hashlib
        import tempfile
        # lock lives outside the (git) data dir so it can never be committed
        LOCK = os.path.join(tempfile.gettempdir(), "dwd_road_tables_%s.lock" % hashlib.sha1(out.encode()).hexdigest()[:12])
    else:
        os.makedirs(RAW_DIR, exist_ok=True)
        os.makedirs(DS_DIR, exist_ok=True)
    if not acquire_lock():
        print("another run holds the lock (%s); exiting" % LOCK, file=sys.stderr)
        return 3
    try:
        work(a)
    finally:
        release_lock()


def work(a):

    if a.reparse:
        if os.path.exists(JSONL):
            os.replace(JSONL, JSONL + ".bak")
        keys, n = set(), 0
        for fn in sorted(os.listdir(RAW_DIR)):
            if fn.startswith("VHDL70_") and fn.endswith(".pdf"):
                try:
                    n += append_rows(parse_pdf(open(os.path.join(RAW_DIR, fn), "rb").read(), fn)[0], keys)
                except Exception as e:  # noqa: BLE001
                    print("parse failed", fn, e, file=sys.stderr)
        print(f"reparsed: {n} rows")
        return

    remote = list_remote()
    regions = load_regions()
    if a.update_regions or not regions:
        regions = update_regions(remote)
        if a.update_regions:
            return

    if a.regions:
        wanted = [r.strip().upper() for r in a.regions.split(",") if r.strip()]
    else:
        wanted = [c for c in regions if c[0] in a.states.upper()
                  and (a.all_regions or regions[c].get("has_station"))]
    import time
    state = load_state()
    todo = []
    for code in wanted:
        for n in remote.get(code, []):
            if n not in state and (a.out_dir or not os.path.exists(os.path.join(RAW_DIR, n))):
                todo.append(n)
    print(f"regions: {len(wanted)}, remote files: {sum(len(remote.get(c, [])) for c in wanted)}, new: {len(todo)}")

    keys = existing_keys() if not a.out_dir else set()
    pending = []  # out-dir mode: parsed rows not yet written
    added = failed = downloaded = 0

    def flush():
        nonlocal added, pending
        if a.out_dir and pending:
            added += write_run(a.out_dir, pending)
            pending = []

    def fetch(n):
        try:
            return n, http_get(BASE + n)
        except Exception as e:  # noqa: BLE001
            return n, e

    def results():
        with cf.ThreadPoolExecutor(a.workers) as ex:
            for i in range(0, len(todo), 64):  # bounded batches keep memory small
                yield from ex.map(fetch, todo[i:i + 64])

    if True:
        for n, data in results():
            if isinstance(data, Exception):
                failed += 1
                print("download failed", n, data, file=sys.stderr)
                continue
            try:
                rows, info = parse_pdf(data, n)
            except Exception as e:  # noqa: BLE001
                failed += 1
                print("parse failed", n, e, file=sys.stderr)
                continue
            if not a.no_raw:
                with open(os.path.join(RAW_DIR, n), "wb") as f:
                    f.write(data)
            if a.out_dir:
                pending.extend(rows)
            else:
                added += append_rows(rows, keys)
            state[n] = int(time.time())
            downloaded += 1
            if downloaded % 200 == 0 and not a.out_dir:  # out-dir mode: one run file at the end
                flush()  # rows first, then state: a crash re-downloads rather than loses data
                save_state(state)
    flush()
    save_state(state)
    print(f"done: downloaded {downloaded} files, +{added} rows, {failed} failures -> {a.out_dir or JSONL}")


if __name__ == "__main__":
    main()
