#!/usr/bin/env python3
"""Archive POINT values (not grids) of three short-lived DWD gridded products at the benchmark stations.

    py dwd_grib_archive.py --product warnmos|health|rv --out-dir DIR [--max-minutes N] [--force] [--crop]

RAW: every source file is also kept UNCHANGED (byte copy of the download, one download per file per run, the same bytes
are decoded for the points) at DIR/data/<product>_raw/YYYY/MM/DD/<original file name>, registered in the written-index
(state/written_dwd_grib_<product>.txt), so a fresh runner never downloads a file again:
  warnmos_raw : WarnMOS*.grb2.bz2 (~15.5 MB each)          health_raw : every climate_environment/health/forecasts/*.bin
                                                             (+ heat/ and pollen/ files that fetch_dwd_extras.py does not keep)
  rv_raw      : composite_rv_*.tar (~4.4 MB each, full Germany)

  warnmos : WarnMOS<YYYYMMDDHH>00.grb2.bz2 (hourly, kept ~48 h)  https://opendata.dwd.de/weather/local_forecasts/warnmos/
  health  : climate_environment/health/forecasts/*.bin  (GRIB2: UV index ICON-global/ICON-EU, gefuehlte Temperatur, sul)
  rv      : weather/radar/composite/rv/composite_rv_YYYYMMDD_HHMM.tar (every 5 min, ~2 days; HDF5 ODIM files, NOT RADOLAN)

Points: tool/road_ice_bench/grib_points.json (109 stations). Needs numpy + eccodes (warnmos, health) and numpy + h5py (rv):
  pip install eccodes numpy h5py
Output (DIR is the data repo checkout, same conventions as dwd_road_stations.py; files are append-only and never rewritten):
  DIR/data/warnmos/YYYY/MM/DD/warnmos_<yyyymmddhh>.jsonl.gz                 one file per issue, one row per station
  DIR/data/health_<product>/YYYY/MM/DD/health_<product>_<yyyymmdd_issue>.jsonl.gz   one file per product issue
  DIR/data/rv_points/YYYY/MM/DD/rv_points_<first issue yyyymmddThhmm>.jsonl.gz     rows per (issue, station), <=72 issues/file
  DIR/data/rv_crop/YYYY/MM/DD/rv_crop_<first issue yyyymmddThhmm>.npz              200x200 km crop uint16 per (issue, lead), ONLY with --crop (default off)
  DIR/meta/dwd_grib_grids.json     grid hash -> {product, grid keys, station -> [index, lat, lon, km]} (grid point actually used)
  DIR/meta/dwd_grib_params.json    product -> param key -> GRIB metadata (name, units, shortName, paramId, threshold ...)
  DIR/state/dwd_grib_<product>_files.txt   remote name -> signature seen;  DIR/state/grid_<hash>.json  cached nearest indices
See dwd_grib_archive.md. Exit codes: 0 ok, 1 failures, 3 another run holds the lock.
"""
import argparse
import bz2
import datetime as dt
import gzip
import hashlib
import io
import json
import math
import os
import re
import shutil
import sys
import tarfile
import tempfile
import time
import urllib.parse
import urllib.request
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import dwd_road_stations as rs  # noqa: E402  (lock, state, http helpers)
import archive_index  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
POINTS = os.path.join(HERE, "grib_points.json")
UA = "road-ice-bench-collector/1.0"
WARNMOS_URL = "https://opendata.dwd.de/weather/local_forecasts/warnmos/"
HEALTH_URL = "https://opendata.dwd.de/climate_environment/health/forecasts/"
RV_URL = "https://opendata.dwd.de/weather/radar/composite/rv/"
MAX_POINT_KM = 15.0          # nearest grid point farther than this -> station skipped for that grid
RV_CHUNK_ISSUES = 72         # issues per rv output file (6 h)
RV_CROP_CENTRE = (50.45, 9.95)
RV_CROP_KM = 200
RV_THIN_MB_PER_DAY = 150     # see dwd_grib_archive.md: when exceeded, thin crop leads of non-quarter-hour issues
RV_THIN = False              # measured size is far below the limit -> all leads kept


# ------------------------------------------------------------------ helpers
def load_points():
    with open(POINTS, encoding="utf-8") as f:
        return json.load(f)["points"]


def download(url, dest, tries=4):
    """Stream a URL to a file with retries; returns size."""
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=120) as r, \
                    open(dest, "wb") as f:
                shutil.copyfileobj(r, f, 1 << 20)
            return os.path.getsize(dest)
        except Exception as e:  # noqa: BLE001
            code = getattr(e, "code", None)
            if k == tries - 1 or (code is not None and code < 500):
                raise
            time.sleep(2 ** k)


IDX = [None]  # archive_index.WrittenIndex (DIR/state/), set in main()
OUT = [None]  # output dir, for relative paths in the index


def _rel(path):
    return os.path.relpath(path, OUT[0])


def write_gz_jsonl(path, rows):
    """Deterministic gzip (level 9, mtime 0, no name) of compact json lines; refuses to overwrite.
    "Already stored" = the file exists or the written-index has it (a fresh CI runner has no data files)."""
    if os.path.exists(path) or IDX[0].has(_rel(path)):
        return 0
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=9, mtime=0) as gz:
            for r in rows:
                gz.write((json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))
    os.replace(tmp, path)
    IDX[0].add(_rel(path))
    return os.path.getsize(path)


def day_dir(out, name, day):
    """day = 'YYYYMMDD'"""
    return os.path.join(out, "data", name, day[:4], day[4:6], day[6:8])


def read_json(path, default):
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    return default


def write_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        json.dump(obj, f, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        f.write("\n")
    os.replace(tmp, path)


def list_dir(url, pattern):
    """name -> 'mtime|size' from an nginx directory listing; pattern = regex with one group for the file name."""
    html = rs.http_get(url).decode("latin-1")
    out = {}
    for m in re.finditer(r'href="(' + pattern + r')"[^\n]*?(\d\d-\w{3}-\d{4} \d\d:\d\d(?::\d\d)?)\s+(\d+)', html):
        out[urllib.parse.unquote(m.group(1))] = f"{m.group(len(m.groups()) - 1)}|{m.group(len(m.groups()))}"
    return out


def km(la1, lo1, la2, lo2):
    return math.hypot((la1 - la2) * 111.2, (lo1 - lo2) * 111.2 * math.cos(math.radians(la1)))


def fmt(v):
    """float -> compact number (int when integral)."""
    v = round(float(v), 4)
    return int(v) if v == int(v) else v


# --------------------------------------------------------------- GRIB part
def grid_hash(h, ec):
    """Hash of the grid definition of one message (independent of the parameter)."""
    keys = ["gridType", "Ni", "Nj", "numberOfDataPoints", "latitudeOfFirstGridPointInDegrees",
            "longitudeOfFirstGridPointInDegrees", "latitudeOfLastGridPointInDegrees",
            "longitudeOfLastGridPointInDegrees", "scanningMode", "iDirectionIncrementInDegrees",
            "jDirectionIncrementInDegrees", "orientationOfTheGridInDegrees", "LaDInDegrees", "DxInMetres",
            "DyInMetres", "uuidOfHGrid", "numberOfGridInReference"]
    parts = []
    for k in keys:
        try:
            if ec.codes_is_defined(h, k):
                parts.append(f"{k}={ec.codes_get(h, k)}")
        except Exception:  # noqa: BLE001
            pass
    return hashlib.sha1("|".join(parts).encode()).hexdigest()[:12], parts


class GridCache:
    """station -> (flat index, grid lat, grid lon, km) per grid hash; persisted in state/grid_<hash>.json."""

    def __init__(self, out, product, points):
        self.out, self.product, self.points = out, product, points
        self.mem = {}

    def get(self, h, ec):
        gh, parts = grid_hash(h, ec)
        if gh in self.mem:
            return gh, self.mem[gh]
        path = os.path.join(self.out, "state", f"grid_{gh}.json")
        doc = read_json(path, None)
        if doc is None:
            import numpy as np
            lat = ec.codes_get_array(h, "latitudes").astype("float64")
            lon = ec.codes_get_array(h, "longitudes").astype("float64")
            lon = np.where(lon > 180, lon - 360, lon)
            m = {}
            for p in self.points:
                dy = (lat - p["lat"]) * 111.2
                dx = (lon - p["lon"]) * 111.2 * math.cos(math.radians(p["lat"]))
                i = int(np.argmin(dx * dx + dy * dy))
                d = math.hypot(dx[i], dy[i])
                if d <= MAX_POINT_KM:
                    m[p["id"]] = [i, round(float(lat[i]), 4), round(float(lon[i]), 4), round(d, 2)]
            doc = {"product": self.product, "grid": parts, "points": m}
            write_json(path, doc)
            meta_path = os.path.join(self.out, "meta", "dwd_grib_grids.json")
            meta = read_json(meta_path, {})
            meta[gh] = {"products": sorted(set(meta.get(gh, {}).get("products", []) + [self.product])),
                        "grid": parts, "stations": m}
            write_json(meta_path, meta)
        self.mem[gh] = doc["points"]
        return gh, doc["points"]


def _g(h, ec, k):
    try:
        return ec.codes_get(h, k) if ec.codes_is_defined(h, k) else None
    except Exception:  # noqa: BLE001
        return None


def _thr(x):
    return "%g" % x


def param_key(h, ec):
    """Key = shortName + [_<level>] + [_gt<thr>|_lt<thr>|_between<lo>-<hi>] + [_<stat><len>h]; plus a metadata dict.
    Probability messages (PDT 4.9): probabilityType 0 below lowerLimit, 1 above upperLimit, 2 between, 3 above lower,
    4 below-or-equal upper. Statistical processing (PDT 4.8/4.9): _<avg|acc|max|min|...>."""
    sn = _g(h, ec, "shortName")
    lev = _g(h, ec, "level")
    tol = _g(h, ec, "typeOfLevel")
    pdt = _g(h, ec, "productDefinitionTemplateNumber")
    key = sn
    meta = {"shortName": sn, "paramId": _g(h, ec, "paramId"), "name": _g(h, ec, "name"), "units": _g(h, ec, "units"),
            "typeOfLevel": tol, "level": lev, "pdt": pdt}
    if lev not in (None, 0) and tol != "surface":
        key += f"_{lev}"
    if pdt in (9, 5):
        pt = _g(h, ec, "probabilityType")
        lo, hi = _g(h, ec, "lowerLimit"), _g(h, ec, "upperLimit")
        meta.update(probabilityType=pt, lowerLimit=lo, upperLimit=hi)
        if pt == 0:
            key += "_lt" + _thr(lo)
        elif pt == 1:
            key += "_gt" + _thr(hi)
        elif pt == 2:
            key += f"_between{_thr(lo)}-{_thr(hi)}"
        elif pt == 3:
            key += "_ge" + _thr(lo)
        elif pt == 4:
            key += "_le" + _thr(hi)
    if pdt in (8, 9, 11, 12):
        stat = {0: "avg", 1: "acc", 2: "max", 3: "min", 4: "diff"}.get(_g(h, ec, "typeOfStatisticalProcessing"), "stat")
        ln = _g(h, ec, "lengthOfTimeRange")
        unit = {0: "m", 1: "h", 2: "d"}.get(_g(h, ec, "indicatorOfUnitForTimeRange"), "u")
        meta.update(statistic=stat, lengthOfTimeRange=ln, timeRangeUnit=unit)
        if ln is not None and (pdt in (9, 11, 12) or stat not in ("max",)):
            key += f"_{stat}{ln}{unit}"
        elif stat == "max":
            key += f"_max{ln}{unit}"
    return key, meta


def step_hours(h, ec):
    """Hours from the reference time (dataDate/dataTime) to the END of the message's valid interval."""
    def ts(d, t):
        return dt.datetime(d // 10000, d // 100 % 100, d % 100, t // 100, t % 100)
    ref = ts(_g(h, ec, "dataDate"), _g(h, ec, "dataTime"))
    val = ts(_g(h, ec, "validityDate"), _g(h, ec, "validityTime"))
    return int(round((val - ref).total_seconds() / 3600))


def decode_grib(path, product, points, cache, nodata):
    """-> (issue 'YYYYMMDDHH', {station: {param: {step: value}}}, {param: meta}); nodata(v) tells missing values."""
    import eccodes as ec
    rows = {p["id"]: {} for p in points}
    pmeta = {}
    issue = None
    n = 0
    with open(path, "rb") as f:
        while True:
            h = ec.codes_grib_new_from_file(f)
            if h is None:
                break
            try:
                n += 1
                d, t = _g(h, ec, "dataDate"), _g(h, ec, "dataTime")
                issue = f"{d:08d}{t // 100:02d}"
                key, meta = param_key(h, ec)
                gh, idx = cache.get(h, ec)
                meta["grid"] = gh
                base = key
                c = 1
                while key in pmeta and pmeta[key] != meta:  # distinct fields with the same key (should not happen)
                    c += 1
                    key = f"{base}#{c}"
                pmeta[key] = meta
                st = str(step_hours(h, ec))
                vals = ec.codes_get_values(h)
                for sid, (i, _la, _lo, _d) in idx.items():
                    v = float(vals[i])
                    rows[sid].setdefault(key, {})[st] = None if nodata(v) else fmt(v)
            finally:
                ec.codes_release(h)
    if not n:
        raise ValueError("no GRIB messages")
    rows = {k: {pk: dict(sorted(sv.items(), key=lambda kv: int(kv[0]))) for pk, sv in sorted(v.items())}
            for k, v in rows.items() if v}
    return issue, rows, pmeta


def merge_params(out, product, pmeta):
    path = os.path.join(out, "meta", "dwd_grib_params.json")
    doc = read_json(path, {})
    cur = doc.setdefault(product, {})
    changed = False
    for k, m in pmeta.items():
        if cur.get(k) != m:
            cur[k] = m
            changed = True
    if changed:
        write_json(path, doc)


def bz2_to_file(src, dst):
    with bz2.open(src, "rb") as a, open(dst, "wb") as b:
        shutil.copyfileobj(a, b, 1 << 20)


def collect_warnmos(a, out, points, deadline):
    remote = list_dir(WARNMOS_URL, r"(WarnMOS\d{12}\.grb2\.bz2)")
    return _collect_grib(a, out, points, deadline, "warnmos", remote, WARNMOS_URL,
                         issue_of=lambda n: re.search(r"WarnMOS(\d{10})", n).group(1),
                         nodata=lambda v: v < -8.5 or v >= 9998, bz=True,
                         path_of=lambda issue, n: os.path.join(day_dir(out, "warnmos", issue[:8]), f"warnmos_{issue}.jsonl.gz"),
                         raw_product="warnmos_raw", raw_day=lambda n: re.search(r"WarnMOS(\d{8})", n).group(1))


def _mtime_day(sig):
    """'dd-Mon-yyyy hh:mm|size' (nginx listing) -> 'YYYYMMDD'; used when the file name has no issue stamp."""
    return dt.datetime.strptime(sig.split("|")[0].split()[0], "%d-%b-%Y").strftime("%Y%m%d")


def collect_health(a, out, points, deadline):
    """Every .bin in forecasts/ is kept RAW (incl. gmi_uvi_global, which is not decoded: no lat/lon without the ICON grid
    file). The ICON-EU decodable ones are also turned into point values. heat/ and pollen/ files that fetch_dwd_extras.py
    does not keep (it keeps the json/csv/xml there) are kept RAW too. Keys in state: file name, or 'heat/<name>'."""
    remote = {}  # key -> (url dir, file name, listing signature, day YYYYMMDD, product or None)
    for n, sig in list_dir(HEALTH_URL, r"(Z__C_EDZW_[^\"]+?\.bin)").items():
        m = re.search(r"grb02,([a-z]+_[a-z]+_[a-z]+)__\d+_\d+_(\d{10})_HPC\.bin", n)
        if m:  # issue stamp yymmddhh -> day
            remote[n] = (HEALTH_URL, n, sig, "20" + m.group(2)[:6], m.group(1))
        else:
            remote[n] = (HEALTH_URL, n, sig, _mtime_day(sig), None)
    for sub, skip in (("heat/", r"hwtrend_.*\.json"), ("pollen/", r".*\.(json|csv|xml)")):
        for n, sig in list_dir(HEALTH_URL + sub, r"([^\"/]+)").items():
            if re.fullmatch(skip, n, re.I):  # stored by fetch_dwd_extras.py
                continue
            remote[sub + n] = (HEALTH_URL + sub, n, sig, _mtime_day(sig), None)
    state_path = os.path.join(out, "state", "dwd_grib_health_files.txt")
    state = {} if a.force else rs.load_state(state_path)
    cache = GridCache(out, "health", points)
    todo = [k for k in sorted(remote) if state.get(k, ("",))[0] != remote[k][2]]
    if a.max_files:
        todo = todo[:a.max_files]
    print(f"health: remote {len(remote)} files, new {len(todo)}")
    done = {}
    failed = 0
    for k in todo:
        if time.time() > deadline:
            print("health: time budget reached, stopping")
            break
        base, n, sig, day, prod = remote[k]
        tmp = tempfile.mkdtemp(prefix="dwdgrib_")
        try:
            p = os.path.join(tmp, "f.bin")
            size = download(base + urllib.request.quote(n), p)
            archive_index.store_raw(out, IDX[0], "health_raw", day, n, p)
            with open(p, "rb") as f:
                is_grib = f.read(4) == b"GRIB"
            if prod is None or prod.startswith("gmi_") or not is_grib:
                print(f"health: raw {k[:70]} {size >> 10} KiB (no point extraction)")
                done[k] = sig
                continue
            # health nodata: GRIB bitmap / missing values and the -1 used for undefined cells
            issue, rows, pmeta = decode_grib(p, "health_" + prod, points, cache, nodata=lambda v: v < -0.5 or v >= 9998)
            path = os.path.join(day_dir(out, "health_" + prod, day), f"health_{prod}_{day}.jsonl.gz")
            ts = re.search(r"EDZW_(\d+)_", n).group(1)  # EDZW file creation stamp (issue time of this field)
            sz = write_gz_jsonl(path, ({"id": k2, "issue": issue, "file_ts": ts, "v": v} for k2, v in sorted(rows.items())))
            merge_params(out, "health_" + prod, pmeta)
            print(f"health: {n[:60]} {size >> 10} KiB -> {sz} B, {len(rows)} stations, {len(pmeta)} params")
            done[k] = sig
        except Exception as e:  # noqa: BLE001
            failed += 1
            print("health failed", k, repr(e), file=sys.stderr)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
    now = int(time.time())
    for k, sig in done.items():
        state[k] = (sig, now)
    rs.save_state(state_path, {k: v for k, v in state.items() if k in remote})
    print(f"done: +{len(done)} files, {failed} failures")
    return 1 if failed else 0


def _collect_grib(a, out, points, deadline, product, remote, base_url, issue_of, nodata, bz, path_of, raw_product, raw_day):
    state_path = os.path.join(out, "state", f"dwd_grib_{product}_files.txt")
    state = {} if a.force else rs.load_state(state_path)
    todo = [n for n in sorted(remote) if state.get(n, ("",))[0] != remote[n]]
    if a.max_files:
        todo = todo[:a.max_files]
    print(f"{product}: remote {len(remote)} files, new {len(todo)}")
    cache = GridCache(out, product, points)
    done, failed, total = {}, 0, 0
    for n in todo:
        if time.time() > deadline:
            print(f"{product}: time budget reached, stopping")
            break
        tmp = tempfile.mkdtemp(prefix="dwdgrib_")
        try:
            raw = os.path.join(tmp, "raw")
            size = download(base_url + n, raw)
            archive_index.store_raw(out, IDX[0], raw_product, raw_day(n), n, raw)  # the source file, unchanged
            src = raw
            if bz:
                src = os.path.join(tmp, "f.grb2")
                bz2_to_file(raw, src)
                os.remove(raw)
            issue, rows, pmeta = decode_grib(src, product, points, cache, nodata)
            path = path_of(issue_of(n), n)
            sz = write_gz_jsonl(path, ({"id": k, "issue": issue, "v": v} for k, v in sorted(rows.items())))
            merge_params(out, product, pmeta)
            total += sz
            print(f"{product}: {n} {size >> 10} KiB -> {sz} B, {len(rows)} stations, {len(pmeta)} params")
            done[n] = remote[n]
        except Exception as e:  # noqa: BLE001
            failed += 1
            print(f"{product} failed", n, repr(e), file=sys.stderr)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
    now = int(time.time())
    for n, sig in done.items():
        state[n] = (sig, now)
    rs.save_state(state_path, {n: v for n, v in state.items() if n in remote})
    print(f"done: +{len(done)} files, {total} bytes written, {failed} failures")
    return 1 if failed and failed > max(2, len(todo) // 10) else 0


# ------------------------------------------------------------------- RV part
_A, _B = 6378137.0, 6356752.3142451802
_E = math.sqrt(1 - _B * _B / _A / _A)
_X0, _Y0 = 543196.83521776402, 3622588.8619310022   # from the file's projdef (+x_0 +y_0)


def _t(p):
    s = math.sin(p)
    return math.tan(math.pi / 4 - p / 2) / (((1 - _E * s) / (1 + _E * s)) ** (_E / 2))


def _m(p):
    return math.cos(p) / math.sqrt(1 - _E * _E * math.sin(p) ** 2)


_TC, _MC = _t(math.radians(60)), _m(math.radians(60))


def rv_pixel(lat, lon):
    """(row, col) on the 1200x1100 1-km DWD composite grid (polar stereographic, lat_ts 60, lon_0 10, WGS84).
    Pixel centres are at integer km: col = x/1000, row = -y/1000 after adding the file's x_0/y_0 (row 0 = top)."""
    r = _A * _MC * _t(math.radians(lat)) / _TC
    d = math.radians(lon - 10)
    x = r * math.sin(d) + _X0
    y = -r * math.cos(d) + _Y0
    return int(round(-y / 1000.0)), int(round(x / 1000.0))


RV_ROWS, RV_COLS = 1200, 1100
NODATA_U16 = 65535


def rv_decode(h5, np):
    """-> (uint16 array in 0.001 mm per 5 min, 65535 = no data) from one ODIM HDF5 lead image."""
    d = h5["dataset1/data1/data"][:]
    w = h5["dataset1/data1/what"].attrs
    nod = int(w["nodata"])
    und = int(w["undetect"]) if "undetect" in w else 0
    out = np.clip(d.astype("int64") - 1, 0, 65534).astype("uint16")   # raw 1 = 0.000 mm (offset -0.001 mm)
    out[d == und] = 0
    out[d == nod] = NODATA_U16
    return out


def collect_rv(a, out, points, deadline):
    """Every composite_rv tar is kept RAW (rv_raw). Point series per station are always extracted. The 200 x 200 km
    crop is only written with --crop (default off: the raw tar supersedes it)."""
    import h5py
    import numpy as np
    remote = list_dir(RV_URL, r"(composite_rv_\d{8}_\d{4}\.tar)")
    state_path = os.path.join(out, "state", "dwd_grib_rv_files.txt")
    state = {} if a.force else rs.load_state(state_path)
    todo = [n for n in sorted(remote) if state.get(n, ("",))[0] != remote[n]]
    if a.max_files:
        todo = todo[:a.max_files]
    print(f"rv: remote {len(remote)} files, new {len(todo)}, crop {'on' if a.crop else 'off'}")
    pix = {p["id"]: rv_pixel(p["lat"], p["lon"]) for p in points}
    pix = {k: v for k, v in pix.items() if 0 <= v[0] < RV_ROWS and 0 <= v[1] < RV_COLS}
    crop_on = a.crop
    if crop_on:
        crow, ccol = rv_pixel(*RV_CROP_CENTRE)
        r0, c0 = crow - RV_CROP_KM // 2, ccol - RV_CROP_KM // 2
    done, failed = {}, 0
    pts_bytes = crop_bytes = n_crop = n_skip = 0
    for ci in range(0, len(todo), RV_CHUNK_ISSUES):
        chunk = todo[ci:ci + RV_CHUNK_ISSUES]
        if time.time() > deadline:
            print("rv: time budget reached, stopping")
            break
        rows, skipped, ok = [], {}, {}
        first = re.search(r"(\d{8})_(\d{4})", chunk[0])
        stamp = first.group(1) + "T" + first.group(2)
        pts_path = os.path.join(day_dir(out, "rv_points", first.group(1)), f"rv_points_{stamp}.jsonl.gz")
        crop_path = os.path.join(day_dir(out, "rv_crop", first.group(1)), f"rv_crop_{stamp}.npz")
        zf = None
        if crop_on:
            os.makedirs(os.path.dirname(crop_path), exist_ok=True)
            zf = zipfile.ZipFile(crop_path + ".tmp", "w", zipfile.ZIP_DEFLATED, compresslevel=9)
        try:
            for n in chunk:
                if time.time() > deadline:
                    break
                try:
                    m = re.search(r"(\d{8})_(\d{4})", n)
                    issue = m.group(1) + m.group(2)
                    thin = crop_on and RV_THIN and m.group(2)[2:] not in ("00", "15", "30", "45")
                    tmp = tempfile.mkdtemp(prefix="dwdrv_")
                    try:
                        tp = os.path.join(tmp, "f.tar")
                        download(RV_URL + n, tp)
                        archive_index.store_raw(out, IDX[0], "rv_raw", m.group(1), n, tp)
                        series = {sid: [] for sid in pix}
                        leads = []
                        with tarfile.open(tp) as tf:
                            members = sorted((x for x in tf.getmembers() if x.isfile()), key=lambda x: x.name)
                            for mem in members:
                                lead = int(re.search(r"_(\d{3})-hd5$", mem.name).group(1))
                                with h5py.File(io.BytesIO(tf.extractfile(mem).read()), "r") as h5:
                                    arr = rv_decode(h5, np)
                                leads.append(lead)
                                for sid, (r, c) in pix.items():
                                    v = int(arr[r, c])
                                    series[sid].append(None if v == NODATA_U16 else v)
                                if not crop_on:
                                    continue
                                crop = arr[r0:r0 + RV_CROP_KM, c0:c0 + RV_CROP_KM]
                                if thin and lead != 0:
                                    skipped.setdefault(issue, []).append(lead)
                                    continue
                                if not (crop[crop != NODATA_U16] != 0).any():  # all dry or no data
                                    skipped.setdefault(issue, []).append(lead)
                                    continue
                                buf = io.BytesIO()
                                np.save(buf, np.ascontiguousarray(crop), allow_pickle=False)
                                zi = zipfile.ZipInfo(f"{issue}_{lead:03d}.npy", (1980, 1, 1, 0, 0, 0))
                                zi.compress_type = zipfile.ZIP_DEFLATED
                                zf.writestr(zi, buf.getvalue(), compresslevel=9)
                                n_crop += 1
                        for sid in sorted(pix):
                            rows.append({"id": sid, "issue": issue, "leads": leads, "mm1000": series[sid]})
                        ok[n] = remote[n]
                    finally:
                        shutil.rmtree(tmp, ignore_errors=True)
                except Exception as e:  # noqa: BLE001
                    failed += 1
                    print("rv failed", n, repr(e), file=sys.stderr)
            if crop_on:
                meta = {"grid": "DWD RV composite 1200x1100, 1 km, polar stereographic lat_ts=60 lon_0=10 WGS84",
                        "crop": {"row0": r0, "col0": c0, "rows": RV_CROP_KM, "cols": RV_CROP_KM,
                                 "centre": RV_CROP_CENTRE}, "unit": "uint16 = 0.001 mm per 5 min, 65535 = no data",
                        "arrays": "<issue yyyymmddhhmm>_<lead min>.npy", "skipped_all_zero_or_nodata_or_thinned": skipped,
                        "thinned": RV_THIN}
                zi = zipfile.ZipInfo("meta.json", (1980, 1, 1, 0, 0, 0))
                zi.compress_type = zipfile.ZIP_DEFLATED
                zf.writestr(zi, json.dumps(meta, separators=(",", ":"), sort_keys=True))
        finally:
            if zf is not None:
                zf.close()
        if ok:
            if crop_on:
                os.replace(crop_path + ".tmp", crop_path)
                IDX[0].add(_rel(crop_path))
                crop_bytes += os.path.getsize(crop_path)
            rows.sort(key=lambda r: (r["issue"], r["id"]))
            pts_bytes += write_gz_jsonl(pts_path, rows)
            done.update(ok)
            n_skip += sum(len(v) for v in skipped.values())
            now = int(time.time())
            for k, sig in ok.items():
                state[k] = (sig, now)
            rs.save_state(state_path, {k: v for k, v in state.items() if k in remote})
        elif crop_on:
            os.remove(crop_path + ".tmp")
    print(f"done: +{len(done)} issues, points {pts_bytes} B, crop {crop_bytes} B ({n_crop} lead images, {n_skip} skipped), {failed} failures")
    return 1 if failed and failed > max(2, len(todo) // 10) else 0


# ---------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--product", required=True, choices=["warnmos", "health", "rv"])
    ap.add_argument("--out-dir", required=True, metavar="DIR")
    ap.add_argument("--max-minutes", type=float, default=100, help="stop starting new files after this (default 100)")
    ap.add_argument("--force", action="store_true", help="ignore the seen-files state (existing output files are kept)")
    ap.add_argument("--crop", action="store_true", help="rv only: also write the 200 x 200 km crop (default off)")
    ap.add_argument("--max-files", type=int, default=0, help="test flag: at most N new files per invocation")
    a = ap.parse_args()
    out = os.path.abspath(a.out_dir)
    os.makedirs(os.path.join(out, "state"), exist_ok=True)
    lock = os.path.join(tempfile.gettempdir(), "dwd_grib_%s_%s.lock" % (a.product, hashlib.sha1(out.encode()).hexdigest()[:12]))
    if not rs.acquire_lock(lock):
        print("another run holds the lock (%s); exiting" % lock, file=sys.stderr)
        return 3
    try:
        points = load_points()
        deadline = time.time() + a.max_minutes * 60
        OUT[0] = out
        IDX[0] = archive_index.WrittenIndex(out, "dwd_grib_" + a.product)
        rc = {"warnmos": collect_warnmos, "health": collect_health, "rv": collect_rv}[a.product](a, out, points, deadline)
        IDX[0].prune()
        return rc
    finally:
        try:
            os.remove(lock)
        except OSError:
            pass


if __name__ == "__main__":
    sys.exit(main())
