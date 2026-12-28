#!/usr/bin/env python3
"""Collector for the raw DWD road-weather-station reports (SWIS, BUFR, every 15 min) with the measured road state.

Source : https://opendata.dwd.de/weather/weather_reports/road_weather_stations/<XX>/
         swis2-ISXD70_DW<yy>_<ddhhmm>-<yymmddhhmm>-<yy>---bin   (about 30 regional folders, kept ~48 h)
Output : DIR/data/road_state/YYYY/MM/DD/road_state_<run yyyymmddThhmm>.tar.xz   files new in that run, unchanged bytes,
                                                                                 member name <XX>/<file name>
         DIR/state/road_state_files.txt                                          <XX>/<file name> -> mtime|size seen

The quality-assured product (dwd_road_stations.py) has only temperatures. These reports also say whether the road is dry,
moist, wet or icy. They are stored undecoded, so CI needs no BUFR library. Contents, code table and how to decode:
dwd_road_state.md. Pure standard library, append-only, one archive per run.

  python3 dwd_road_state.py --out-dir DIR [--workers 6] [--max-minutes 12]

Exit codes: 0 ok, 1 listing or too many downloads failed, 3 another run holds the lock.
"""
import argparse
import concurrent.futures as cf
import datetime as dt
import hashlib
import http.client
import io
import os
import re
import sys
import tarfile
import tempfile
import threading
import time
import urllib.parse

from dwd_road_stations import BASE, MAX_FAIL_FRAC, UA, acquire_lock, http_get, load_state, save_state

UTC = dt.timezone.utc
MIN_AGE_S = 90  # a younger file may still be written; the next run takes it
BATCH = 60
_local = threading.local()  # one open connection per worker: a new one per small file is several times slower


def get_file(name, tries=4):
    url = urllib.parse.urlsplit(BASE + name)
    for k in range(tries):
        try:
            if getattr(_local, "conn", None) is None:
                _local.conn = http.client.HTTPSConnection(url.netloc, timeout=30)
            _local.conn.request("GET", url.path, headers={"User-Agent": UA})
            r = _local.conn.getresponse()
            data = r.read()
            if r.status == 200:
                return data
            error = OSError(f"HTTP {r.status}")
            if r.status < 500:
                raise FileNotFoundError(f"HTTP {r.status}")
        except FileNotFoundError:
            raise
        except (OSError, http.client.HTTPException) as e:
            error = e
            if getattr(_local, "conn", None) is not None:
                _local.conn.close()
            _local.conn = None
        if k < tries - 1:
            time.sleep(2 ** k)
    raise error


def list_folder(folder, now):
    """'<XX>/<name>' -> (mtime|size, mtime) of the reports in a folder (without the LATEST copies)."""
    html = http_get(BASE + folder + "/").decode("latin-1")
    out, found = {}, 0
    for m in re.finditer(r'href="(swis2-[^"/]+)"[^\n]*?(\d\d-\w{3}-\d{4} \d\d:\d\d:\d\d)\s+(\d+)', html):
        found += 1
        name, stamp, size = m.groups()
        mtime = dt.datetime.strptime(stamp, "%d-%b-%Y %H:%M:%S").replace(tzinfo=UTC)
        if "_LATEST-" not in name and (now - mtime).total_seconds() >= MIN_AGE_S:
            out[f"{folder}/{name}"] = (f"{stamp}|{size}", mtime)
    if not found and 'href="swis2-' in html:
        raise ValueError("listing format changed")
    return out


def write_archive(out, files, run):
    """Writes {member name: (bytes, mtime)} as one new archive; the bytes depend only on the content."""
    day = os.path.join(out, "data", "road_state", run.strftime("%Y"), run.strftime("%m"), run.strftime("%d"))
    os.makedirs(day, exist_ok=True)
    path = os.path.join(day, f"road_state_{run:%Y%m%dT%H%M}.tar.xz")
    if os.path.exists(path):
        raise FileExistsError(path)
    with tarfile.open(path + ".tmp", "w:xz") as tar:
        for name, (data, mtime) in sorted(files.items()):
            info = tarfile.TarInfo(name)
            info.size, info.mtime = len(data), int(mtime.timestamp())
            tar.addfile(info, io.BytesIO(data))
    os.replace(path + ".tmp", path)
    return path


def work(out, workers, max_minutes):
    t0, run = time.monotonic(), dt.datetime.now(UTC)
    state_path = os.path.join(out, "state", "road_state_files.txt")
    state = load_state(state_path)
    remote, bad_folders = {}, 0
    folders = re.findall(r'href="([A-Z]{2})/"', http_get(BASE).decode("latin-1"))

    def listing(folder):
        try:
            return folder, list_folder(folder, run)
        except Exception as e:  # noqa: BLE001
            return folder, e

    with cf.ThreadPoolExecutor(workers) as ex:
        for folder, found in ex.map(listing, folders):
            if isinstance(found, Exception):
                bad_folders += 1
                print("listing failed", folder, found, file=sys.stderr)
            else:
                remote.update(found)
    # oldest first: they leave the server first
    todo = sorted((n for n, (sig, _) in remote.items() if state.get(n, ("",))[0] != sig), key=lambda n: (remote[n][1], n))
    print(f"folders: {len(folders)}, remote files: {len(remote)}, new: {len(todo)}, "
          f"listed in {time.monotonic() - t0:.0f} s")

    def fetch(name):
        try:
            data = get_file(name)
            return name, data if b"BUFR" in data[:200] else ValueError("no BUFR file")
        except Exception as e:  # noqa: BLE001
            return name, e

    files, tried, failed = {}, 0, 0
    with cf.ThreadPoolExecutor(workers) as ex:
        for i in range(0, len(todo), BATCH):
            if time.monotonic() - t0 > max_minutes * 60:
                print(f"time limit: {len(todo) - i} files left for the next run")
                break
            for name, data in ex.map(fetch, todo[i:i + BATCH]):
                tried += 1
                if isinstance(data, Exception):
                    failed += 1
                    print("download failed", name, data, file=sys.stderr)
                else:
                    files[name] = (data, remote[name][1])
    if files:
        path = write_archive(out, files, run)
        print(f"{len(files)} files, {sum(len(d) for d, _ in files.values()) / 1e6:.1f} MB -> "
              f"{path} ({os.path.getsize(path) / 1e6:.2f} MB)")
        now = int(time.time())
        state.update({n: (remote[n][0], now) for n in files})
        save_state(state_path, state)
    if not remote or bad_folders > MAX_FAIL_FRAC * len(folders) or failed > MAX_FAIL_FRAC * max(1, tried):
        print(f"FAILED: {bad_folders} folders, {failed} of {tried} files", file=sys.stderr)
        return 1
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out-dir", metavar="DIR", required=True)
    ap.add_argument("--workers", type=int, default=6, help="parallel downloads (default 6, max 6)")
    ap.add_argument("--max-minutes", type=float, default=12, help="stop starting downloads after this time")
    a = ap.parse_args()
    out = os.path.abspath(a.out_dir)
    os.makedirs(os.path.join(out, "state"), exist_ok=True)
    lock = os.path.join(tempfile.gettempdir(), "dwd_road_state_%s.lock" % hashlib.sha1(out.encode()).hexdigest()[:12])
    if not acquire_lock(lock):
        print("another run holds the lock (%s); exiting" % lock, file=sys.stderr)
        return 3
    try:
        return work(out, max(1, min(6, a.workers)), a.max_minutes)
    finally:
        try:
            os.remove(lock)
        except OSError:
            pass


if __name__ == "__main__":
    sys.exit(main())
