#!/usr/bin/env python3
"""Health check of the forecast archive on Google Drive (stdlib only, never downloads data).

Lists the archive with `rclone lsjson` (ModTime, Size, Path) and checks freshness, completeness and sizes per area.
Every check yields OK / WARN / FAIL with a one-line reason. A table is printed (and written as markdown with
--summary), `::error::` / `::warning::` lines are emitted for GitHub Actions, exit code 1 if any check FAILed.
A failing rclone call is a FAIL of that area, not a crash. Run by archive_repo/.github/workflows/archive-health.yml.

  py archive_health.py --remote gdrive:WeatherArchive [--rclone PATH] [--now 2026-12-10T12:00] [--summary FILE]
"""
import argparse
import collections
import datetime as dt
import json
import re
import statistics
import subprocess
import sys

# ---- thresholds (why: see comment per constant) -----------------------------------------------------------------
LIST_WINDOW = "8d"            # rclone --max-age for every listing; also the reference window for medians
# a) ens-grib: newest init per model must be younger than cadence + typical collector delay (files appear ~5-9 h after
#    the init because DWD/MSC publish late and the uploads run every 10 min); one skipped run must not alarm.
ENS_GRIB_MAX_INIT_AGE_H = {"icon_d2_eps": 9, "icon_eu_eps": 15, "cmc_geps": 24}
# ens-grib cadence: init hours per model (D2 every 3 h, EU every 6 h, GEPS 00/12)
ENS_GRIB_HOURS = {"icon_d2_eps": range(0, 24, 3), "icon_eu_eps": range(0, 24, 6), "cmc_geps": (0, 12)}
# b) completeness window: inits older than 36 h are old enough to be historic, younger than 12 h may still be in flight
COMPLETE_WINDOW_H = (36, 12)
# inits before this are known to be lost (collector outage); do not report them again and again
KNOWN_GAPS_BEFORE = dt.datetime(2026, 12, 10, 12, tzinfo=dt.timezone.utc)
# c) sizes: partial runs are written on purpose when a run gets too old -> only WARN; an (almost) empty file is a FAIL
SIZE_FRACTION_WARN = 0.40     # file < 40 % of the median of same model+kind (8 days)
SIZE_MIN_REFERENCE = 3        # fewer reference files: skip the check
SIZE_RECENT_H = 36
EMPTY_FILE_BYTES = 1024
# d) the collector rewrites written_ens_grib.txt on every upload; hourly jobs -> 6 h without a write means it is dead
ENS_GRIB_STATE_MAX_AGE_H = 6
# e/f) daily ens-archive jobs run ~04-06 UTC; before 08 UTC yesterday's file may not exist yet -> check the day before
DAILY_READY_UTC_HOUR = 8
APP_STATIONS_EXPECTED = 100
STATIONS_FAIL_FRACTION = 0.95  # < 95 % of the stations -> FAIL, < 100 % -> WARN
# g) freshness per product folder: the jobs are dispatched hourly, but GitHub delays runs; gaps of ~20 h were observed
#    in the first days, so the default is 30 h. Values in hours, None = one-off / static folder, not checked.
DEFAULT_MAX_AGE_H = 30
MAX_AGE_H = {
    "extra": {
        "mosmix_s_archive": 48,   # a station file per MOSMIX run, 31 h gap seen between runs
        "snow4": 30,              # gdn/gwn daily, ob* hourly; newest of the folder counts
    },
    "dwd-grib": {
        "health_icreu_gft_icreu": 48, "health_icreu_sul_icreu": 48,   # daily products, 30 h gap seen
        "health_icreu_uvh_icreu": 48, "health_icreu_uvi_icreu": 48,
        "health_raw": 36,         # daily, 24 h gap seen
        "rv_crop": None,          # one-off backfill (2026-12-08), no regular writes
    },
    "dwd-geo": {
        "ecwarn": 6, "kp": 6,     # hourly job: every ICON-(D2|EU)-EPS run (3 h / 6 h) and every Kp change
        "lightning": 6,           # Blitzdichte raster, a file every 5 min
        "autowarn": 720, "storm_cells": 720,   # 30 days: written only when new warnings / cells appear (may stay empty)
    },
    "road": {
        "ens_forecasts": None,    # written once so far (2026-12-08); cadence unknown, not checked yet
    },
}
VOLUME_FRACTION_FAIL = 0.30    # bytes in the last 24 h < 30 % of the median full day -> FAIL
VOLUME_MIN_REFERENCE_DAYS = 2  # the first (partial) listed day never counts as reference

OK, WARN, FAIL = "OK", "WARN", "FAIL"
UTC = dt.timezone.utc


class Rclone:
    def __init__(self, exe, remote):
        self.exe = exe
        self.remote = remote.rstrip("/")

    def lsjson(self, sub, recursive=True, max_age=LIST_WINDOW):
        cmd = [self.exe, "lsjson", "--files-only"]
        if recursive:
            cmd.append("-R")
        if max_age:
            cmd += ["--max-age", max_age]
        cmd.append("%s/%s" % (self.remote, sub))
        try:
            p = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
        except (OSError, subprocess.TimeoutExpired) as e:
            raise RuntimeError("rclone %s: %s" % (sub, e))
        if p.returncode != 0:
            raise RuntimeError("rclone lsjson %s exit %d: %s" % (sub, p.returncode, p.stderr.strip()[-200:]))
        out = []
        for f in json.loads(p.stdout or "[]"):
            out.append({"path": f["Path"], "size": f["Size"], "mtime": parse_time(f["ModTime"])})
        return out


def parse_time(s):
    s = re.sub(r"(\.\d{1,6})\d*", r"\1", s.replace("Z", "+00:00"))
    t = dt.datetime.fromisoformat(s)
    return t if t.tzinfo else t.replace(tzinfo=UTC)


def hours(a, b):
    return (a - b).total_seconds() / 3600


def median(xs):
    return statistics.median(xs)


class Report:
    def __init__(self):
        self.rows = []

    def add(self, check, status, msg):
        self.rows.append((check, status, msg))

    def guarded(self, check, fn):
        try:
            fn()
        except Exception as e:  # rclone or parse trouble: FAIL, never crash
            self.add(check, FAIL, "check could not run: %s" % e)


# ---- ens-grib ---------------------------------------------------------------------------------------------------
GRIB_RE = re.compile(r"(?P<model>icon_d2_eps|icon_eu_eps|cmc_geps)_(?P<init>\d{8}T\d{2})_(?P<kind>points|box)\.npz$")


def grib_files(listing):
    out = []
    for f in listing:
        m = GRIB_RE.search(f["path"])
        if m:
            init = dt.datetime.strptime(m["init"], "%Y%m%dT%H").replace(tzinfo=UTC)
            out.append((m["model"], init, m["kind"], f))
    return out


def check_ens_grib(rc, rep, now):
    files = grib_files(rc.lsjson("ens-grib/data/ens_grib"))
    inits = collections.defaultdict(lambda: collections.defaultdict(set))  # model -> init -> kinds
    for model, init, kind, _ in files:
        inits[model][init].add(kind)

    # a) freshness
    bad, good = [], []
    for model, limit in ENS_GRIB_MAX_INIT_AGE_H.items():
        if not inits[model]:
            bad.append("%s: no files in %s" % (model, LIST_WINDOW))
            continue
        newest = max(inits[model])
        age = hours(now, newest)
        (bad if age > limit else good).append("%s newest %s (%.0f h, max %d h)" % (model, newest.strftime("%m-%dT%H"), age, limit))
    rep.add("ens-grib freshness", FAIL if bad else OK, "; ".join(bad or good))

    # b) completeness
    lo, hi = now - dt.timedelta(hours=COMPLETE_WINDOW_H[0]), now - dt.timedelta(hours=COMPLETE_WINDOW_H[1])
    missing, expected = [], 0
    for model, hrs in ENS_GRIB_HOURS.items():
        t = lo.replace(minute=0, second=0, microsecond=0)
        while t <= hi:
            if t.hour in hrs and t >= lo and t >= KNOWN_GAPS_BEFORE:
                expected += 1
                have = inits[model].get(t, set())
                if have != {"points", "box"}:
                    miss = "+".join(sorted({"points", "box"} - have))
                    missing.append("%s %s (%s)" % (model, t.strftime("%m-%dT%H"), miss))
            t += dt.timedelta(hours=1)
    if missing:
        rep.add("ens-grib completeness", FAIL, "%d of %d inits incomplete: %s" % (len(missing), expected, ", ".join(missing)))
    else:
        rep.add("ens-grib completeness", OK, "%d expected inits complete (window %d-%d h ago, ignoring before %s)" % (
            expected, COMPLETE_WINDOW_H[1], COMPLETE_WINDOW_H[0], KNOWN_GAPS_BEFORE.strftime("%m-%dT%H")))

    # c) sizes
    ref = collections.defaultdict(list)
    for model, _, kind, f in files:
        ref[(model, kind)].append(f["size"])
    tiny, small, checked = [], [], 0
    for model, init, kind, f in files:
        if hours(now, init) > SIZE_RECENT_H:
            continue
        name = "%s %s %s" % (model, init.strftime("%m-%dT%H"), kind)
        if f["size"] < EMPTY_FILE_BYTES:
            tiny.append("%s (%d B)" % (name, f["size"]))
            continue
        sizes = ref[(model, kind)]
        if len(sizes) < SIZE_MIN_REFERENCE:
            continue
        checked += 1
        med = median(sizes)
        if f["size"] < SIZE_FRACTION_WARN * med:
            small.append("%s %.0f MB vs median %.0f MB" % (name, f["size"] / 1e6, med / 1e6))
    if tiny:
        rep.add("ens-grib sizes", FAIL, "empty files: " + ", ".join(tiny))
    elif small:
        rep.add("ens-grib sizes", WARN, "%d small (partial run?): %s" % (len(small), "; ".join(small)))
    else:
        rep.add("ens-grib sizes", OK, "%d recent files >= %d %% of median" % (checked, SIZE_FRACTION_WARN * 100))

    # d) state file
    st = [f for f in rc.lsjson("ens-grib/state", recursive=False, max_age=None) if f["path"] == "written_ens_grib.txt"]
    if not st:
        rep.add("ens-grib state", FAIL, "written_ens_grib.txt missing")
    else:
        age = hours(now, st[0]["mtime"])
        rep.add("ens-grib state", FAIL if age > ENS_GRIB_STATE_MAX_AGE_H else OK,
                "written_ens_grib.txt modified %.1f h ago (max %d h)" % (age, ENS_GRIB_STATE_MAX_AGE_H))


# ---- ens-archive (daily per station files) ----------------------------------------------------------------------
DAY_RE = re.compile(r"(\d{4}-\d{2}-\d{2})\.json\.gz$")


def check_daily(rep, name, listing, now, groups, expected, expect_is_seen):
    """listing paths: <station>/[<model>/]YYYY-MM-DD.json.gz; groups: model names or [None]."""
    day = (now - dt.timedelta(days=0 if now.hour >= DAILY_READY_UTC_HOUR else 1)).date() - dt.timedelta(days=1)
    day_s = day.isoformat()
    by_group = collections.defaultdict(lambda: collections.defaultdict(list))  # group -> day -> [(station, size)]
    stations = set()
    for f in listing:
        parts = f["path"].split("/")
        m = DAY_RE.search(parts[-1])
        if not m:
            continue
        g = parts[1] if len(parts) == 3 else None
        by_group[g][m[1]].append((parts[0], f["size"]))
        stations.add(parts[0])
    exp = len(stations) if expect_is_seen else expected
    for g in groups:
        label = "%s%s" % (name, " " + g if g else "")
        today = by_group[g].get(day_s, [])
        n = len({s for s, _ in today})
        if n < STATIONS_FAIL_FRACTION * exp:
            rep.add(label, FAIL, "%s: %d of %d stations" % (day_s, n, exp))
            continue
        status, msg = (OK, "%s: %d of %d stations" % (day_s, n, exp)) if n >= exp else (
            WARN, "%s: only %d of %d stations" % (day_s, n, exp))
        prev = [sz for d, v in by_group[g].items() if d < day_s for _, sz in v]
        if len(prev) >= SIZE_MIN_REFERENCE:
            med = median(prev)
            small = [s for s, sz in today if sz < SIZE_FRACTION_WARN * med]
            if small:
                status = WARN if status == OK else status
                msg += "; %d files < %d %% of median %.0f B (%s)" % (len(small), SIZE_FRACTION_WARN * 100, med, ",".join(sorted(small)[:5]))
        rep.add(label, status, msg)


# ---- extra / dwd-grib / road ------------------------------------------------------------------------------------
def product_key(path):
    parts = path.split("/")
    if parts[0] in ("state", "meta") or len(parts) < 2:
        return None
    if parts[0] == "data":
        return "tables" if parts[1].isdigit() else parts[1]
    return parts[0]  # e.g. extra/mosmix_s_archive


def check_job(rc, rep, now, job):
    listing = rc.lsjson(job)
    newest = {}
    vol = collections.defaultdict(int)  # UTC day -> bytes
    last24 = 0
    first_day = min((f["mtime"].date() for f in listing), default=None)
    for f in listing:
        k = product_key(f["path"])
        if k is None:
            continue
        if k not in newest or f["mtime"] > newest[k]:
            newest[k] = f["mtime"]
        vol[f["mtime"].date()] += f["size"]
        if now - dt.timedelta(hours=24) <= f["mtime"] <= now:
            last24 += f["size"]
    limits = MAX_AGE_H.get(job, {})
    for k, limit in limits.items():
        if limit is not None and limit <= 24 * 8 and k not in newest:  # longer limits: legitimately empty
            rep.add("%s %s" % (job, k), FAIL, "no files in the last %s" % LIST_WINDOW)
    for k in sorted(newest):
        limit = limits.get(k, DEFAULT_MAX_AGE_H)
        if limit is None:
            continue
        age = hours(now, newest[k])
        rep.add("%s %s" % (job, k), FAIL if age > limit else OK, "newest %s, %.1f h ago (max %d h)" % (
            newest[k].strftime("%m-%dT%H:%M"), age, limit))
    ref_days = [v for d, v in vol.items() if d != first_day and d < now.date()]
    if len(ref_days) < VOLUME_MIN_REFERENCE_DAYS:
        rep.add("%s volume" % job, OK, "skipped: %d full reference day(s), need %d (last 24 h: %.0f MB)" % (
            len(ref_days), VOLUME_MIN_REFERENCE_DAYS, last24 / 1e6))
    else:
        med = median(ref_days)
        bad = last24 < VOLUME_FRACTION_FAIL * med
        rep.add("%s volume" % job, FAIL if bad else OK, "last 24 h %.0f MB vs median day %.0f MB (%d days, min %d %%)" % (
            last24 / 1e6, med / 1e6, len(ref_days), VOLUME_FRACTION_FAIL * 100))


# ---- main -------------------------------------------------------------------------------------------------------
def run(rc, now):
    rep = Report()
    rep.guarded("ens-grib", lambda: check_ens_grib(rc, rep, now))
    rep.guarded("ens_archive_app", lambda: check_daily(
        rep, "ens_archive_app", rc.lsjson("ens-archive/ens_archive_app"), now, ["icon_d2_eps", "icon_eu_eps"],
        APP_STATIONS_EXPECTED, False))
    rep.guarded("icon_eps_archive", lambda: check_daily(
        rep, "icon-eps ens_archive_app", rc.lsjson("icon-eps/ens_archive_app"), now, ["icon_global_eps"],
        APP_STATIONS_EXPECTED, False))
    rep.guarded("ecmwf_eu_archive", lambda: check_daily(
        rep, "ecmwf-eu ens_archive_app", rc.lsjson("ecmwf-eu/ens_archive_app"), now,
        ["ecmwf_ifs_europe_ensemble", "ecmwf_aifs_europe_ensemble"], APP_STATIONS_EXPECTED, False))
    rep.guarded("ens_more_archive", lambda: check_daily(
        rep, "ens-more ens_archive_app", rc.lsjson("ens-more/ens_archive_app"), now, ["ukmo_global_ensemble_20km"],
        APP_STATIONS_EXPECTED, False))
    rep.guarded("mosmix_archive", lambda: check_daily(
        rep, "mosmix_archive", rc.lsjson("ens-archive/mosmix_archive"), now, [None], 0, True))
    for job in ("extra", "dwd-grib", "road", "dwd-geo"):
        rep.guarded(job, lambda job=job: check_job(rc, rep, now, job))
    return rep


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--remote", required=True, help="Drive root, e.g. gdrive:WeatherArchive")
    ap.add_argument("--rclone", default="rclone")
    ap.add_argument("--now", help="ISO time (UTC) instead of the current time, for testing")
    ap.add_argument("--summary", help="write a markdown table to this file")
    a = ap.parse_args()
    now = parse_time(a.now) if a.now else dt.datetime.now(UTC)
    rep = run(Rclone(a.rclone, a.remote), now)

    w = max(len(r[0]) for r in rep.rows)
    print("Archive health at %s" % now.strftime("%Y-%m-%d %H:%M UTC"))
    for c, s, m in rep.rows:
        print("%-*s  %-4s  %s" % (w, c, s, m))
    for c, s, m in rep.rows:
        if s == FAIL:
            print("::error title=%s::%s" % (c, m.replace("\n", " ")))
        elif s == WARN:
            print("::warning title=%s::%s" % (c, m.replace("\n", " ")))
    counts = collections.Counter(s for _, s, _ in rep.rows)
    print("%d OK, %d WARN, %d FAIL" % (counts[OK], counts[WARN], counts[FAIL]))
    if a.summary:
        with open(a.summary, "a", encoding="utf-8") as fh:
            fh.write("## Archive health %s\n\n| Check | Status | Detail |\n|---|---|---|\n" % now.strftime("%Y-%m-%d %H:%M UTC"))
            for c, s, m in rep.rows:
                fh.write("| %s | %s | %s |\n" % (c, s, m.replace("|", "/")))
            fh.write("\n%d OK, %d WARN, %d FAIL\n" % (counts[OK], counts[WARN], counts[FAIL]))
    return 1 if counts[FAIL] else 0


if __name__ == "__main__":
    sys.exit(main())
