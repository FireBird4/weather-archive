#!/usr/bin/env python3
"""Collect the Open-Meteo Ensemble API (what the app really requests) at the benchmark stations, daily in CI.

    py fetch_ens_archive.py --out DIR [--stations-file stations_bench100.json] [--max-minutes 30] [--check] [--no-wait]
                         [--models icon_d2_eps,icon_eu_eps]

Models: --models picks them (default icon_d2_eps,icon_eu_eps = the app's defaultEnsembleIds for Germany). The
workflow ens-archive.yml runs the default; icon-eps-archive.yml runs --models icon_global_eps (its own job and quota
slice; no other archive of the ICON-EPS global ensemble exists). ecmwf_ifs025_ensemble and
ncep_gefs025 were dropped: permanent archives exist for them (AWS open data for ECMWF, dynamical.org for GEFS), so
they are no longer collected from Open-Meteo. The full-resolution GRIB archive of ICON-D2-EPS, ICON-EU-EPS and
CMC GEPS is fetch_ens_grib.py (no Open-Meteo).

Request = what the app sends for a station point (open_meteo_forecast_provider.dart): latitude/longitude rounded to
2 decimals, elevation = station elevation rounded (downscaling to the station height, instead of the old
elevation=nan), the default cell selection (no cell_selection parameter), timezone GMT.
Variables: temperature_2m, dew_point_2m (icon_d2_eps only; not offered by icon_eu_eps), precipitation, snowfall,
wind_speed_10m, wind_gusts_10m, cloud_cover, pressure_msl.
icon_global_eps (40 members): no wind_gusts_10m (all members null, probed 2026-12-10), so 7 variables.

FINDING (probed 2026-12-07): the ensemble endpoint is NOT an archive. start_date back to ~3 months is accepted, but
all members are null before roughly the last 3-5 days. The previous-runs and historical-forecast APIs hold no
ensemble models. So the only way to get app-input ensemble data is to COLLECT IT FORWARD: run this script daily
(see archive_repo/.github/workflows/ens-archive.yml). The returned series is the newest-run stitched series (short lead).

Open-Meteo weight per call (the daily quota is counted in weight, see fetch.py): 
    weight = locations * max(1, vars * members / 10 * max(1, days / 14))
    icon_d2_eps: 1 location, 8 vars, 20 members -> 16 per station-day; icon_eu_eps: 7 vars, 40 members -> 28
    => 44 per station-day, about 4,400 per day for 100 stations (the old 4 models were about 4x that).
    icon_global_eps: 7 vars, 40 members -> 28 per station-day, about 2,800 per day for 100 stations.

Output  DIR/ens_archive_app/<station>/<model>/<YYYY-MM-DD>.json.gz (one file per station, model and UTC day):
        {"station","model","day","grid":{...},"elevation_mode":"station","hourly":{"time":[24 hours],
         "temperature_2m":[...],"precipitation":[...],"precipitation_member01":[...], ...}}
The old DIR/ens_archive/ tree (nan elevation, ecmwf/gefs included) gets no more writes. Readers of the old tree:
ens_eval.dart (reads DIR/ens_archive/<station>/<model>/), migrate_ens_archive.py; both still need adapting.
A day file is written only once COMPLETE (all 24 hours non-null for at least one precipitation member, and day < today
UTC), so files are never rewritten and git commits are append-only. Existing days are skipped. Only the range the API
still has is requested (from today-LOOKBACK[model]; 5 days, icon_global_eps 3 days, or the oldest missing day within it up to yesterday).
Stops cleanly after --max-minutes. Quota: waits (1-call probe every 60 s) until the daily quota is back, bounded by
--max-minutes; exit 5 if the quota still blocks.
"""
import argparse
import datetime as dt
import gzip
import json
import os
import socket
import sys
import threading
import time
import urllib.parse

_gai = socket.getaddrinfo  # Open-Meteo over IPv6 resets connections on this line: force IPv4
socket.getaddrinfo = lambda h, p, family=0, *a, **k: _gai(h, p, socket.AF_INET, *a, **k)

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import fetch  # noqa: E402
import archive_index  # noqa: E402

API = "https://ensemble-api.open-meteo.com/v1/ensemble"
DEFAULT_MODELS = ["icon_d2_eps", "icon_eu_eps"]
VARS = {
    "icon_d2_eps": ["temperature_2m", "dew_point_2m", "precipitation", "snowfall", "wind_speed_10m",
                    "wind_gusts_10m", "cloud_cover", "pressure_msl"],
    "icon_eu_eps": ["temperature_2m", "precipitation", "snowfall", "wind_speed_10m", "wind_gusts_10m",
                    "cloud_cover", "pressure_msl"],
    # wind_gusts_10m is null for all members (probed 2026-12-10)
    "icon_global_eps": ["temperature_2m", "dew_point_2m", "precipitation", "snowfall", "wind_speed_10m",
                        "cloud_cover", "pressure_msl"],
}
LOOKBACK = {"icon_global_eps": 3}  # days before today the API still holds (older is null); default below
LOOKBACK_DEFAULT = 5
_lock = threading.Lock()
_deadline = [None]  # monotonic time after which no new request starts
IDX = [None]  # archive_index.WrittenIndex of DIR/state/, set in main()


def log(*a):
    print(*a, flush=True)


def path_of(out, sid, model, day):
    return os.path.join(out, "ens_archive_app", sid, model, "%s.json.gz" % day.isoformat())


def stored(out, p):
    """Already archived: the file exists, or it is in the written-index (a fresh CI runner has no data files)."""
    return os.path.exists(p) or IDX[0].has(os.path.relpath(p, out))


def expired():
    return _deadline[0] is not None and time.monotonic() > _deadline[0]


def complete_days(hourly, today):
    """{date: hourly-dict restricted to that day} for each COMPLETE day (24 hours, >=1 precipitation member
    non-null in all of them, day < today)."""
    keys = [k for k in hourly if k != "time"]
    pk = [k for k in keys if k.startswith("precipitation")]
    idx = {}
    for i, t in enumerate(hourly["time"]):
        idx.setdefault(t[:10], []).append(i)
    res = {}
    for ds, ii in idx.items():
        d = dt.date.fromisoformat(ds)
        if d >= today or len(ii) != 24:
            continue
        if not any(all(hourly[k][i] is not None for i in ii) for k in pk):
            continue
        res[d] = {"time": [hourly["time"][i] for i in ii], **{k: [hourly[k][i] for i in ii] for k in keys}}
    return res


def write_day(out, sid, model, day, grid, hourly):
    p = path_of(out, sid, model, day)
    doc = {"station": sid, "model": model, "day": day.isoformat(), "grid": grid, "elevation_mode": "station",
           "hourly": hourly}
    os.makedirs(os.path.dirname(p), exist_ok=True)
    fetch.atomic_write(p, gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), 6))


def job(st, model, a, b, out, today):
    q = {"latitude": round(st["lat"], 2), "longitude": round(st["lon"], 2),
         "start_date": a.isoformat(), "end_date": b.isoformat(), "timezone": "GMT", "models": model,
         "hourly": ",".join(VARS[model])}  # ISO times (the app asks unixtime; this archive keeps ISO strings)
    if st.get("elevation") is not None:  # as the app: station elevation, rounded (downscaling)
        q["elevation"] = round(st["elevation"])
    js = json.loads(fetch.http_get(API + "?" + urllib.parse.urlencode(q, safe=",")))
    if "hourly" not in js:
        raise RuntimeError("no hourly in response for %s" % st["id"])
    grid = {"lat": js.get("latitude"), "lon": js.get("longitude"), "elevation_m": js.get("elevation")}
    n = 0
    for d, h in complete_days(js["hourly"], today).items():
        p = path_of(out, st["id"], model, d)
        if not stored(out, p):  # never rewrite an existing day
            write_day(out, st["id"], model, d, grid, h)
            IDX[0].add(os.path.relpath(p, out))
            n += 1
    return n


def quota_back():
    q = {"latitude": 50.55, "longitude": 9.68, "start_date": fetch.yesterday.isoformat(),
         "end_date": fetch.yesterday.isoformat(), "hourly": "temperature_2m", "models": "icon_d2_eps"}
    try:
        fetch.http_get(API + "?" + urllib.parse.urlencode(q, safe=","))
        return True
    except fetch.QuotaExceeded:
        return False
    except Exception as e:
        log("  probe failed: %s" % repr(e)[:100])
        return False


def plan(a, stations, today):
    """One request per (station, model) covering the oldest missing day within the lookback .. yesterday."""
    last = today - dt.timedelta(days=1)
    first = today - dt.timedelta(days=min(LOOKBACK.get(m, LOOKBACK_DEFAULT) for m in a.models))
    jobs = []
    for st in stations:
        for m in a.models:
            first_m = today - dt.timedelta(days=LOOKBACK.get(m, LOOKBACK_DEFAULT))
            days = [first_m + dt.timedelta(days=i) for i in range((last - first_m).days + 1)]
            missing = [d for d in days if not stored(a.out, path_of(a.out, st["id"], m, d))]
            if missing:
                jobs.append((st, m, missing[0], last, a.out, today))
    return jobs, first, last


def run_once(a, stations):
    today = dt.datetime.now(dt.timezone.utc).date()
    jobs, first, last = plan(a, stations, today)
    log("ens_archive: %d stations x %d models, window %s..%s, %d requests to do" %
        (len(stations), len(a.models), first, last, len(jobs)))
    if a.check or not jobs:
        return 0 if not jobs else 1
    from concurrent.futures import ThreadPoolExecutor, as_completed

    def safe(j):
        if expired():
            return j, None, "timeout"
        try:
            return j, job(*j), None
        except fetch.QuotaExceeded:
            fetch.quota_hit = True
            return j, None, "quota"
        except Exception as e:
            return j, None, repr(e)

    done = files = 0
    pending = list(jobs)
    failed = []
    for rnd in range(2):
        failed = []
        with ThreadPoolExecutor(max_workers=fetch.OM_WORKERS) as ex:
            for f in as_completed([ex.submit(safe, j) for j in pending]):
                j, res, err = f.result()
                if err:
                    failed.append((j, err))
                    if err not in ("quota", "timeout"):
                        log("  FAILED %s %s: %s" % (j[0]["id"], j[1], err[:100]))
                else:
                    done += 1
                    files += res
                    if done % 50 == 0:
                        log("  %d / %d done" % (done, len(jobs)))
        pending = [j for j, e in failed if e not in ("quota", "timeout")]
        if not pending or fetch.quota_hit or expired():
            break
    log("done %d of %d requests, %d day files written (%d HTTP)" % (done, len(jobs), files, fetch.n_requests))
    if expired():
        log("--max-minutes reached, stopping cleanly")
        return 0
    if fetch.quota_hit:
        return 5
    return 4 if failed else 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--stations-file", default=os.path.join(HERE, "stations_bench100.json"))
    ap.add_argument("--max-minutes", type=float, default=30)
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--no-wait", action="store_true")
    ap.add_argument("--models", default=",".join(DEFAULT_MODELS), help="comma list; known: " + ",".join(VARS))
    a = ap.parse_args()
    a.models = [m.strip() for m in a.models.split(",") if m.strip()]
    bad = [m for m in a.models if m not in VARS]
    if bad or not a.models:
        ap.error("unknown --models %s (known: %s)" % (bad, ",".join(VARS)))
    _deadline[0] = time.monotonic() + a.max_minutes * 60
    IDX[0] = archive_index.WrittenIndex(a.out, "ens_archive")
    stations = fetch.load_stations(a.stations_file)
    rc = run_once(a, stations)
    while rc == 5 and not a.no_wait:
        log("%s daily quota exhausted: probing every 60 s" % dt.datetime.now().strftime("%H:%M"))
        while True:
            if _deadline[0] - time.monotonic() < 60:
                log("quota still blocked at --max-minutes, giving up")
                return 5
            time.sleep(60)
            if quota_back():
                break
        log("%s quota is back, resuming" % dt.datetime.now().strftime("%H:%M"))
        fetch.quota_hit = False
        rc = run_once(a, stations)
    IDX[0].prune()
    return rc


if __name__ == "__main__":
    sys.exit(main())
