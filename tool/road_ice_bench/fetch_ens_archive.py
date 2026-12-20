#!/usr/bin/env python3
"""Collect the Open-Meteo Ensemble API (what the app really requests) at the benchmark stations, daily in CI.

    py fetch_ens_archive.py --out DIR [--stations-file stations_bench100.json] [--max-minutes 30] [--check] [--no-wait]
                         [--models icon_d2_eps,icon_eu_eps]

Models: --models picks them (default icon_d2_eps,icon_eu_eps = the app's defaultEnsembleIds for Germany). The
workflow ens-archive.yml runs the default; icon-eps-archive.yml runs --models icon_global_eps (its own job and quota
slice; no other archive of the ICON-EPS global ensemble exists). Candidates for later app use (added 2026-12-18):
ecmwf-eu-archive.yml runs ecmwf_ifs_europe_ensemble,ecmwf_aifs_europe_ensemble (FORWARD models, see FORWARD below) and
ens-more-archive.yml runs ukmo_global_ensemble_20km. Probed and dropped as unlikely to be used: ukmo_uk_ensemble_2km
(3 members, domain ends at ~10.5 E) and ncep_aigefs025 (AI GEFS; GEFS adds almost nothing over AIFS). Not collected because a
permanent archive exists: Google WeatherNext 2 (64 members) and WeatherNext 3 on dynamical.org; the AI and regional
deterministic candidates (dwd_aicon_global_native, ncep_aigfs025, chmi_aladin_seamless, dwd_icon_d2_ruc_native) are in
the Open-Meteo Previous Runs / Historical Forecast APIs. ecmwf_ifs025_ensemble and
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
    ecmwf_ifs_europe_ensemble 8 x 51 -> 41, ecmwf_aifs_europe_ensemble 7 x 51 -> 36: about 7,700 per day.
    ukmo_global_ensemble_20km 10 x 18 -> 18: about 1,800.

Output  DIR/ens_archive_app/<station>/<model>/<YYYY-MM-DD>.json.gz (one file per station, model and UTC day):
        {"station","model","day","grid":{...},"elevation_mode":"station","hourly":{"time":[24 hours],
         "temperature_2m":[...],"precipitation":[...],"precipitation_member01":[...], ...}}
The old DIR/ens_archive/ tree (nan elevation, ecmwf/gefs included) gets no more writes. Readers of the old tree:
ens_eval.dart (reads DIR/ens_archive/<station>/<model>/); still needs adapting.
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
    # Candidates for later app use (probed at Fulda 2026-12-18; variables that were null for all members left out).
    # ECMWF IFS ENS 9 km Europe (O1280), 51 members, hourly to 90 h, 00z and 06z runs only.
    "ecmwf_ifs_europe_ensemble": ["temperature_2m", "dew_point_2m", "precipitation", "snowfall", "wind_speed_10m",
                                  "wind_gusts_10m", "cloud_cover", "pressure_msl"],
    # ECMWF AIFS ENS on its native N320 grid (31 km, AI), 51 members, 6-hourly: no gusts
    "ecmwf_aifs_europe_ensemble": ["temperature_2m", "dew_point_2m", "precipitation", "snowfall", "wind_speed_10m",
                                   "cloud_cover", "pressure_msl"],
    # UK Met Office MOGREPS-G (20 km, 18 members): has visibility and CAPE (fog, thunder)
    "ukmo_global_ensemble_20km": ["temperature_2m", "dew_point_2m", "precipitation", "snowfall", "wind_speed_10m",
                                  "wind_gusts_10m", "cloud_cover", "pressure_msl", "visibility", "cape"],
}
# days before today the API still holds (older is null; probed 2026-12-18); default below
LOOKBACK = {"icon_global_eps": 3, "ukmo_global_ensemble_20km": 4}
LOOKBACK_DEFAULT = 5
# FORWARD models: the API holds no past day and serves only the newest run, starting at its init hour (06z run:
# today 00-05 UTC null; seen 2026-12-20). One file per fetch day instead: DIR/ens_archive_app/<station>/<model>/
# <today>.json.gz with every hour of the served run from its init on, plus "fetched_utc" and "init_utc" (first hour).
FORWARD = {"ecmwf_ifs_europe_ensemble", "ecmwf_aifs_europe_ensemble"}
FORWARD_DAYS = 5  # same Open-Meteo weight as 1 day (< 14 days); IFS turns 3-hourly at lead 90 h, which dates the run
NO_DATA = "No data is available for this location"  # station outside a regional domain: skipped, not an error
outside = set()  # (station, model) outside the model domain in this run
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


def write_day(out, sid, model, day, grid, hourly, fetched_utc=None):
    p = path_of(out, sid, model, day)
    doc = {"station": sid, "model": model, "day": day.isoformat(), "grid": grid, "elevation_mode": "station",
           "hourly": hourly}
    if fetched_utc:  # FORWARD model: the series starts at the served run's init (first hour) on day
        doc["fetched_utc"] = fetched_utc
        doc["init_utc"] = hourly["time"][0] + "Z"
    os.makedirs(os.path.dirname(p), exist_ok=True)
    fetch.atomic_write(p, gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), 6))


def forward_series(hourly, today):
    """Hours of the served run from its first non-null hour (= its init time, today UTC) up to the last hour with any
    non-null value. The API serves only the newest run and drops hours before its init (06z run: 00-05 UTC null), so
    the first non-null hour dates the run. None unless that hour is today and every hour from it to today 23 UTC has a
    non-null temperature_2m member."""
    keys = [k for k in hourly if k != "time"]
    t0 = today.isoformat()
    tk = [k for k in keys if k.startswith("temperature_2m")]
    ii = [i for i, t in enumerate(hourly["time"]) if t[:10] >= t0 and any(hourly[k][i] is not None for k in keys)]
    if not ii or hourly["time"][ii[0]][:10] != t0:
        return None
    rest = [i for i in range(ii[0], len(hourly["time"])) if hourly["time"][i][:10] == t0]
    if len(rest) != 24 - int(hourly["time"][ii[0]][11:13]) or             not any(all(hourly[k][i] is not None for i in rest) for k in tk):
        return None
    ii = list(range(ii[0], ii[-1] + 1))
    return {"time": [hourly["time"][i] for i in ii], **{k: [hourly[k][i] for i in ii] for k in keys}}


def job(st, model, a, b, out, today):
    q = {"latitude": round(st["lat"], 2), "longitude": round(st["lon"], 2), "timezone": "GMT", "models": model,
         "hourly": ",".join(VARS[model])}  # ISO times (the app asks unixtime; this archive keeps ISO strings)
    if model in FORWARD:
        q["forecast_days"] = FORWARD_DAYS
    else:
        q["start_date"], q["end_date"] = a.isoformat(), b.isoformat()
    if st.get("elevation") is not None:  # as the app: station elevation, rounded (downscaling)
        q["elevation"] = round(st["elevation"])
    try:
        js = json.loads(fetch.http_get(API + "?" + urllib.parse.urlencode(q, safe=",")))
    except RuntimeError as e:
        if NO_DATA in str(e) and not isinstance(e, fetch.QuotaExceeded):
            with _lock:
                outside.add((st["id"], model))
            return 0
        raise
    if "hourly" not in js:
        raise RuntimeError("no hourly in response for %s" % st["id"])
    grid = {"lat": js.get("latitude"), "lon": js.get("longitude"), "elevation_m": js.get("elevation")}
    n = 0
    if model in FORWARD:
        h = forward_series(js["hourly"], today)
        p = path_of(out, st["id"], model, today)
        if h is None or stored(out, p):
            return 0
        write_day(out, st["id"], model, today, grid, h,
                  fetched_utc=dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%MZ"))
        IDX[0].add(os.path.relpath(p, out))
        return 1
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
    first = today - dt.timedelta(days=max(0 if m in FORWARD else LOOKBACK.get(m, LOOKBACK_DEFAULT) for m in a.models))
    jobs = []
    for st in stations:
        for m in a.models:
            if m in FORWARD:
                if not stored(a.out, path_of(a.out, st["id"], m, today)):
                    jobs.append((st, m, today, today, a.out, today))
                continue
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
    if outside:
        log("outside the model domain (skipped): %d station-model pairs, e.g. %s" % (
            len(outside), ", ".join("%s/%s" % x for x in sorted(outside)[:5])))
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
