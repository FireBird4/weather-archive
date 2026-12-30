# Weather archive collectors

Scheduled GitHub Actions workflows that collect short-lived public weather forecast and warning data and store it on
Google Drive. This repository holds only the collector scripts and the workflows. It contains no application code and
no data. The data lives on Google Drive, in the folder given by the repository variable `RCLONE_REMOTE`.

## What is archived

Each workflow writes to its own folder on Google Drive (`<RCLONE_REMOTE>/<job>/`):

| Workflow | Schedule (UTC) | Job folder | Content |
|---|---|---|---|
| `extra-archive.yml` | hourly, :27 | `extra/` | MOSMIX_S hourly point forecasts; DWD sources swsmos, cap, konrad, health, text, snow4, dmo; MET Norway (metno) |
| `dwd-grib-archive.yml` | hourly, :49 | `dwd-grib/` | Point values of DWD WarnMOS, health grids (UV, perceived temperature, sunshine), RV radar nowcast, plus a 200 km crop of the RV composite |
| `ens-grib-archive.yml` | hourly, :07 (runs never overlap) | `ens-grib/` | Every run of ICON-D2-EPS, ICON-EU-EPS (DWD opendata) and CMC GEPS (MSC Datamart) as point series at fixed stations |
| `ens-archive.yml` | daily, 06:17 and 13:43 | `ens-archive/` | Open-Meteo ensemble API (icon_d2_eps, icon_eu_eps; ICON-EPS global is `icon-eps-archive.yml`) at fixed stations, and DWD MOSMIX_L (all 4 runs per day) |
| `icon-eps-archive.yml` | daily, 07:23 and 15:11 | `icon-eps/` | Open-Meteo ensemble API, icon_global_eps (ICON-EPS global, 40 members) at fixed stations; its own job |
| `ecmwf-eu-archive.yml` | daily, 07:47, 08:53, 10:17, 11:41, plus one dispatched start after 20:00 that fills missing stations | `ecmwf-eu/` | Open-Meteo ensemble API, ecmwf_ifs_europe_ensemble (IFS ENS 9 km) and ecmwf_aifs_europe_ensemble (AIFS ENS N320): one file per fetch day, newest run from its init hour, 5 days (the API keeps no past day) |
| `ens-more-archive.yml` | daily, 08:13 and 16:05 | `ens-more/` | Open-Meteo ensemble API, ukmo_global_ensemble_20km (MOGREPS-G, 18 members) |
| `road-archive.yml` | hourly, :41 | `road/` | DWD road-weather forecast tables (VHDL70, regions with a road station in HE, TH, BY, BW), the quality-assured road-station observations (about 1,380 stations, rolling 24 h files) and the raw reports with the road state (BUFR, about 1,290 stations) |
| `dwd-geo-archive.yml` | hourly, :33 (polls for 50 min) | `dwd-geo/` | DWD GeoServer: Autowarn_Vorhersage and Gewitterzellen (NowCastMIX, GeoJSON deltas), Blitzdichte and all ICON-D2/EU-EPS ecwarn warning probability rasters (GeoTIFF as served); NOAA SWPC Kp forecast |
| `archive-health.yml` | every 3 h, :41 | none (reads all) | Health check of the archive on Drive: turns red on stale, incomplete or collapsed data, see below |

Upstream data sources expire quickly (for example the Open-Meteo ensemble API keeps only the last few days), which is
why they are collected on a schedule.

## Health check

Only this workflow (and Keepalive) sends failure mails. The collectors use `continue-on-error`: a failed job shows red
inside a green run, because the next run catches up.

`archive-health.yml` runs `tool/road_ice_bench/archive_health.py` (rclone listings only, no data downloads) and fails the
job on a new FAIL. A problem that can still be fixed is reported again after 24 h, a lost day or run only once (list of
reported problems: `health/alerted.json` on Drive). WARNs only appear in the job summary. Checks: ens-grib newest init per model (D2 9 h, EU 15 h,
GEPS 24 h), ens-grib completeness (every init 12-36 h ago has points and box), empty or tiny files, state file younger
than 6 h; ens_archive_app and mosmix_archive: yesterday's file per station (below 95 % FAIL, below 100 % WARN) and size
against the median; extra, dwd-grib and road: newest file per product folder (8-48 h, by product) and the last 24 h volume
against the median day (below 30 % FAIL); dwd-geo: every ecwarn run 24-48 h ago has its files. Thresholds and reasons are constants at the top of the script.

## Layout on Google Drive

Inside each job folder:

- `data/`, `ens_archive_app/`, `mosmix_archive/`, `mosmix_s_archive/`, `data/ens_grib/` and similar: the archived
  output, one file per source run, station and day. Files are written once and never overwritten. The road job keeps
  its tables in `road/data/YYYY/MM/DD/` (one file per run, DD = run date) and its station observations in
  `road/data/road_stations/YYYY/MM/DD/`. The raw 15-minute reports with the measured road state (BUFR, kept about
  48 h by DWD) are in `road/data/road_state/YYYY/MM/DD/`, one `.tar.xz` of undecoded files per run.
- `meta/`: station lists, grid and parameter metadata, merged by the collectors.
- `state/`: bookkeeping that lets the next run continue (seen-file lists, partial runs, written-file index). Each run
  restores `state/` and `meta/` from Drive before collecting, and uploads them afterwards.

Read the data with rclone, for example `rclone copy gdrive:WeatherArchive/extra/data ./extra-data`.

## Sources and licences

The data belongs to the providers. Credit them when you publish or redistribute anything derived from it.

- **Deutscher Wetterdienst (DWD), Open Data**: licence CC BY 4.0. Attribution: "Deutscher Wetterdienst (DWD), Open
  Data". Used by all DWD workflows (opendata.dwd.de, and maps.dwd.de GeoServer for `dwd-geo/`).
- **NOAA Space Weather Prediction Center (SWPC)**: US government data, public domain. Attribution: "NOAA Space Weather Prediction Center". Used for the Kp forecast (`dwd-geo/`).
- **MET Norway (Meteorologisk institutt)**, locationforecast API: CC BY 4.0 and NLOD 2.0 as stated by the provider.
  Attribution: "Meteorologisk institutt (MET Norway)". The collector sends a User-Agent with a contact URL, as the MET
  Norway terms require.
- **MSC Datamart, Meteorological Service of Canada**: Canadian government open data under the MSC Open Licence.
  Attribution: "Contains information licensed under the Meteorological Service of Canada Open Licence". Used for CMC GEPS.
- **Open-Meteo**: API data under CC BY 4.0, free for non-commercial use within the provider's fair-use limits.
  Attribution: "Weather data by Open-Meteo.com".

Check the current terms of each provider before reusing the data commercially. The licence statements above describe
the sources as of the time of writing.

## Required setup (GitHub)

- Secret `RCLONE_CONF`: the contents of the rclone configuration file with a Google Drive remote.
- Variable `RCLONE_REMOTE`: the remote and folder, for example `gdrive:WeatherArchive`.
- Actions must be enabled. Scheduled runs only start from the default branch.

Step-by-step instructions, including the Google Drive remote, are in [SETUP.md](SETUP.md).

## Rebuild or change the workflows

The workflows run the scripts in `tool/road_ice_bench/` from this repository. The source of truth is the private
project that this repository is exported from. To update this repository, run its export script into a clone of this
repository, then commit and push there. The export copies `archive_repo/` and the collector scripts with the files
they read. It never deletes anything.

Local runs (for testing) work the same way: `py tool/road_ice_bench/fetch_ens_archive.py --out <folder> --max-minutes 5`.
Every collector takes `--out` or `--out-dir` and stores its output below that folder.

## How a run works

1. Install rclone (pinned version, checksum verified) and write `RCLONE_CONF` to a temporary file.
2. Restore `state/` and `meta/` from Drive. A missing folder on the first run is fine. The road job also restores
   the run folders of the last 3 UTC days, because its collectors dedupe new rows against the stored files of those days.
3. Run the collectors. Each collector skips what it has already stored, using the files in its folder and the written
   index in `state/`. A fresh runner therefore never downloads or writes the same data twice.
4. Upload new data files (never overwriting), then `meta/`, then `state/`. `state/` is uploaded last and only if the
   data upload succeeded, so a failed run is collected again next time. The ensemble GRIB job (up to 2 h) uploads
   incrementally every 10 minutes (`tool/road_ice_bench/ens_grib_upload.sh`), so a timeout loses little.
   Collector failures turn a job red, but the upload step still runs.
