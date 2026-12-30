# Setup: archive on GitHub Actions with Google Drive

Do these steps once. Each step names the exact place to click or type. The workflows print a clear error when a
secret or variable is missing and point back to this file.

## 1. Install rclone (Windows)

In PowerShell:

```
winget install Rclone.Rclone
```

Open a new terminal afterwards and check with `rclone version`.

## 2. Create the Google Drive remote

Run `rclone config` and answer:

| Prompt | Answer |
|---|---|
| `n/s/q>` | `n` (new remote) |
| `name>` | `gdrive` |
| `Storage>` | `drive` (type the name, or the number shown for Google Drive) |
| `client_id>` | leave empty, press Enter (rclone's own client) |
| `client_secret>` | leave empty, press Enter |
| `scope>` | `drive.file` (access to files created by rclone only) |
| `service_account_file>` | leave empty, press Enter |
| `Edit advanced config?` | `n` |
| `Use web browser to automatically authenticate?` | `y`, then sign in with the Google account in the browser |
| `Configure this as a Shared Drive?` | `n` |
| `y/e/d>` | `y` to keep the remote |
| `q` | quit the config |

Notes:

- The scope `drive.file` lets rclone see only the files and folders it creates. That is all the workflows need.
- An OAuth client you create yourself in Google Cloud stays in "Testing" status until you publish it. In that status
  the refresh token expires after 7 days, and the workflows then fail. Using rclone's own client (empty client_id)
  avoids this. If you use your own client, publish it in the Google Cloud console (OAuth consent screen).

## 3. Test the remote and create the folder

```
rclone mkdir gdrive:WeatherArchive
rclone lsd gdrive:
```

`WeatherArchive` should appear in the list. Open it in Google Drive to confirm.

## 4. Create the public repository and push the collectors

The repository must be public. GitHub gives unlimited Actions minutes to public repositories on hosted runners.
It must contain only the collector scripts and workflows, which is what the export script produces.

1. On github.com create a new repository, for example `weather-archive`, visibility **Public**, without README,
   .gitignore or licence (the export brings its own README).
2. Clone it to an empty local folder, for example `C:\Users\<you>\weather-archive`.
3. From the project folder, run the export into that clone:

   ```
   py tool/export_archive_repo.py C:\Users\<you>\weather-archive
   ```

   The script prints the list of files it copied.
4. In the clone:

   ```
   git add -A
   git commit -m "Initial archive collectors"
   git push
   ```

Check on github.com that the repository contains only `README.md`, `SETUP.md`, `.github/workflows/` and
`tool/road_ice_bench/` (with the collector scripts and station files). No data and no secrets.

## 5. Set the repository variable RCLONE_REMOTE

In the repository on github.com: **Settings → Secrets and variables → Actions → Variables → New repository variable**

- Name: `RCLONE_REMOTE`
- Value: `gdrive:WeatherArchive`

## 6. Set the secret RCLONE_CONF

1. Find the rclone configuration file:

   ```
   rclone config file
   ```

2. Open that file in a text editor and copy its entire contents (it contains the Google token, so keep it private).
3. In the repository: **Settings → Secrets and variables → Actions → Secrets → New repository secret**
   - Name: `RCLONE_CONF`
   - Value: paste the complete contents of the file.

Do not put this file or its contents anywhere else, and never commit it.

## 7. Enable Actions and run each workflow once

1. Open the **Actions** tab. If GitHub asks, click **I understand my workflows, go ahead and enable them**.
2. For each of the five workflows (**Extra archive**, **DWD grib archive**, **Ensemble GRIB archive**,
   **Forecast archive**, **Road archive**) in turn: select it, click **Run workflow**, choose the branch `main`, and run it.
   Wait for each run to finish (about 5 to 60 minutes; the first run takes longest).
3. Check the logs. The step **Upload to Google Drive** prints the sizes it uploaded. In Google Drive you should see
   `WeatherArchive/extra/`, `WeatherArchive/dwd-grib/`, `WeatherArchive/ens-grib/`, `WeatherArchive/ens-archive/` and `WeatherArchive/road/`,
   each with `data/` (or similar folders), `meta/` and `state/`.

The **Keepalive** workflow runs weekly. It re-enables the five archive workflows, because GitHub disables scheduled
workflows in a public repository after 60 days without activity. If Keepalive itself is disabled, enable it in the
Actions tab.

Scheduled runs happen only from the default branch (`main`). GitHub starts scheduled runs on a best-effort basis, so a
run may start a few minutes late.

## Dispatcher (optional, recommended)

GitHub fires hourly crons only once or twice a day. The private project's Forgejo runs `archive-dispatch.yml` hourly
and starts every archive workflow here through the API when it is idle and its last run is old enough.

1. GitHub, Settings, Developer settings, Fine-grained personal access tokens, Generate new token. Resource owner: you;
   repository access: only `weather-archive`; permission **Actions: Read and write** (nothing else). Choose an
   expiry (put a reminder in your calendar; an expired token turns the dispatcher red every 6 hours, with a mail).
2. In Forgejo, repository, Settings, Actions, Secrets: add `GH_ARCHIVE_DISPATCH_TOKEN` with the token.
3. Run the workflow **Archive dispatcher** once by hand and check the log.

## Reading the data

On your PC:

```
rclone copy gdrive:WeatherArchive/extra/data C:\Users\<you>\archive\extra-data
rclone lsf gdrive:WeatherArchive/ens-grib/data --recursive
```

## Troubleshooting

| Message in the log | Fix |
|---|---|
| `Actions secret RCLONE_CONF is missing` | Step 6 |
| `Actions variable RCLONE_REMOTE is missing` | Step 5 |
| `rclone copy of state/ failed` / `couldn't list` / `invalid_grant` | The token expired or the remote is wrong. Run `rclone config reconnect gdrive:` on your PC, then repeat step 6 with the new file contents. |
| `directory not found` in restore | Normal on the first run. Other exit codes are real errors. |
| Scheduled runs stopped | Enable the workflows in the Actions tab (Keepalive does this weekly). |

## Optional: the private benchmark (not part of this repository)

The benchmark runs on a separate CI runner and reads the same Drive folder. Its inputs and outputs are mapped in
`tool/road_ice_bench/README.md` (section Benchmark workflow). Its setup needs only:

- Secret `RCLONE_CONF` in that CI: the same content as step 6 (the same rclone.conf).
- Optional variable `RCLONE_REMOTE`; without it the benchmark uses `gdrive:WeatherArchive`.

Nothing from the benchmark is written to this repository.
