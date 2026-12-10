#!/usr/bin/env bash
# One consistent upload pass of the ensemble GRIB archive to Google Drive (used by ens-grib-archive.yml, periodically
# while the collector runs and once at the end).
# Needs: DIR (local archive folder with data/, state/, meta/), REMOTE (rclone remote folder), RUNNER_TEMP, rclone.
# Order matters: the state is snapshotted FIRST, then data is copied, then meta, then the snapshot is synced as state.
# Any run the snapshot marks as written had its data file on disk before the snapshot, so step "data" uploads it;
# a cancel between passes therefore never leaves the state on Drive ahead of the data.
# State layout on Drive: the per-unit .npy files of each in-progress run (state/ens_grib/units/<run>/, up to ~36k files)
# are packed into ONE state/ens_grib/units_tar/<run>.tar.zst per run; Drive handles only a few files/s, so uploading
# the loose files took over an hour per pass. The restore step in the workflow unpacks the archives again.
# A lock makes sure two passes never overlap. Exit status is non-zero if any rclone call failed.
set -euo pipefail
: "${DIR:?}" "${REMOTE:?}" "${RUNNER_TEMP:?}"

exec 9>"$RUNNER_TEMP/ens_grib_upload.lock"
flock 9

SNAP="$RUNNER_TEMP/ens_grib_state_snapshot"
rm -rf "$SNAP"
mkdir -p "$DIR/state"
mkdir -p "$SNAP"
# everything except the per-unit files ...
tar -C "$DIR/state" --exclude='./ens_grib/units' -cf - . | tar -C "$SNAP" -xf -
# ... and one archive per in-progress run (tar exit 1 = a file changed/vanished while reading: fine for a live run)
UNITS="$DIR/state/ens_grib/units"
if [ -d "$UNITS" ]; then
  mkdir -p "$SNAP/ens_grib/units_tar"
  for rundir in "$UNITS"/*/; do
    [ -d "$rundir" ] || continue
    run="$(basename "$rundir")"
    { tar --exclude='*.tmp' --exclude='*.part' -C "$UNITS" -cf - "$run" || [ $? -eq 1 ]; } \
      | zstd -1 -T0 -q -o "$SNAP/ens_grib/units_tar/$run.tar.zst"
  done
fi

tmpx=(--exclude "**/*.tmp" --exclude "**/*.part")
echo "== copying data (new files only)"
rclone copy "$DIR" "$REMOTE" --exclude "state/**" --exclude "meta/**" "${tmpx[@]}" --ignore-existing \
  --transfers 8 --checkers 16 --drive-chunk-size 64M --stats-one-line
echo "== copying meta"
if [ -d "$DIR/meta" ]; then
  rclone copy "$DIR/meta" "$REMOTE/meta" "${tmpx[@]}" --transfers 8 --stats-one-line
fi
# one-off migration: drop the legacy per-file units on Drive with a single purge call instead of thousands of deletes.
# Tried at most once per job and never fatal: Drive may answer 403 appNotAuthorizedToChild (files created by another
# OAuth client), and failing here would keep the state snapshot below from ever being synced.
if [ ! -e "$RUNNER_TEMP/ens_grib_purge_tried" ] \
   && rclone lsf --max-depth 1 "$REMOTE/state/ens_grib/units" >/dev/null 2>&1; then
  touch "$RUNNER_TEMP/ens_grib_purge_tried"
  echo "== purging legacy per-file units on Drive"
  if ! rclone purge "$REMOTE/state/ens_grib/units" --retries 1; then
    echo "::warning::could not purge legacy $REMOTE/state/ens_grib/units on Drive (delete it by hand in the Drive web UI); continuing"
  fi
fi
echo "== syncing state snapshot"
rclone sync "$SNAP" "$REMOTE/state" "${tmpx[@]}" --exclude "ens_grib/units/**" --transfers 8 --stats-one-line
echo "== upload pass done"
