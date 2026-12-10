#!/usr/bin/env bash
# One consistent upload pass of the ensemble GRIB archive to Google Drive (used by ens-grib-archive.yml, periodically
# while the collector runs and once at the end).
# Needs: DIR (local archive folder with data/, state/, meta/), REMOTE (rclone remote folder), RUNNER_TEMP, rclone.
# Order matters: the state is snapshotted FIRST, then data is copied, then meta, then the snapshot is synced as state.
# Any run the snapshot marks as written had its data file on disk before the snapshot, so step "data" uploads it;
# a cancel between passes therefore never leaves the state on Drive ahead of the data.
# A lock makes sure two passes never overlap. Exit status is non-zero if any rclone call failed.
set -euo pipefail
: "${DIR:?}" "${REMOTE:?}" "${RUNNER_TEMP:?}"

exec 9>"$RUNNER_TEMP/ens_grib_upload.lock"
flock 9

SNAP="$RUNNER_TEMP/ens_grib_state_snapshot"
rm -rf "$SNAP"
mkdir -p "$DIR/state"
cp -a "$DIR/state" "$SNAP"

tmpx=(--exclude "**/*.tmp" --exclude "**/*.part")
echo "== copying data (new files only)"
rclone copy "$DIR" "$REMOTE" --exclude "state/**" --exclude "meta/**" "${tmpx[@]}" --ignore-existing \
  --transfers 8 --checkers 16 --drive-chunk-size 64M --stats-one-line
echo "== copying meta"
if [ -d "$DIR/meta" ]; then
  rclone copy "$DIR/meta" "$REMOTE/meta" "${tmpx[@]}" --transfers 8 --stats-one-line
fi
echo "== syncing state snapshot"
rclone sync "$SNAP" "$REMOTE/state" "${tmpx[@]}" --transfers 8 --stats-one-line
echo "== upload pass done"
