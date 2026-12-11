#!/usr/bin/env bash
# Push a rendered batch to the Pi only when the microSD will stay above 4GB free.
# Usage: ./proxmox_push.sh <local_source_dir> <channel_id>
set -euo pipefail

PI_HOST="${PI_HOST:-raidskuy-pi@100.108.2.49}"
PI_QUEUE_ROOT="${PI_QUEUE_ROOT:-/home/raidskuy-pi/pi-auto-uploader/queue}"
MIN_FREE_GB="${MIN_FREE_GB:-4}"

if [[ $# -lt 2 ]]; then
  echo "Usage: $0 <local_source_dir> <channel_id>" >&2
  exit 1
fi

SRC="$1"
CHANNEL="$2"

if [[ ! "$CHANNEL" =~ ^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$ ]]; then
  echo "Invalid channel id: $CHANNEL" >&2
  exit 1
fi

if [[ ! -d "$SRC" ]]; then
  echo "Source directory not found: $SRC" >&2
  exit 1
fi

exec 9>/tmp/pi-auto-uploader-push.lock
if ! flock -n 9; then
  echo "Another proxmox_push.sh is already running."
  exit 0
fi

FREE_RAW="$(ssh -o BatchMode=yes -o ConnectTimeout=15 "$PI_HOST" "df -BG / | tail -1 | awk '{print \$4}'")"
FREE_GB="${FREE_RAW//[^0-9]/}"
if [[ -z "${FREE_GB}" ]]; then
  echo "Could not read free space from the Pi (got '${FREE_RAW}')." >&2
  exit 1
fi

if (( FREE_GB <= MIN_FREE_GB )); then
  echo "Skip rsync: Pi free space is ${FREE_GB}GB (need more than ${MIN_FREE_GB}GB)."
  exit 0
fi

BATCH_RAW="$(du -sBG "$SRC" | awk '{print $1}')"
BATCH_GB="${BATCH_RAW//[^0-9]/}"
BATCH_GB="${BATCH_GB:-0}"
USABLE_GB=$((FREE_GB - MIN_FREE_GB))
if (( BATCH_GB >= USABLE_GB )); then
  echo "Skip rsync: batch is about ${BATCH_GB}GB and the Pi only has ${FREE_GB}GB free (keeping ${MIN_FREE_GB}GB)."
  exit 0
fi

REMOTE="${PI_QUEUE_ROOT}/${CHANNEL}"
echo "Pi free space ${FREE_GB}GB. Syncing ${SRC} -> ${PI_HOST}:${REMOTE}/"
ssh -o BatchMode=yes -o ConnectTimeout=15 "$PI_HOST" "mkdir -p -- '${REMOTE}'"
rsync -a --partial --human-readable --exclude '*.tmp' --exclude '*.partial' \
  -e "ssh -o BatchMode=yes -o ConnectTimeout=15" \
  "${SRC}/" "${PI_HOST}:${REMOTE}/"
echo "Push finished."
