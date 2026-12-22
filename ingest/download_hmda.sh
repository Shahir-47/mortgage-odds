#!/usr/bin/env bash
# Step 1: download the HMDA 2024 and 2025 Snapshot files and load them into HDFS.
#
# Input:  FFIEC zip files for each year: LAR (loan applications) and TS (Transmittal Sheet, lender names).
# Usage:  bash download_hmda.sh   (on a cluster node with the hdfs command)
#
# Each zip is downloaded to a local work folder and unzipped straight into HDFS
# (unzip -p | hdfs dfs -put -), so the multi-GB CSVs never touch local disk.
# Files already in HDFS are skipped, so the script can be re-run safely.
#
# Output (relative to the user's HDFS home folder):
#   hmda/raw/lar/year=2024/lar_2024.csv
#   hmda/raw/lar/year=2025/lar_2025.csv
#   hmda/raw/ts/year=2024/ts_2024.csv
#   hmda/raw/ts/year=2025/ts_2025.csv

set -euo pipefail

YEARS="${YEARS:-2024 2025}"
BASE_URL="https://files.ffiec.cfpb.gov/static-data/snapshot"
WORK_DIR="${WORK_DIR:-$HOME/hmda_download}"   # local folder for the zip files
HDFS_ROOT="${HDFS_ROOT:-hmda/raw}"
KEEP_ZIPS="${KEEP_ZIPS:-0}"                    # 1 keeps the zip files after loading

mkdir -p "$WORK_DIR"
echo "Local work dir: $WORK_DIR   (free space below)"
df -h "$WORK_DIR" | tail -1

# Download one file and stream it into HDFS. $1 = year, $2 = kind (lar or ts)
load_file () {
  local year="$1" kind="$2"
  local zip="${year}_public_${kind}_csv.zip"
  local url="${BASE_URL}/${year}/${zip}"
  local hdfs_dir="${HDFS_ROOT}/${kind}/year=${year}"
  local hdfs_file="${hdfs_dir}/${kind}_${year}.csv"

  if hdfs dfs -test -e "$hdfs_file"; then
    echo "[skip] $hdfs_file already exists in HDFS"
    return
  fi

  echo "[download] $url"
  # -C - resumes a partial download if the script is re-run
  curl -fL --retry 5 --retry-delay 10 -C - -o "$WORK_DIR/$zip" "$url"

  echo "[check] zip integrity"
  unzip -tq "$WORK_DIR/$zip"
  unzip -l "$WORK_DIR/$zip"

  echo "[hdfs] unzipping into $hdfs_file"
  hdfs dfs -mkdir -p "$hdfs_dir"
  # -x skips macOS junk entries (the 2025 TS zip contains __MACOSX/._*.csv)
  unzip -p "$WORK_DIR/$zip" -x "__MACOSX/*" | hdfs dfs -put - "$hdfs_file"

  if [ "$KEEP_ZIPS" != "1" ]; then rm -f "$WORK_DIR/$zip"; fi
}

for y in $YEARS; do
  load_file "$y" ts
  load_file "$y" lar
done

echo
echo "===== HDFS contents ====="
hdfs dfs -du -h "$HDFS_ROOT/lar" "$HDFS_ROOT/ts"

echo
echo "===== Header + first row of each file ====="
for f in $(hdfs dfs -ls -R "$HDFS_ROOT" | awk '$NF ~ /\.csv$/ {print $NF}'); do
  echo "--- $f"
  # head closes the pipe early; the resulting hdfs -cat error is harmless and hidden
  hdfs dfs -cat "$f" 2>/dev/null | head -2 || true
done

echo
echo "===== Row counts (excluding header) — takes a few minutes ====="
for f in $(hdfs dfs -ls -R "$HDFS_ROOT" | awk '$NF ~ /\.csv$/ {print $NF}'); do
  n=$(hdfs dfs -cat "$f" | wc -l)
  echo "$f : $((n - 1)) rows"
done
echo "Expected roughly: LAR 2024 ~12.3M, LAR 2025 ~13.5M, TS ~5,000 per year."
