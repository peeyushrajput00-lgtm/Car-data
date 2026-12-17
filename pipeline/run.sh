#!/usr/bin/env bash
# Downloads the DVSA anonymised MOT data and builds the aggregates in data/uk/.
set -uo pipefail
export MOT_DIR="${MOT_DIR:-${RUNNER_TEMP:-/tmp}/mot}"
export OUT_DIR="${OUT_DIR:-data/uk}"
mkdir -p "$MOT_DIR" "$OUT_DIR"
B="https://edh-dvsa-data-gov-uk-files-prod.s3.eu-west-1.amazonaws.com"
fetch() { # folder, url, fallback url
  local z="$MOT_DIR/$1.zip"
  curl -fsSL --retry 3 -o "$z" "$2" || curl -fsSL --retry 3 -o "$z" "$3" || { echo "DOWNLOAD FAILED: $1"; return 1; }
  mkdir -p "$MOT_DIR/$1"
  unzip -q -o "$z" -x '__MACOSX/*' -d "$MOT_DIR/$1"; echo "unzip $1 exit=$?"
  rm -f "$z"
}
echo "started: $(date -u)"; df -h "$MOT_DIR" | tail -1
fetch lookup       "$B/lookup.zip" "$B/lookup.zip"
fetch results_2023 "$B/dft_test_result_2023.zip" "$B/dft_test_result_2023.zip"
fetch items_2023   "$B/dft_test_item_2023.zip" "$B/dft_test_item_2023.zip"
fetch results_2024 "$B/MOT+testing+data+results+(2024).zip" "$B/MOT%20testing%20data%20results%20(2024).zip"
fetch items_2024   "$B/MOT+Testing+data+failure+item+(2024).zip" "$B/MOT%20Testing%20data%20failure%20item%20(2024).zip"
echo "downloads done: $(date -u)"
find "$MOT_DIR" -type f -printf '%s %p\n' | sort -k2 | head -80
for d in results_2023 items_2023; do
  f=$(find "$MOT_DIR/$d" -type f ! -name '.*' | sort | head -1)
  echo "--- first lines of $f"; head -c 600 "$f"; echo
done
df -h "$MOT_DIR" | tail -1
python3 -m pip install --quiet duckdb
python3 pipeline/build_uk.py; rc=$?
echo "build exit=$rc"
df -h "$MOT_DIR" | tail -1
echo "finished: $(date -u)"
exit $rc
