#!/usr/bin/env bash
# Builds and checks this KG's query catalog (.sgqueries) and node style (.sgicons)
# against a snapshot, and optionally writes a snapshot that carries both.
#
#   queries/build.sh <snapshot.sgsnap>                     check only: build, gate, verify, compare
#   queries/build.sh <snapshot.sgsnap> --write             also replace the committed .sgqueries
#   queries/build.sh <snapshot.sgsnap> --snapshot-out DIR  also write DIR/<kg>.sgsnap, with the style
#                                                          and the linked catalog in its header, and
#                                                          DIR/<kg>.sgqueries beside it
#
# SAMYAMA names the samyama binary (default: samyama on PATH); v1.20 or later.
set -euo pipefail

usage() { sed -n '2,11p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
[[ $# -ge 1 && $1 != -h && $1 != --help ]] || usage

HERE=$(cd "$(dirname "$0")" && pwd)
SAMYAMA=${SAMYAMA:-samyama}
SNAP=$1; shift
WRITE=0; OUT=""
while [[ $# -gt 0 ]]; do
  case $1 in
    --write) WRITE=1 ;;
    --snapshot-out) OUT=${2:?--snapshot-out needs a directory}; shift ;;
    *) usage ;;
  esac
  shift
done

command -v "$SAMYAMA" >/dev/null || { echo "samyama binary not found; set SAMYAMA=/path/to/samyama" >&2; exit 1; }
[[ -f $SNAP ]] || { echo "no snapshot at $SNAP" >&2; exit 1; }

CATALOG=$(ls "$HERE"/*.sgqueries 2>/dev/null | head -1)
[[ -n $CATALOG ]] || { echo "no .sgqueries in $HERE" >&2; exit 1; }
KG=$(basename "$CATALOG" .sgqueries)
STYLE=$HERE/$KG.sgicons
QUESTIONS=$HERE/questions.json

TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
sha() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1; }

echo "== $KG"

# 1. The style: only the keys samyama.icons/1 allows, and every icon named lucide:<Name>.
if [[ -f $STYLE ]]; then
  python3 - "$STYLE" <<'PY'
import json, sys
s = json.load(open(sys.argv[1]))
extra = set(s) - {"format", "nodes", "edges"}
assert not extra, f"unknown top-level keys {sorted(extra)}: PUT /api/icons rejects them"
assert s.get("format") == "samyama.icons/1", "format must be samyama.icons/1"
bad = [l for l, v in s.get("nodes", {}).items() if not str(v.get("icon", "")).startswith("lucide:")]
assert not bad, f"icons without the lucide: prefix: {bad}"
print(f"style: {len(s.get('nodes', {}))} node labels, {len(s.get('edges', {}))} edge types")
PY
else
  echo "style: none ($KG.sgicons not found)"
fi

# 2. Build the catalog from questions.json into a scratch copy of the snapshot.
cp "$SNAP" "$TMP/$KG.sgsnap"
"$SAMYAMA" catalog-build "$TMP/$KG.sgsnap" --queries "$QUESTIONS" --out "$TMP/$KG.sgqueries" --release

# 3. Gate and verify the built catalog.
"$SAMYAMA" catalog-gate "$TMP/$KG.sgqueries" --kg08
"$SAMYAMA" verify "$SNAP" --queries "$TMP/$KG.sgqueries"

# 4. Compare with the committed catalog (the build has no timestamp, so equal input gives equal bytes).
if cmp -s "$TMP/$KG.sgqueries" "$CATALOG"; then
  echo "catalog: identical to committed $KG.sgqueries"
elif [[ $WRITE -eq 1 ]]; then
  cp "$TMP/$KG.sgqueries" "$CATALOG"; echo "catalog: replaced committed $KG.sgqueries"
else
  echo "catalog: DIFFERS from committed $KG.sgqueries; rerun with --write to replace it" >&2; exit 1
fi

# 5. Optionally write a snapshot carrying the style and the linked catalog.
if [[ -n $OUT ]]; then
  mkdir -p "$OUT"; F=$OUT/$KG.sgsnap
  cp "$SNAP" "$F"
  [[ -f $STYLE ]] && "$SAMYAMA" snapshot-icons "$F" --from "$STYLE"
  "$SAMYAMA" catalog-build "$F" --queries "$QUESTIONS" --out "$OUT/$KG.sgqueries" --link --release
  "$SAMYAMA" verify "$F" --queries "$OUT/$KG.sgqueries"
  echo "snapshot: $F (publish it together with $OUT/$KG.sgqueries)"
  echo "sha256:   $(sha "$F")"
fi
echo "OK"
