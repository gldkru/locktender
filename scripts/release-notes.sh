#!/usr/bin/env bash
# Prints the CHANGELOG.md section of a release: scripts/release-notes.sh v0.3.0
set -euo pipefail

version="${1#v}"
changelog="$(dirname "$0")/../CHANGELOG.md"

notes="$(awk -v heading="## [$version]" '
  /^## \[/ { on = index($0, heading) == 1; next }
  on
' "$changelog")"

if [[ -z "${notes//[[:space:]]/}" ]]; then
  echo "CHANGELOG.md has no notes for $version" >&2
  exit 1
fi
printf '%s\n' "$notes"
