#!/usr/bin/env bash
# G8: fails if a path linked from the README's skills table doesn't exist.
# The table is the first Markdown table after the "Skills" heading; web
# links and anchors are skipped.
set -euo pipefail
cd "$(dirname "$0")/.."

table="$(awk '
  /^#+ .*[Ss]kills/ { in_section = 1; next }
  in_section && /^#+ / { exit }
  in_section && /^\|/ { print }
' README.md)"
if [[ -z "$table" ]]; then
  echo "check-links: README.md has no skills table" >&2
  exit 1
fi

missing=0
checked=0
while IFS= read -r target; do
  path="${target%%#*}"
  [[ -z "$path" || "$path" == http://* || "$path" == https://* ]] && continue
  checked=$((checked + 1))
  if [[ ! -e "$path" ]]; then
    echo "check-links: missing $path" >&2
    missing=1
  fi
done < <(grep -oE '\]\([^)]+\)' <<<"$table" | sed -E 's/^\]\((.*)\)$/\1/')

if [[ "$checked" == 0 ]]; then
  echo "check-links: the skills table links to no paths" >&2
  exit 1
fi
echo "check-links: $checked paths checked"
exit "$missing"
