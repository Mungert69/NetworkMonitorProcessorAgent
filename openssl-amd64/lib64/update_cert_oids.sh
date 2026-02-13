#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT_FILE="$SCRIPT_DIR/cert_oids"
SRC_URL="https://raw.githubusercontent.com/open-quantum-safe/oqs-provider/main/ALGORITHMS.md"

if ! command -v curl >/dev/null 2>&1; then
  echo "curl not found" >&2
  exit 1
fi

TMP_FILE="$(mktemp)"
trap 'rm -f "$TMP_FILE"' EXIT

curl -sSL "$SRC_URL" -o "$TMP_FILE"

{
  echo "# Quantum-safe certificate signature OIDs and algorithm names (oqs-provider ALGORITHMS.md)"
  echo "# Format: OID<space>algorithm_name"
  echo "# One entry per line. Lines starting with # are ignored."
  echo

  awk '
    BEGIN { in_oids=0 }
    /OQS_TEMPLATE_FRAGMENT_OIDS_START/ { in_oids=1; next }
    /OQS_TEMPLATE_FRAGMENT_OIDS_END/ { in_oids=0 }
    in_oids && /^\|/ {
      # Table format: | Algorithm name | default OID | enabled | env var |
      # Fields split by | -> $2 is name, $3 is OID
      name=$2
      oid=$3
      gsub(/^[ \t]+|[ \t]+$/, "", name)
      gsub(/^[ \t]+|[ \t]+$/, "", oid)
      if (name != "" && name != "Algorithm name" && oid != "" && oid != "default OID" && oid != "NULL" && oid !~ /[-:]/) print oid " " name
    }
  ' "$TMP_FILE"
} > "$OUT_FILE"

echo "Wrote $(wc -l < "$OUT_FILE") lines to $OUT_FILE"
