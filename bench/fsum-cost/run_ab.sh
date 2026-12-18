#!/usr/bin/env bash
# The cost of `fsum` against `sum` over 10M REAL rows (humemai/humemdb#678). The Worker starts it as `bash ./run_ab.sh` with OUT=<claim>:
#   fsum-10m-r<k>   the timed claim (k = 1 to 3): measure.py, JSON lines in $OUT/fsum-10m.jsonl
# A timed claim counts when the host's throttled time is at most 1% of its wall time (`throttle_ms` of $HUMEMOPS_RUN_SAMPLES, cumulative).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
OUT="${OUT:?OUT names the claim}"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
sha256sum --quiet -c SHA256SUMS || { echo "the files differ from SHA256SUMS: rebuild the folder, never edit it" >&2; exit 2; }
set -a; . ./config.env; set +a
[[ "$OUT" =~ ^fsum-10m-r[1-3]$ ]] || { echo "unknown claim OUT=$OUT" >&2; exit 2; }
mkdir -p "$OUT" "$SCEN_ROOT/results"
echo "COMMIT $(cat COMMIT)"
uv run --no-project --with "duckdb==$DUCKDB_PIN" python -I -B measure.py > "$OUT/fsum-10m.jsonl"
cp "$OUT/fsum-10m.jsonl" "$SCEN_ROOT/results/$OUT.jsonl"
grep -c '"kind": "time"' "$OUT/fsum-10m.jsonl" | sed 's/^/timed lines: /'
grep '"kind": "check"' "$OUT/fsum-10m.jsonl"
