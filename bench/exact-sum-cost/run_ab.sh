#!/usr/bin/env bash
# The cost of the exact sum and average (humemai/humemdb#678). The Worker starts it as `bash ./run_ab.sh` with OUT=<claim>:
#   exact-sum-10m-r<k>   the timed claim (k = 1 to 3): the example `exact_sum_cost`, JSON lines in $OUT/exact-sum-10m.jsonl
# The example is built from COMMIT first (the build is not timed), then run with the rows fixed at 10,000,000.
# A timed claim counts when the host's throttled time is at most 1% of its wall time (`throttle_ms` of $HUMEMOPS_RUN_SAMPLES, cumulative).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
OUT="${OUT:?OUT names the claim}"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
sha256sum --quiet -c SHA256SUMS || { echo "the files differ from SHA256SUMS: rebuild the folder, never edit it" >&2; exit 2; }
set -a; . ./config.env; set +a
[[ "$OUT" =~ ^exact-sum-10m-r[1-3]$ ]] || { echo "unknown claim OUT=$OUT" >&2; exit 2; }
COMMIT="$(cat COMMIT)"
mkdir -p "$OUT" "$SCEN_ROOT/results"
SRC="$SCEN_ROOT/src-$COMMIT"
if [ "$(git -C "$SRC" rev-parse -q --verify HEAD 2>/dev/null || true)" != "$COMMIT" ]; then
  mkdir -p "$SRC"
  [ -d "$SRC/.git" ] || git -C "$SRC" init -q
  git -C "$SRC" fetch -q --depth 1 "$REPO_URL" "$COMMIT"
  git -C "$SRC" checkout -q FETCH_HEAD
fi
test "$(git -C "$SRC" rev-parse HEAD)" = "$COMMIT"
echo "COMMIT $COMMIT"
export CARGO_TARGET_DIR="$SCEN_ROOT/target"
(cd "$SRC" && cargo build --release -p humemdb --example exact_sum_cost --features analytics --locked)
"$CARGO_TARGET_DIR/release/examples/exact_sum_cost" 10000000 > "$OUT/exact-sum-10m.jsonl"
cp "$OUT/exact-sum-10m.jsonl" "$SCEN_ROOT/results/$OUT.jsonl"
grep -c '"kind":"time"' "$OUT/exact-sum-10m.jsonl" | sed 's/^/timed lines: /'
grep '"kind":"check"' "$OUT/exact-sum-10m.jsonl"
