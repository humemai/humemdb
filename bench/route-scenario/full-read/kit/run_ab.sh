#!/usr/bin/env bash
# The full read of humemai/humemdb#985: SELECT without filter, grouping, sort, or join, SQLite against the DuckDB copy.
# Started as `OUT=<label> bash ./run_ab.sh` in the kit folder. Labels:
#   build          untimed: build the Rust program and the wheel from src/ (a `git archive` of the commit in COMMIT)
#   smoke          untimed: 1,000 rows, 2 repeats. Never a result
#   full-r1..r3    timed: the sizes and repeats of config.env. Needs HUMEMOPS_RUN_SAMPLES
# Output: results/<label>/results.json and summary.md (also printed). A label builds first when the build is missing.
# Exit: 0 done, 2 usage or setup, 3 throttled (invalid), 4 a run failed, no rows, or the engines' rows differ.
# The kit asks for no particular cpus. KIT_DRYRUN=1 skips the Worker-only check; a dry run is never a result.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"
. "$HERE/config.env"
OUT="${OUT:-}"
case "$OUT" in build | smoke | full-r[123]) ;; *) echo "OUT must be build, smoke, or full-r1..r3 (got '$OUT')" >&2; exit 2 ;; esac
sha256sum --quiet -c SHA256SUMS || { echo "the kit differs from SHA256SUMS" >&2; exit 2; }
O="$HERE/results/$OUT"
if [ -d "$O" ] && [ -n "$(ls -A "$O")" ]; then echo "refused: $O already holds a run; use a fresh kit folder" >&2; exit 2; fi
if [[ "$OUT" == full-* ]] && [ "${KIT_DRYRUN:-0}" != 1 ] && { [ -z "${HUMEMOPS_RUN_SAMPLES:-}" ] || [ ! -e "$HUMEMOPS_RUN_SAMPLES" ]; }; then
    echo "refused: a timed run needs HUMEMOPS_RUN_SAMPLES" >&2
    exit 2
fi
mkdir -p "$O"
COMMIT="$(cat COMMIT)"
W="${KIT_WORK:-$HERE/work}"
T="${CARGO_TARGET_DIR:-$W/target}"
BIN="$W/bin/full-read"
mkdir -p "$W/bin"

build() {
    [ "$(cat "$W/built" 2>/dev/null || true)" != "$COMMIT" ] || return 0
    rm -rf "$W/wheel" "$W/built"
    # rustup takes the toolchain of src/rust-toolchain.toml from the working folder
    (cd src && ${BUILD_WRAP:-nice -n 10} cargo build --release --locked --manifest-path bench/route-scenario/Cargo.toml \
        --bin full-read --target-dir "$T") >"$O/build-rust.log" 2>&1 || { tail -n 20 "$O/build-rust.log" >&2; exit 4; }
    cp "$T/release/full-read" "$BIN"
    (cd src && ${BUILD_WRAP:-nice -n 10} uvx "maturin==$K_MATURIN" build --release --locked \
        --manifest-path crates/humemdb-python/Cargo.toml --target-dir "$T" --out "$W/wheel") >"$O/build-wheel.log" 2>&1 ||
        { tail -n 20 "$O/build-wheel.log" >&2; exit 4; }
    printf '%s' "$COMMIT" >"$W/built"
}
build
(cd src && rustc -vV) >"$O/versions.txt"
[ "$OUT" != build ] || exit 0

if [ "$OUT" = smoke ]; then SIZES=1000 REPS=2; else SIZES="$K_ROWS" REPS="$K_REPS"; fi
wheel="$(ls "$W"/wheel/humemdb-*.whl)"
# the database files and SQLite's temporary files stay in memory, off the host's disk
DATA="$(mktemp -d /dev/shm/humemdb-full-read-XXXXXX)"
trap 'rm -rf -- "$DATA"' EXIT
trap 'exit 143' INT TERM
export SQLITE_TMPDIR="$DATA"
throttle_ms() {
    [ -n "${HUMEMOPS_RUN_SAMPLES:-}" ] && [ -e "${HUMEMOPS_RUN_SAMPLES:-}" ] || return 0
    tail -n 1 "$HUMEMOPS_RUN_SAMPLES" | grep -o '"throttle_ms": *[0-9]*' | grep -o '[0-9]*$' || true
}
{
    printf 'commit %s\nlabel %s\nsizes %s\nreps %s\nstarted %s\nnproc %s\n' "$COMMIT" "$OUT" "$SIZES" "$REPS" "$(date -Is)" "$(nproc)"
    uname -srm
    grep -m1 'model name' /proc/cpuinfo
    printf 'wheel %s\n' "$(sha256sum "$wheel")"
} >"$O/env.txt"
before="$(throttle_ms)"
t0="$(date +%s%3N)"
cells=0
for rows in $SIZES; do
    for table in narrow mixed long; do
        echo "rust $table $rows at $(date -Is)" >>"$O/run.log"
        "$BIN" "$table" "$rows" "$REPS" "$DATA/rust.db" "$O/lines.jsonl" >>"$O/run.log" 2>&1 || { tail -n 20 "$O/run.log" >&2; exit 4; }
        echo "python $table $rows at $(date -Is)" >>"$O/run.log"
        uv run --no-project -p "$K_PYTHON" --with "$wheel" python -I -B "$HERE/full_read.py" measure "$table" "$rows" "$REPS" \
            "$DATA" "$O/lines.jsonl" >>"$O/run.log" 2>&1 || { tail -n 20 "$O/run.log" >&2; exit 4; }
    done
    cells=$((cells + 5))
done
t1="$(date +%s%3N)"
after="$(throttle_ms)"
uv run --no-project -p "$K_PYTHON" python -I -B "$HERE/full_read.py" summary "$O/lines.jsonl" "$O/results.json" "$cells" \
    >"$O/summary.md" || { cat "$O/summary.md"; exit 4; }
cat "$O/summary.md"
if [[ "$OUT" == full-* ]] && [ -n "$before" ] && [ -n "$after" ]; then
    max="${HUMEMOPS_THROTTLE_MAX_PCT:-1}"
    pct="$(awk -v a="$after" -v b="$before" -v w="$((t1 - t0))" 'BEGIN { printf "%.3f", (a - b) * 100 / w }')"
    echo "throttled_pct $pct max $max" | tee -a "$O/env.txt"
    if awk -v p="$pct" -v m="$max" 'BEGIN { exit !(p > m) }'; then
        echo "INVALID: throttled" | tee "$O/INVALID.txt" >&2
        exit 3
    fi
fi
