"""What a tree model costs at query time (humemdb#616): ensembles of `trees` trees of `depth` levels written out as
Rust `if`/`else`, compiled with `rustc -O`, and timed. The splits are random: the cost of a walk does not follow
from what the tree learned. Two models are walked for each choice, one per engine.

    uv run --no-project python -I -B infer.py <work-folder> <out.jsonl>
"""

import json
import pathlib
import random
import subprocess
import sys

FEATURES = 48
TREES = (1, 10, 30, 100, 300)
DEPTHS = (3, 4, 6, 8)


def node(r, depth):
    if depth == 0:
        return f"{r.random():.6f}"
    feature, threshold = r.randrange(FEATURES), r.random()
    return f"if x[{feature}] < {threshold:.6f} {{ {node(r, depth - 1)} }} else {{ {node(r, depth - 1)} }}"


def source(trees, depth, seed):
    r = random.Random(seed)
    # one function per tree, not inlined: a single huge function compiles for hours
    fns = "".join(
        f"#[inline(never)]\nfn t{i}(x: &[f64; {FEATURES}]) -> f64 {{ {node(r, depth)} }}\n" for i in range(2 * trees)
    )
    both = " + ".join(f"t{i}(x)" for i in range(2 * trees))
    return f"""{fns}
fn predict(x: &[f64; {FEATURES}]) -> f64 {{ {both} }}
fn main() {{
    use std::hint::black_box;
    use std::time::Instant;
    // many different inputs, so that the branches are not learned
    let mut s = 0x9e3779b97f4a7c15u64;
    let inputs: Vec<[f64; {FEATURES}]> = (0..4096)
        .map(|_| std::array::from_fn(|_| {{ s ^= s << 13; s ^= s >> 7; s ^= s << 17; (s >> 11) as f64 / (1u64 << 53) as f64 }}))
        .collect();
    for rep in 1..=3 {{
        let calls = 200_000;
        let started = Instant::now();
        for i in 0..calls {{ black_box(predict(black_box(&inputs[i % inputs.len()]))); }}
        println!("{{{{\\"trees\\":{trees},\\"depth\\":{depth},\\"rep\\":{{rep}},\\"ns_per_choice\\":{{:.1}}}}}}", started.elapsed().as_nanos() as f64 / calls as f64);
    }}
}}
"""


def main(work, out):
    work = pathlib.Path(work)
    work.mkdir(parents=True, exist_ok=True)
    with open(out, "w", encoding="utf-8") as results:
        for trees in TREES:
            for depth in DEPTHS:
                # 600 trees of 256 leaves is more code than any router would carry
                if trees * 2**depth > 20_000:
                    continue
                src, binary = work / f"m{trees}x{depth}.rs", work / f"m{trees}x{depth}"
                src.write_text(source(trees, depth, 616), encoding="utf-8")
                subprocess.run(["rustc", "-O", "--edition", "2021", str(src), "-o", str(binary)], check=True)
                text = subprocess.run([str(binary)], check=True, capture_output=True, text=True).stdout
                for line in text.splitlines():
                    row = json.loads(line)
                    row["binary_bytes"] = binary.stat().st_size
                    results.write(json.dumps(row) + "\n")
                results.flush()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
