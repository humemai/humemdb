# Which parser should the router read SQLite statements with?

Step 1 of the typed routing, the typed verdict beside today's over the same texts, is in [`step1.md`](step1.md). Step 2, the typed verdict in place of the token rules, is in [`step2.md`](step2.md).

**Decided: `sqlite3-parser` 0.17.0** (part 1 of #857), with the two depth rules below: parse only
what SQLite has prepared, and stop the router's own walk at 200 levels. It is a translation of
SQLite's own grammar into Rust, it keeps the quotes of names, it does not crash while parsing, and
every statement it read differently from SQLite came from one bug: `LIMIT x, y` is read with the two
numbers swapped. The router already refuses `LIMIT a, b` from the tokens (`routing.rs`), and that
refusal stays until a release holds the upstream fix
([gwenn/lemon-rs `8c187b87e`](https://github.com/gwenn/lemon-rs/commit/8c187b87e), 2026-10-24, in no
release when this was measured).

`syntaqlite-syntax` had no different tree in what the check saw (less than for the others, below)
and is smaller, but its tree drops the quotes of
names, so the router cannot see `"x"` (a string when no column is called `x`) without reading the
source text again. It also calls itself an internal crate. `sqlparser` is not usable: it builds other
trees than SQLite for ordinary expressions, such as `a || b * c` and `a ISNULL`.

<!-- compare -->
|  | sqlite3-parser | sqlparser | syntaqlite-syntax |
|---|---|---|---|
| version, date | 0.17.0, 2026-06-30 | 0.64.0, 2026-11-09 | 0.14.0, 2026-11-05 |
| licence | Apache-2.0/MIT | Apache-2.0 | Apache-2.0 |
| grammar | SQLite's `parse.y`, translated to Rust | hand-written, many dialects | SQLite's grammar, compiled as C |
| crates added besides itself | 11 | 17 | 3 |
| build time added, s | 10 | 65 | 5 |
| binary size added, stripped, MB | 0.34 | 3.60 | 0.24 |
| downloads, 90 days | 995,744 | 24,849,589 | 9,818 |
| first release; releases in 12 months | 2021-02-07; 2 | 2018-09-03; 4 | 2026-03-14; 83 |
| commits in 12 months (by the busiest author) | 74 (71) | 535 (278) | 1,325 (1,316) |
| a refusal is reported as | error with line and column | message with line and column | message with offset and length, sometimes a partial tree |
| texts of people and tests with a different tree | 2 | 11 | 1 |
| all texts with a different tree | 6 | 14,024 | 1 |
| texts checked only in part (see below) | 0 | 0 | 29,436 |
| refuses what SQLite compiles | 1 | 11,512 | 0 |
| accepts what SQLite calls a syntax error | 0 | 5,342 | 0 |
| depth: parse and drop (2 MiB stack) | 200,000+ | refuses after 23 (scalar-subquery), dies after 32,660 (concat-chain) | 200,000+ |
| depth: `{:?}` of the tree (2 MiB stack) | dies after 1,134 (from-subquery) | refuses after 23 (scalar-subquery), dies after 4,658 (concat-chain) | 200,000+ |
| depth: print the tree (2 MiB stack; `sqlite3-parser` with the harness's bracket printer) | dies after 6,531 (scalar-subquery) | refuses after 23 (scalar-subquery), dies after 32,660 (concat-chain) | no such function |
<!-- /compare -->

A "different tree" means that the tree, printed with brackets around every expression, does not
compile to the same SQLite program as the original text. One of them is harmless and every parser has
it (a column name, below). The `{:?}` of a `syntaqlite-syntax` tree does not walk into it, so its
number says nothing about a walk.

## Where a tree differed from SQLite

[`results/differences.jsonl`](results/differences.jsonl) holds the examples, with the statement, the
printed tree, and the first instruction that differs. [`results/tables.md`](results/tables.md) has the
counts for each source.

### sqlite3-parser 0.17.0

| statement | what happened | dangerous? |
|---|---|---|
| `SELECT agent, hits FROM memories ORDER BY id LIMIT 2, 3` (routing.rs), and 4 mutants with `LIMIT 2, 3` | The tree says 2 rows after skipping 3. SQLite skips 2 and returns 3. | **Yes.** The wrong tree. |
| `SELECT q."max(r)" \|\| 'a' FROM (SELECT max(r) FROM e) q` (differential.rs) | The printed subquery names its column `max((r))`, so the outer name is not found. | No. SQLite names a column after its text. |
| `SELECT a/**/\|\|/**/b FROM t /* open` (trap) | Refused. SQLite takes a block comment that never ends. | No. A refusal keeps the read on SQLite. |

The `LIMIT` tree does not tell which of the two forms was written, so a caller cannot correct it from
the tree alone.

### syntaqlite-syntax 0.14.0

No different tree. The one failure is the same column name case as above.

**The check is weaker for this parser.** In 568 of the 1,048 texts of people and tests that SQLite
compiles (283 of the 312 of sql-extras) the renderer left some part as it was written, because
the node ranges overlap or reach outside their parent. So "no different tree" says little about those.

It has no printer, so the harness wrote operators again from the tree's fields and kept the source text
for the rest of the statement. That checks how expressions are grouped, not how the rest of a
statement is read. `LIMIT 1, 2` was checked by hand: correct.

Three things a router would have to work around:

- A name's text has no quotes: `"x"`, `[x]`, `` `x` ``, and `x` look the same, and `"a""b"` is not
  unescaped. The quote can be found only in the source byte before the name.
- A node's source range can include the clause word before it (`WHERE x`, `FILTER (WHERE x)`).
- The crate's own description says "Internal parser and tokenizer for syntaqlite, not intended for
  direct use".

### sqlparser 0.64.0

The main causes, each with one example. All are wrong trees.

| SQLite reads | sqlparser reads |
|---|---|
| `i * j \|\| 'x'` as `i * (j \|\| 'x')` | `(i * j) \|\| 'x'` |
| `~ a \|\| b` as `(~ a) \|\| b`, `~ a * b` as `(~ a) * b` | `~ (a \|\| b)`, `~ (a * b)` |
| `a + b -> c` as `a + (b -> c)` | `(a + b) -> c` |
| `a -> b \|\| c` as `(a -> b) \|\| c` | `a -> (b \|\| c)` |
| `a LIKE b = c` as `(a LIKE b) = c` | `a LIKE (b = c)` |
| `a LIKE b ESCAPE c = d` as `(a LIKE b ESCAPE c) = d` | `a LIKE b ESCAPE (c = d)` |
| `a IS NOT DISTINCT FROM b = c` as `(a IS NOT DISTINCT FROM b) = c` | `a IS NOT DISTINCT FROM (b = c)` |
| `a + b ISNULL` as a test for NULL | the column `a + b` with the name `ISNULL` |
| `date '2020-01-01'` as the column `date` with a name | a date literal |
| `0x7fffffffffffffff` as an integer | the blob `X'7fffffffffffffff'` |

It also refuses `a ISNULL = d`, `a NOT GLOB b`, `CROSS JOIN ... ON`, `CAST(a AS unsigned big int)`,
`AS MATERIALIZED`, and `EXCLUDE` in a window frame, and it accepts texts such as `SELECT ON`.

## Depth: how to never crash the host process

**Parse only a statement that SQLite has already prepared.** SQLite refuses what is nested too deeply
(999 for `NOT` and `||` chains, 2,493 brackets, 415 subqueries in `FROM`, 43 scalar subqueries), and
those limits are below what `sqlite3-parser` survives.

- `sqlite3-parser` parses any depth tried (200,000): its parse stack is on the heap. Dropping the tree
  is free (the tree lives in an arena).
- Walking the tree recursively is what can kill the process: `{:?}`, printing, and the router's own
  walk. On a 2 MiB stack the smallest limits of `{:?}` were 1,134 levels in a release build and 923 in
  a debug build (nested subqueries).
- In a debug build, `{:?}` dies at 2,324 brackets, and SQLite accepts 2,493. So the SQLite check alone
  is not enough.
- **The limit to set: the router counts the depth of its own walk and gives up (the read stays on
  SQLite) at 200 levels.** That is more than four times below the smallest number measured, and
  ordinary SQL is nowhere near it. Do not call `{:?}` on a tree outside that limit.
- The limit is on the depth of the tree, not on brackets: `1 || 1 || 1 ...` is a deep tree with no
  bracket.
- The router's own walk has other stack frames than `{:?}`. Part 2 has to test its walk at the limit.

Full numbers: the depth tables of [`results/tables.md`](results/tables.md). For comparison,
`sqlparser` has a nesting limit of 50 that refuses `NOT` 47 times in a row, and that limit does not
stop it from dying on a long `||` or `UNION` chain.

## How the tree check works

For each text, and for each parser:

1. SQLite prepares the original (rusqlite 0.43.0 with its bundled SQLite, as HumemDB runs it).
2. The parser parses it. The tree is printed with brackets around every expression. Brackets add
   nothing to SQLite's own tree. `sqlparser`'s tree gets a bracket node around each expression.
   `sqlite3-parser`'s tree cannot be changed, so a patch adds the brackets in its printer
   ([`harness/s3p-parens.patch`](harness/s3p-parens.patch)); the parser is not patched.
3. `EXPLAIN` of both texts must give the same instructions. If not, the rows of both are compared,
   sorted (the first 5,000), so a difference in order alone counts as "same rows". It still counts
   as a different tree.

The tables hold edge values: NULL, integers and reals mixed, text that looks like a number, and
integers at the limits.

The texts:

| source | what it is |
|---|---|
| sql-extras | the 1,197 statements of [`../sql-extras`](../sql-extras) that run on SQLite, 312 of them distinct |
| routing.rs, differential.rs | the query literals of the two test files |
| generator | 30,000 statements of the random generator of `differential.rs`, seeds 1 to 10 |
| traps | [`harness/traps.sql`](harness/traps.sql), written for this check |
| operator-pairs | every pair of operators without brackets |
| flat-expressions | 100,000 random expressions without brackets |
| mutants | the first four sources with one or two tokens changed; most are not valid SQL |

The mutants are joined again with blanks from a simple tokenizer, which also splits `?1`, `.5`,
`x'41'`, and a doubled quote. Many are not valid SQL for that reason alone.

## How to repeat it

From this folder:

```sh
W=/some/scratch/dir
# cost: build time and size. Save each run as results/measure-N.log.
BUILD_DIR=/some/build/dir bash parser-cost/measure.sh > results/measure-N.log   # N: the next free number
mkdir -p $W && for c in sqlite3-parser sqlparser syntaqlite-syntax; do
  curl -s -A research-script https://crates.io/api/v1/crates/$c > $W/crate-$c.json; done
for p in sqlite3-parser:gwenn/lemon-rs sqlparser:apache/datafusion-sqlparser-rs \
         syntaqlite-syntax:LalitMaganti/syntaqlite; do
  gh api "repos/${p#*:}/commits?since=2025-12-23T00:00:00Z&per_page=100" --paginate \
    --jq '.[].commit.author.name' > $W/commits-${p%:*}.txt; done
uv run --no-project python report.py cost $W
# trees
uv run --no-project python harness/inputs.py $W
(cd harness && bash prepare.sh && cargo run --release -- tree $W ../results)
uv run --no-project python report.py differences $W
# depth (slow: many child processes, some take gigabytes; give it a memory limit)
(cd harness && cargo run --release -- depth ../results && cargo run -- depth ../results)
uv run --no-project python report.py tables
uv run --no-project python report.py compare
```

The depth run keeps what `results/depth-*.json` already holds. Delete those files to measure again.

## Not checked

- Statements that write (`INSERT`, `UPDATE`, `DELETE`, DDL), apart from what setup the tests use: the
  router only reads.
- The 113 templates of the two test files (a literal with a `{...}` hole).
- The parts of a tree that brackets do not show, such as how joins and compound selects nest, beyond
  what the printed text keeps. For `syntaqlite-syntax` only expressions are checked.
- SQL with HumemDB's extras, and NUL bytes or invalid UTF-8 in a statement.
- Parse time on large statements, memory use, and fuzzing for panics beyond these texts.
- Security review of the crates' code, including `unsafe` and the C code of `syntaqlite-syntax`.
- The program that measures the size of `syntaqlite-syntax` prints the root node only and does not
  walk the tree, unlike the other two, so its size may be understated.
- The print depth of `sqlite3-parser` is that of the harness's bracket printer, not of the released
  crate. The router does not print trees.
- Build time was measured once, with the machine busy (load 14 to 18 on 16 threads). The sizes do
  not depend on load.
- Builds for other targets (Windows, macOS, musl, wasm).
- Stacks under 2 MiB.
