## Cost

|  | sqlite3-parser | sqlparser | syntaqlite-syntax |
|---|---|---|---|
| version, release date | 0.17.0, 2026-06-30 | 0.64.0, 2026-11-09 | 0.14.0, 2026-11-05 |
| first release | 2021-02-07 | 2018-09-03 | 2026-03-14 |
| releases in the last 12 months | 2 | 4 | 83 |
| downloads, 90 days | 995,744 | 24,849,589 | 9,818 |
| licence | Apache-2.0/MIT | Apache-2.0 | Apache-2.0 |
| crates added besides itself | 11 | 17 | 3 |
| build time added, s (median) | 10 (10 to 10) | 65 (65 to 65) | 5 (5 to 5) |
| binary size added, MB | 0.41 | 4.14 | 0.26 |
| binary size added, stripped, MB | 0.34 | 3.60 | 0.24 |

Runs: 1. Release build with fat LTO and 2 jobs, minus an empty program. Load of the 16-thread machine during the runs: 14 to 18.

Dependencies (normal and build): **sqlite3-parser**: bitflags 2.13.2, bumpalo 3.20.4, cc 1.15.0, equivalent 1.0.3, fallible-iterator 0.3.0, find-msvc-tools 0.1.18, hashbrown 0.17.2, indexmap 2.15.0, log 0.4.35, memchr 2.8.4, shlex 2.0.1; **sqlparser**: ar_archive_writer 0.5.5, cc 1.15.0, cfg-if 1.0.5, find-msvc-tools 0.1.18, libc 0.2.192, log 0.4.35, memchr 2.8.4, object 0.39.1, proc-macro2 1.0.107, psm 0.1.32, quote 1.0.47, recursive 0.1.1, recursive-proc-macro-impl 0.1.1, shlex 2.0.1, stacker 0.1.25, syn 2.0.119, unicode-ident 1.0.27; **syntaqlite-syntax**: cc 1.15.0, find-msvc-tools 0.1.18, shlex 2.0.1.

## Inputs

SQLite 3.54.1. A statement that several tasks of sql-extras wrote is counted once.

| source | texts | SQLite compiles | SQLite: syntax error | SQLite: other error |
|---|---|---|---|---|
| sql-extras | 312 | 312 | 0 | 0 |
| routing.rs | 131 | 122 | 4 | 5 |
| differential.rs | 534 | 498 | 0 | 36 |
| traps | 125 | 116 | 5 | 4 |
| generator | 30,000 | 28,373 | 30 | 1,597 |
| operator-pairs | 2,495 | 2,218 | 86 | 191 |
| flat-expressions | 100,000 | 79,363 | 5,709 | 14,928 |
| mutants | 109,900 | 4,844 | 100,648 | 4,408 |

## Trees

Counts of texts. The first five rows are about texts that SQLite compiles.

### sql-extras

| result | sqlite3-parser | sqlparser | syntaqlite-syntax |
|---|---|---|---|
| same SQLite program | 312 | 312 | 312 |
| other program, same rows | 0 | 0 | 0 |
| other program, other rows | 0 | 0 | 0 |
| printed text does not compile | 0 | 0 | 0 |
| parser refuses, SQLite compiles | 0 | 0 | 0 |
| parser accepts, SQLite: syntax error | 0 | 0 | 0 |
| parser panics | 0 | 0 | 0 |

### routing.rs

| result | sqlite3-parser | sqlparser | syntaqlite-syntax |
|---|---|---|---|
| same SQLite program | 121 | 122 | 122 |
| other program, same rows | 0 | 0 | 0 |
| other program, other rows | 1 | 0 | 0 |
| printed text does not compile | 0 | 0 | 0 |
| parser refuses, SQLite compiles | 0 | 0 | 0 |
| parser accepts, SQLite: syntax error | 0 | 0 | 0 |
| parser panics | 0 | 0 | 0 |

### differential.rs

| result | sqlite3-parser | sqlparser | syntaqlite-syntax |
|---|---|---|---|
| same SQLite program | 497 | 495 | 497 |
| other program, same rows | 0 | 0 | 0 |
| other program, other rows | 0 | 1 | 0 |
| printed text does not compile | 1 | 2 | 1 |
| parser refuses, SQLite compiles | 0 | 0 | 0 |
| parser accepts, SQLite: syntax error | 0 | 0 | 0 |
| parser panics | 0 | 0 | 0 |

### traps

| result | sqlite3-parser | sqlparser | syntaqlite-syntax |
|---|---|---|---|
| same SQLite program | 115 | 99 | 116 |
| other program, same rows | 0 | 2 | 0 |
| other program, other rows | 0 | 3 | 0 |
| printed text does not compile | 0 | 3 | 0 |
| parser refuses, SQLite compiles | 1 | 9 | 0 |
| parser accepts, SQLite: syntax error | 0 | 3 | 0 |
| parser panics | 0 | 0 | 0 |

### generator

| result | sqlite3-parser | sqlparser | syntaqlite-syntax |
|---|---|---|---|
| same SQLite program | 28,373 | 27,959 | 28,373 |
| other program, same rows | 0 | 1 | 0 |
| other program, other rows | 0 | 16 | 0 |
| printed text does not compile | 0 | 397 | 0 |
| parser refuses, SQLite compiles | 0 | 0 | 0 |
| parser accepts, SQLite: syntax error | 0 | 0 | 0 |
| parser panics | 0 | 0 | 0 |

### operator-pairs

| result | sqlite3-parser | sqlparser | syntaqlite-syntax |
|---|---|---|---|
| same SQLite program | 2,218 | 1,899 | 2,218 |
| other program, same rows | 0 | 41 | 0 |
| other program, other rows | 0 | 93 | 0 |
| printed text does not compile | 0 | 44 | 0 |
| parser refuses, SQLite compiles | 0 | 141 | 0 |
| parser accepts, SQLite: syntax error | 0 | 0 | 0 |
| parser panics | 0 | 0 | 0 |

### flat-expressions

| result | sqlite3-parser | sqlparser | syntaqlite-syntax |
|---|---|---|---|
| same SQLite program | 79,363 | 54,807 | 79,363 |
| other program, same rows | 0 | 7,049 | 0 |
| other program, other rows | 0 | 5,282 | 0 |
| printed text does not compile | 0 | 1,009 | 0 |
| parser refuses, SQLite compiles | 0 | 11,216 | 0 |
| parser accepts, SQLite: syntax error | 0 | 60 | 0 |
| parser panics | 0 | 0 | 0 |

### mutants

| result | sqlite3-parser | sqlparser | syntaqlite-syntax |
|---|---|---|---|
| same SQLite program | 4,840 | 4,617 | 4,844 |
| other program, same rows | 0 | 11 | 0 |
| other program, other rows | 4 | 37 | 0 |
| printed text does not compile | 0 | 33 | 0 |
| parser refuses, SQLite compiles | 0 | 146 | 0 |
| parser accepts, SQLite: syntax error | 0 | 5,279 | 0 |
| parser panics | 0 | 0 | 0 |

### all sources

| result | sqlite3-parser | sqlparser | syntaqlite-syntax |
|---|---|---|---|
| same SQLite program | 115,839 | 90,310 | 115,845 |
| other program, same rows | 0 | 7,104 | 0 |
| other program, other rows | 5 | 5,432 | 0 |
| printed text does not compile | 1 | 1,488 | 1 |
| parser refuses, SQLite compiles | 1 | 11,512 | 0 |
| parser accepts, SQLite: syntax error | 0 | 5,342 | 0 |
| parser panics | 0 | 0 | 0 |

## Depth, release build

The largest nesting count that works; the word says what happens one step further (`died` is a killed process). `200,000+`: no limit found.

### parse, 2 MiB stack

| shape | sqlite | sqlite3-parser | syntaqlite | sqlparser | sqlparser-no-limit |
|---|---|---|---|---|---|
| brackets | 2,493 refused | 200,000+ | 200,000+ | 46 refused | 65,322 died |
| not | 999 refused | 200,000+ | 200,000+ | 46 refused | 65,322 died |
| minus | 999 refused | 200,000+ | 200,000+ | 46 refused | 65,322 died |
| scalar-subquery | 43 refused | 200,000+ | 200,000+ | 23 refused | 11,876 died |
| from-subquery | 415 refused | 200,000+ | 200,000+ | 23 refused | 7,684 died |
| concat-chain | 999 refused | 200,000+ | 200,000+ | 32,660 died | 32,660 died |
| and-chain | 999 refused | 200,000+ | 200,000+ | 32,661 died | 32,661 died |
| function-calls | 831 refused | 200,000+ | 200,000+ | 46 refused | 21,772 died |
| case | 498 refused | 200,000+ | 200,000+ | 46 refused | 21,772 died |
| in-subquery | 43 refused | 200,000+ | 200,000+ | 23 refused | 10,886 died |
| union-chain | 499 refused | 200,000+ | 200,000+ | 65,319 died | 65,319 died |

### parse, 8 MiB stack

| shape | sqlite | sqlite3-parser | syntaqlite | sqlparser | sqlparser-no-limit |
|---|---|---|---|---|---|
| brackets | 2,493 refused | 200,000+ | 200,000+ | 46 refused | 200,000+ |
| not | 999 refused | 200,000+ | 200,000+ | 46 refused | 200,000+ |
| minus | 999 refused | 200,000+ | 200,000+ | 46 refused | 200,000+ |
| scalar-subquery | 43 refused | 200,000+ | 200,000+ | 23 refused | 47,623 died |
| from-subquery | 415 refused | 200,000+ | 200,000+ | 23 refused | 30,814 died |
| concat-chain | 999 refused | 200,000+ | 200,000+ | 130,964 died | 130,964 died |
| and-chain | 999 refused | 200,000+ | 200,000+ | 130,965 died | 130,965 died |
| function-calls | 831 refused | 200,000+ | 200,000+ | 46 refused | 87,308 died |
| case | 498 refused | 200,000+ | 200,000+ | 46 refused | 87,308 died |
| in-subquery | 43 refused | 200,000+ | 200,000+ | 23 refused | 43,654 died |
| union-chain | 499 refused | 200,000+ | 200,000+ | 200,000+ | 200,000+ |

### debug, 2 MiB stack

| shape | sqlite3-parser | syntaqlite | sqlparser |
|---|---|---|---|
| brackets | 5,437 died | 200,000+ | 46 refused |
| not | 10,037 died | 200,000+ | 46 refused |
| minus | 10,037 died | 200,000+ | 46 refused |
| scalar-subquery | 1,331 died | 200,000+ | 23 refused |
| from-subquery | 1,134 died | 200,000+ | 23 refused |
| concat-chain | 9,320 died | 200,000+ | 4,658 died |
| and-chain | 9,320 died | 200,000+ | 4,658 died |
| function-calls | 2,776 died | 200,000+ | 46 refused |
| case | 2,836 died | 200,000+ | 46 refused |
| in-subquery | 1,208 died | 200,000+ | 23 refused |
| union-chain | 200,000+ | 200,000+ | 5,434 died |

### debug, 8 MiB stack

| shape | sqlite3-parser | syntaqlite | sqlparser |
|---|---|---|---|
| brackets | 21,821 died | 200,000+ | 46 refused |
| not | 40,285 died | 200,000+ | 46 refused |
| minus | 40,285 died | 200,000+ | 46 refused |
| scalar-subquery | 5,343 died | 200,000+ | 23 refused |
| from-subquery | 4,553 died | 200,000+ | 23 refused |
| concat-chain | 37,407 died | 200,000+ | 18,701 died |
| and-chain | 37,407 died | 200,000+ | 18,701 died |
| function-calls | 11,142 died | 200,000+ | 46 refused |
| case | 11,384 died | 200,000+ | 46 refused |
| in-subquery | 4,849 died | 200,000+ | 23 refused |
| union-chain | 200,000+ | 200,000+ | 21,818 died |

### print, 2 MiB stack

`sqlite3-parser` here is the harness's bracket printer, not the released crate.

| shape | sqlite3-parser | sqlparser |
|---|---|---|
| brackets | 14,514 died | 46 refused |
| not | 18,661 died | 46 refused |
| minus | 18,661 died | 46 refused |
| scalar-subquery | 6,531 died | 23 refused |
| from-subquery | 8,708 died | 23 refused |
| concat-chain | 18,661 died | 32,660 died |
| and-chain | 18,661 died | 32,661 died |
| function-calls | 9,330 died | 46 refused |
| case | 18,661 died | 46 refused |
| in-subquery | 6,531 died | 23 refused |
| union-chain | 200,000+ | 65,319 died |

### print, 8 MiB stack

`sqlite3-parser` here is the harness's bracket printer, not the released crate.

| shape | sqlite3-parser | sqlparser |
|---|---|---|
| brackets | 58,205 died | 46 refused |
| not | 74,835 died | 46 refused |
| minus | 74,835 died | 46 refused |
| scalar-subquery | 26,192 died | 23 refused |
| from-subquery | 34,923 died | 23 refused |
| concat-chain | 74,835 died | 130,964 died |
| and-chain | 74,835 died | 130,965 died |
| function-calls | 37,417 died | 46 refused |
| case | 74,835 died | 46 refused |
| in-subquery | 26,192 died | 23 refused |
| union-chain | 200,000+ | 200,000+ |

## Depth, debug build

The largest nesting count that works; the word says what happens one step further (`died` is a killed process). `200,000+`: no limit found.

### parse, 2 MiB stack

| shape | sqlite | sqlite3-parser | syntaqlite | sqlparser |
|---|---|---|---|---|
| brackets | 2,493 refused | 200,000+ | 200,000+ | 46 refused |
| not | 999 refused | 200,000+ | 200,000+ | 46 refused |
| minus | 999 refused | 200,000+ | 200,000+ | 46 refused |
| scalar-subquery | 43 refused | 200,000+ | 200,000+ | 23 refused |
| from-subquery | 415 refused | 200,000+ | 200,000+ | 23 refused |
| concat-chain | 999 refused | 200,000+ | 200,000+ | 26,079 died |
| and-chain | 999 refused | 200,000+ | 200,000+ | 26,080 died |
| function-calls | 831 refused | 200,000+ | 200,000+ | 46 refused |
| case | 498 refused | 200,000+ | 200,000+ | 46 refused |
| in-subquery | 43 refused | 200,000+ | 200,000+ | 23 refused |
| union-chain | 499 refused | 200,000+ | 200,000+ | 26,080 died |

### parse, 8 MiB stack

| shape | sqlite | sqlite3-parser | syntaqlite | sqlparser |
|---|---|---|---|---|
| brackets | 2,493 refused | 200,000+ | 200,000+ | 46 refused |
| not | 999 refused | 200,000+ | 200,000+ | 46 refused |
| minus | 999 refused | 200,000+ | 200,000+ | 46 refused |
| scalar-subquery | 43 refused | 200,000+ | 200,000+ | 23 refused |
| from-subquery | 415 refused | 200,000+ | 200,000+ | 23 refused |
| concat-chain | 999 refused | 200,000+ | 200,000+ | 104,722 died |
| and-chain | 999 refused | 200,000+ | 200,000+ | 104,724 died |
| function-calls | 831 refused | 200,000+ | 200,000+ | 46 refused |
| case | 498 refused | 200,000+ | 200,000+ | 46 refused |
| in-subquery | 43 refused | 200,000+ | 200,000+ | 23 refused |
| union-chain | 499 refused | 200,000+ | 200,000+ | 104,724 died |

### debug, 2 MiB stack

| shape | sqlite3-parser | syntaqlite | sqlparser |
|---|---|---|---|
| brackets | 2,324 died | 200,000+ | 46 refused |
| not | 3,254 died | 200,000+ | 46 refused |
| minus | 3,254 died | 200,000+ | 46 refused |
| scalar-subquery | 957 died | 200,000+ | 23 refused |
| from-subquery | 1,016 died | 200,000+ | 23 refused |
| concat-chain | 3,337 died | 200,000+ | 1,779 died |
| and-chain | 3,337 died | 200,000+ | 1,779 died |
| function-calls | 1,807 died | 200,000+ | 46 refused |
| case | 1,807 died | 200,000+ | 46 refused |
| in-subquery | 923 died | 200,000+ | 23 refused |
| union-chain | 200,000+ | 200,000+ | 4,189 died |

### debug, 8 MiB stack

| shape | sqlite3-parser | syntaqlite | sqlparser |
|---|---|---|---|
| brackets | 9,346 died | 200,000+ | 46 refused |
| not | 13,084 died | 200,000+ | 46 refused |
| minus | 13,084 died | 200,000+ | 46 refused |
| scalar-subquery | 3,848 died | 200,000+ | 23 refused |
| from-subquery | 4,088 died | 200,000+ | 23 refused |
| concat-chain | 13,420 died | 200,000+ | 7,165 died |
| and-chain | 13,420 died | 200,000+ | 7,165 died |
| function-calls | 7,269 died | 200,000+ | 46 refused |
| case | 7,269 died | 200,000+ | 46 refused |
| in-subquery | 3,711 died | 200,000+ | 23 refused |
| union-chain | 200,000+ | 200,000+ | 16,874 died |

### print, 2 MiB stack

`sqlite3-parser` here is the harness's bracket printer, not the released crate.

| shape | sqlite3-parser | sqlparser |
|---|---|---|
| brackets | 2,605 died | 46 refused |
| not | 3,177 died | 46 refused |
| minus | 3,177 died | 46 refused |
| scalar-subquery | 1,760 died | 23 refused |
| from-subquery | 3,831 died | 23 refused |
| concat-chain | 3,177 died | 26,079 died |
| and-chain | 3,177 died | 26,080 died |
| function-calls | 2,605 died | 46 refused |
| case | 3,256 died | 46 refused |
| in-subquery | 1,760 died | 23 refused |
| union-chain | 200,000+ | 26,080 died |

### print, 8 MiB stack

`sqlite3-parser` here is the harness's bracket printer, not the released crate.

| shape | sqlite3-parser | sqlparser |
|---|---|---|
| brackets | 10,469 died | 46 refused |
| not | 12,768 died | 46 refused |
| minus | 12,768 died | 46 refused |
| scalar-subquery | 7,074 died | 23 refused |
| from-subquery | 15,396 died | 23 refused |
| concat-chain | 12,768 died | 104,722 died |
| and-chain | 12,768 died | 104,724 died |
| function-calls | 10,469 died | 46 refused |
| case | 13,087 died | 46 refused |
| in-subquery | 7,074 died | 23 refused |
| union-chain | 200,000+ | 104,724 died |
