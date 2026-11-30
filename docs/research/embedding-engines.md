# Embedding SQLite and DuckDB: builds, linking, size, and licences

Research note, 2026-11-30, for [#16](https://github.com/humemai/humemdb/issues/16). Current releases on that day: SQLite 3.54.1, DuckDB 2.0.1 (LTS), `rusqlite` 0.43.0 with `libsqlite3-sys` 0.40.0, `duckdb` (duckdb-rs) 1.20001.0.

Later finding, 2026-11-30: Cargo allows one `libsqlite3-sys` in a build, so by their version requirements (not run) an application on sqlx 0.8.6 cannot add a library that needs `rusqlite` 0.43.0, while sqlx 0.9.1 accepts the newer binding ([engine prior work](engine-prior-work.md#7-rust-access-to-sqlite-and-duckdb)).

## Recommendation

1. **SQLite: `rusqlite` with `bundled`.** The same SQLite on every platform, a version above the [WAL-reset floor](concurrency-and-durability.md#version-floor), and compile options under the project's control. A system build can be offered to distributors, with a version check at open.
2. **DuckDB: an optional cargo feature, off by default.** The core library is small and builds fast; analytics costs an order of magnitude more of both. Release binaries that offer analytics compile it in (`duckdb/bundled`); development builds use the pinned prebuilt library. The [product note](product-note.md) recommends leaving analytics out of the first release.
3. **No runtime extension downloads.** The recommended analytics design ([copy fed by a change log](analytics-path.md)) does not need DuckDB's `sqlite` extension, so the library never has to fetch one.
4. **One SQLite per process on one file**, as a documented rule ([measured](analytics-path.md#1-two-copies-of-sqlite-in-one-process-lose-commits)).
5. **Raise `rust-version` when these crates are added.** The workspace says 1.85 and has no dependencies yet. `rusqlite` 0.43.0 declares 1.89 and `duckdb` 1.20001.0 declares 1.88. The parser proposed for `humemdb-cypher`, `decypher` 0.4.1, declares 1.94 ([architecture note](cypher-architecture.md)), so adding it raises the workspace to 1.94.

## Measured size and build time

A program that opens SQLite (and DuckDB) and runs one query ([experiment crate](experiments/m0/embed)), release profile with symbols stripped, clean target directory, GitHub-hosted runners, 2026-11-29 UTC. Build times depend on the runner and are one run each. `gz` is `gzip -9`, a rough guide to what a download or a Python wheel would weigh.

Sizes in MB (1 MB = 1,000,000 bytes), with the `gz` size in parentheses.

| platform | build | program | shared library to ship | build time |
|---|---|---|---|---|
| Linux x86_64 | SQLite only (bundled) | 2.4 (1.2) | none | 45 s |
| Linux x86_64 | with DuckDB, prebuilt library | 4.1 (1.8) | 96.5 (27.8) | 109 s |
| Linux x86_64 | with DuckDB, compiled from source | 57.3 (21.0) | none | 825 s |
| macOS arm64 | SQLite only (bundled) | 2.1 (1.1) | none | 36 s |
| macOS arm64 | with DuckDB, prebuilt library | 3.0 (1.4) | 133.7 (40.4) | 151 s |
| macOS arm64 | with DuckDB, compiled from source | 47.8 (16.6) | none | 677 s |
| Windows x86_64 | SQLite only (bundled) | 1.8 (1.0) | none | 23 s |
| Windows x86_64 | with DuckDB, prebuilt library | 3.0 (1.4) | 62.0 (19.5) | 137 s |
| Windows x86_64 | with DuckDB, compiled from source | 41.5 (14.2) | none | 970 s |

The build directory after compiling DuckDB from source took 931M (Linux x86_64), 774M (macOS arm64), 3.2G (Windows x86_64). The prebuilt library and the source build do not contain the same set of DuckDB extensions (the source build here enabled no extension features), so compare their sizes with care. Raw output: [Linux](experiments/m0/results/rust_linux.txt), [macOS](experiments/m0/results/rust_mac.txt), [Windows](experiments/m0/results/rust_win.txt). The `sqlite` extension file DuckDB downloads on Linux is 53.7 MB.

## Options

| engine | option | how | for | against |
|---|---|---|---|---|
| SQLite | bundled (recommended) | `rusqlite/bundled` | one version everywhere; no system dependency | updates arrive with a crate release; a second copy in processes that already have one |
| SQLite | system library | no feature, `SQLITE3_LIB_DIR` | distributions manage updates | old versions in the wild, including ones with the WAL-reset bug |
| DuckDB | prebuilt shared library | default features of `duckdb` (`download-lib`) | fast builds | needs the network at build time; a large library to ship beside the binary |
| DuckDB | compiled from source | `duckdb/bundled` | one self-contained binary | long builds, heavy on memory and disk in CI |
| DuckDB | prebuilt static libraries | the release's `duckdb-static-libs-*` archives (29 to 52 MB compressed) | static without compiling | not tried |

## Extensions

| extension | needed for | how it arrives |
|---|---|---|
| DuckDB `sqlite` | attaching a SQLite file | not a cargo feature of the published `duckdb` crate; installed at run time from DuckDB's repository, signed, and tied to the DuckDB version and platform ([docs](https://duckdb.org/docs/current/extensions/extension_distribution)); offline use means shipping the file. **Not needed by the recommendation** |
| DuckDB static extensions such as `icu` or `tpch` | optional features | `bundled-cmake`, which the duckdb-rs README calls experimental and which needs a git checkout |
| SQLite `vec1` or `sqlite-vec` | vector search inside SQLite | a C extension: compile it into the library and register it, or load it at run time (`rusqlite/load_extension`, off by default). The choice belongs to [#14](https://github.com/humemai/humemdb/issues/14); prefer compiling it in |
| SQLite `session` | changeset capture | `rusqlite/session`, which requires `buildtime_bindgen` (a C toolchain with `libclang` at build time). Not needed by the recommendation, which uses triggers |

## Licences

| component | licence | note |
|---|---|---|
| SQLite | public domain | |
| vec1 | public domain | the source file carries SQLite's blessing instead of a licence |
| `rusqlite`, `libsqlite3-sys` | MIT | |
| DuckDB | MIT | intellectual property held by the DuckDB Foundation ([statement](https://duckdb.org/why_duckdb)); the build includes third-party code under its own licences |
| `duckdb`, `libduckdb-sys` | MIT | |
| DuckDB `sqlite` extension | MIT | contains SQLite |
| sqlite-vec | MIT or Apache-2.0 | two licence files |
| usearch | Apache-2.0 | only if chosen |
| tiervec | Apache-2.0 | |
| SQLite.ai `sqlite-vector` | Elastic License 2.0 | excluded ([prior art](prior-art.md)). Correction, 2026-11-30: its licence file, changed 2026-09-10, is now Apache-2.0 ([landscape note](landscape.md)) |
| HumemDB | Apache-2.0 | |

Everything the recommendation uses is compatible with an Apache-2.0 library. A binary release still needs a notices file: crate licences can be collected and checked in CI (for example with `cargo-deny`), and the C and C++ code inside DuckDB has to be listed from its own source tree. That list has not been made.

## Not measured

Linux on ARM, musl, Windows on ARM, cross-compilation, wheel size of an actual Python package, link-time optimisation, and dropping unused SQLite or DuckDB features.
