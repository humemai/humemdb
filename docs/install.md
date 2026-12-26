# Build from source

The latest release is `0.7.0`; the first release was `0.2.0` ([#285](https://github.com/humemai/humemdb/issues/285), [#226](https://github.com/humemai/humemdb/issues/226)). The Python binding installs with `uv add humemdb`. `0.4.1` is the last version with a ready package for Intel Macs: there, a later version is built from source, which needs a Rust compiler (from 0.6 also a C++ compiler, and minutes more), and `uv add humemdb==0.4.1` avoids that. uv takes `0.7.0` over `0.6.0`, `0.5.2`, `0.5.1`, `0.5.0`, `0.4.1`, `0.4.0`, `0.3.0`, `0.2.0`, and the development versions, which stay on PyPI. The install of `0.2.0` was run in a clean `uv init` project, with no compiler, on all six wheel targets (manylinux x86-64 and aarch64, musllinux, macOS arm64 and x86-64, Windows): the quickstart example and the snippets of these pages passed on each. [A workflow](https://github.com/humemai/humemdb/blob/main/.github/workflows/install-from-index.yml) repeats it every week, on the version that `uv add humemdb` resolves to. The old `0.0.0` and `0.1.0.dev0` to `0.1.0.dev4` on PyPI are an earlier, different package and are yanked. Upgrading from `0.2.0`: on a vector index made by `0.2.0`, a Cypher write to its vector, `CREATE VECTOR INDEX` on its column, and a Cypher vector search of it are refused until the index is made again, and SQL writes to that column are not checked, so migrate before any of them, see [the vector storage change](cypher.md#upgrading-from-020-vectors-are-stored-as-float32-blobs). Upgrading from `0.3.0` needs no migration: a file that `0.3.0` made opens in `0.4.0` with the same answers, a full-text index made by `0.3.0` keeps its tokenizer (`unicode61`; only indexes made by `0.4.0` default to `porter unicode61`), and `0.3.0` opens a file that `0.4.0` wrote. A file that `0.4.0` or a later version made opens in `0.7.0` with no migration. One exception, whichever version made the file: two kinds of vector index that you trained yourself need a step, one of them before the upgrade ([the item on SQLite 3.55.0](https://github.com/humemai/humemdb/blob/main/CHANGELOG.md) says which). Do upgrade, and first read [the changes that can break a caller](https://github.com/humemai/humemdb/blob/main/CHANGELOG.md).

To build it from source instead, you need:

- Git
- Rust, installed with [rustup](https://rustup.rs). HumemDB needs Rust 1.94 or later, and inside the repository rustup picks the release pinned in `rust-toolchain.toml`.
- A C compiler, since SQLite and `vec1` are compiled from source
- For Python: a C++ compiler too, since from 0.6 the package has DuckDB inside and compiles it. On Alpine and other musl systems, a package that you build from source also needs `libstdc++` where it runs; the ready musllinux wheel does not. The first build takes minutes longer: between 14 and 28 minutes on CI runners with an empty cache ([#839](https://github.com/humemai/humemdb/issues/839))
- For Python: [uv](https://docs.astral.sh/uv/). The binding needs CPython 3.11 or later.

## Python

Clone the repository and run the example. The first run compiles the extension, which takes a while.

```bash
git clone https://github.com/humemai/humemdb.git
cd humemdb/crates/humemdb-python
uv run python examples/quickstart.py
```

```text
Ada knows Grace
{'name': 'Ada'}
{'name': 'Grace'}
(1,)
```

To use it in a project of your own, add the directory of the binding to that project. Run this from the directory that holds your clone.

```bash
uv init myapp
cd myapp
uv add ../humemdb/crates/humemdb-python
uv run python -c "import humemdb; print(humemdb.sqlite_version)"
```

```text
3.55.0
```

The last line is the version of the SQLite that HumemDB bundles and always runs. The version of HumemDB itself is `humemdb.__version__`:

```python
import humemdb

print(humemdb.__version__)
```

```text
0.7.0
```

## Rust

In a Rust project, depend on the repository with Git.

```bash
cargo new myapp-rs
cd myapp-rs
cargo add humemdb --git https://github.com/humemai/humemdb
cargo build
```

DuckDB is the cargo feature `analytics`, off by default in Rust: add `--features analytics` to `cargo add` to have it ([limits](limits.md#duckdb-in-the-python-package)). It needs a C++ compiler.

Continue with the [quickstart in Python](quickstart-python.md) or the [quickstart in Rust](quickstart-rust.md).
