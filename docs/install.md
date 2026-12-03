# Build from source

The first release, `0.2.0.dev0`, is prepared and not published yet ([#285](https://github.com/humemai/humemdb/issues/285)), so today you build HumemDB on your machine. From the release on, the Python binding installs from PyPI with `uv add --prerelease allow humemdb`: `0.2.0.dev0` is a pre-release, which uv installs only when asked, and the same command installs `0.2.0` and later when they exist. Once a version without `dev` is the newest, `uv add humemdb` is enough.

To build it you need:

- Git
- Rust, installed with [rustup](https://rustup.rs). HumemDB needs Rust 1.94 or later, and inside the repository rustup picks the release pinned in `rust-toolchain.toml`.
- A C compiler, since SQLite and `vec1` are compiled from source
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
3.54.1
```

The last line is the version of the SQLite that HumemDB bundles and always runs. The version of HumemDB itself is `humemdb.__version__`:

```python
import humemdb

print(humemdb.__version__)
```

```text
0.2.0.dev0
```

## Rust

In a Rust project, depend on the repository with Git.

```bash
cargo new myapp-rs
cd myapp-rs
cargo add humemdb --git https://github.com/humemai/humemdb
cargo build
```

Continue with the [quickstart in Python](quickstart-python.md) or the [quickstart in Rust](quickstart-rust.md).
