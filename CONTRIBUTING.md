# Contributing to HumemDB

[Build from source](docs/install.md) and check the [open issues](https://github.com/humemai/humemdb/issues). The [workspace](crates/) contains the engine, bindings, server, and conformance tests. Keep the Cypher compiler independent of the engine. Check the [component pins](docs/components.md#how-versions-are-kept-current) before updating SQLite or Arrow.

## Tests and performance

Add a regression test for the affected behavior. Where work could grow with input size, bound it with a deterministic check such as [SQLite instruction counts](crates/humemdb/tests/walk_by_ends.rs).

For a feature change, run the [speed kit](bench/overhead/python/kit/README.md) with `--only` for the affected operations. Compare the base and feature commits in three runs on the same host, or record a baseline for a new operation. Include [HTTP round trips](bench/overhead/python/README.md#http-round-trips-1167) for changes to the server or its client. The [server suite](bench/overhead/python/kit/README.md#server-suite-1194) covers vector replies and repeated writes with one and four clients.

[Pull request checks](.github/workflows/ci.yml) target ten minutes of active time, up to fifteen with a warm cache. Shared runners check correctness without latency cutoffs. The `run-slow` label requests additional checks. Review the [scheduled workflows](.github/workflows/) for crash tests, fuzzing, and nightly checks.

## Documentation

Edit [the guides](docs/) and [navigation](mkdocs.yml) together. The site publishes from release tags. Build locally with `uv run --no-project --python 3.12 --with-requirements docs-site/requirements.txt mkdocs build --strict`. Change the vendored theme upstream in [design-system](https://github.com/humemai/design-system).

CI [runs the examples](docs-site/run_snippets.py) in the root README and guides. A `text` block must match the preceding example’s output. Register pages containing Rust examples in [the engine crate](crates/humemdb/src/lib.rs) for doctests. CI runs shell examples against [the checkout under test](.github/workflows/build-docs.yml).
