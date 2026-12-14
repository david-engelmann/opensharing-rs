# Contributing to `opensharing-rs`

Thank you for helping improve `opensharing-rs`!

## Development Setup

- Install Rust `1.88+` via [`rustup`](https://rustup.rs/). On macOS, ensure `$HOME/.cargo/bin` precedes any Homebrew LLVM/rustc toolchain in your `PATH`.
- All unit, property, conformance, and integration tests run offline without cloud credentials:
  ```bash
  cargo fmt --all -- --check
  cargo clippy --workspace --all-targets -- -D warnings
  cargo test --workspace
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
  ```

## Secret Safety Rules

- Never commit `.share` profiles, bearer tokens, AWS/R2 credentials, JWTs, signed URLs, or real workspace hostnames.
- Any new or updated fixture under `tests/conformance/` must pass `./scripts/check_secrets.sh` and `cargo test -p opensharing-cli --test conformance`.
- Live Databricks captures must only use `./scripts/databricks/02_run_capture.sh <path-to.share>` with the `.share` file stored outside the repository with `0600` permissions, followed immediately by `./scripts/databricks/03_teardown.sql`.

## Submitting Changes

- Keep protocol changes aligned with the Linux Foundation OpenSharing v2 specification and document any Databricks provider quirks in `COMPATIBILITY.md`.
- Avoid `unwrap()`, `expect()` on external inputs, `todo!()`, or `unimplemented!()` in library/binary code; prefer explicit typed errors and `proptest` coverage on new parsers.
- Run `cargo deny check` when adding or updating dependencies.
