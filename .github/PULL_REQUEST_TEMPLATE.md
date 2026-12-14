## Summary

<!-- Describe what this PR changes and why. -->

## Verification Checklist

- [ ] `cargo fmt --all -- --check`
- [ ] `cargo clippy --workspace --all-targets -- -D warnings`
- [ ] `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`
- [ ] `cargo test --workspace`
- [ ] `./scripts/check_secrets.sh` (confirm zero `.share` tokens, keys, JWTs, or workspace hostnames)
- [ ] Updated `COMPATIBILITY.md` / `CHANGELOG.md` if behavior or protocol support changed
