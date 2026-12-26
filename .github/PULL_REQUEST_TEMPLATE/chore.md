## Summary

<!-- What maintenance, CI, refactoring, or dependency work does this PR perform, and why? -->

## Scope

- [ ] Build / CI / GitHub workflows
- [ ] Dependencies / MSRV / tooling
- [ ] Refactor / internal cleanup (no behaviour change)
- [ ] Packaging / Helm / Docker

## Verification

- [ ] `make lint` (`cargo fmt --check` + `cargo clippy --workspace --all-targets --locked -- -D warnings`)
- [ ] `make test` (`cargo test --workspace`)

## Checklist

- [ ] No unintended behaviour changes
- [ ] Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/) and include `Co-authored-by: parqtel[bot] <373598310+parqtel[bot]@users.noreply.github.com>`

<!-- Every commit ends with this exact trailer line, after a blank line:
Co-authored-by: parqtel[bot] <373598310+parqtel[bot]@users.noreply.github.com>
-->

## Breaking changes

<!-- Write "None" if none. -->
