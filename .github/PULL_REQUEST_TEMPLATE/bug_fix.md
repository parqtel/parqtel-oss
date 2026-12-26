## Bug description

<!-- What was broken, and how did it manifest? Link the issue: Fixes #123 -->

## Root cause & fix

<!-- What caused the bug, and how does this PR fix it? -->

## Verification

- [ ] Regression test added that fails without the fix and passes with it
- [ ] `make lint` (`cargo fmt --check` + `cargo clippy --workspace --all-targets --locked -- -D warnings`)
- [ ] `make test` (`cargo test --workspace`) + doc tests
- [ ] Tested against a running instance (`make local-rebuild`) if applicable

## Checklist

- [ ] No `unwrap`, `expect` or `panic` outside tests (`unsafe_code` is forbidden workspace-wide)
- [ ] Documentation updated if user-facing behaviour changed
- [ ] Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/) and include `Co-authored-by: parqtel[bot] <373598310+parqtel[bot]@users.noreply.github.com>`

<!-- Every commit ends with this exact trailer line, after a blank line:
Co-authored-by: parqtel[bot] <373598310+parqtel[bot]@users.noreply.github.com>
-->

## Breaking changes

<!-- Write "None" if none. -->
