## Summary

<!-- What feature does this PR add, and why? Link the issue: Closes #123 -->

## Motivation & design

<!-- Briefly explain the user problem, key design choices, and any trade-offs. -->

## Verification

<!-- How you checked this. Delete what does not apply. -->

- [ ] `make lint` (`cargo fmt --check` + `cargo clippy --workspace --all-targets --locked -- -D warnings`)
- [ ] `make test` (`cargo test --workspace`) + doc tests
- [ ] Tested against a running instance (`make local-rebuild` + relevant suites)

### Measured results (if performance-relevant)

<!--
Before:
After:
Method: <command>
Dataset / environment:
-->

## Checklist

- [ ] Tests added or updated for the new behaviour
- [ ] Documentation updated (`docs/`, `README.md`, `docs/api/openapi.yaml`) if behaviour, API or configuration changed
- [ ] No `unwrap`, `expect` or `panic` outside tests (`unsafe_code` is forbidden workspace-wide)
- [ ] Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/) and include `Co-authored-by: parqtel[bot] <373598310+parqtel[bot]@users.noreply.github.com>`

<!-- Every commit ends with this exact trailer line, after a blank line:
Co-authored-by: parqtel[bot] <373598310+parqtel[bot]@users.noreply.github.com>
-->

## Breaking changes

<!--
Any change to the HTTP API, on-disk format, configuration schema, default values or CLI behaviour. Write "None" if none.
-->

## Screenshots

<!-- UI changes only. -->
