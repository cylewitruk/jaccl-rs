# Releasing

`jaccl-rs` and `jaccl-rs-ffi` share a version, [changelog](../CHANGELOG.md),
`vX.Y.Z` tag and GitHub Release.

On pushes to `main`, the [release workflow](../.github/workflows/release-plz.yml)
opens or updates a draft PR labelled `release`. [release-plz](../release-plz.toml)
proposes a version based on Conventional Commits and `cargo-semver-checks`.
Opening the PR with `GITHUB_TOKEN` does not trigger CI.

1. Review the proposed version and edit the changelog entry for both crates.
2. To override the version, run `release-plz set-version jaccl-rs@X.Y.Z` on
   the PR branch with the desired version and push the changes.
3. Mark the PR ready and merge it. The workflow publishes `jaccl-rs` first,
   then `jaccl-rs-ffi`, pushes the shared tag and creates the GitHub Release
   from the changelog entry.
