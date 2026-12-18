# Releasing

`jaccl-rs` and `jaccl-rs-ffi` share a version, [changelog](../CHANGELOG.md),
`vX.Y.Z` tag and GitHub Release.

The [release workflow](../.github/workflows/release-plz.yml) processes pushes
to `main` one at a time. Each run checks for a merged release PR first. Only
when that check succeeds without publishing does [release-plz](../release-plz.toml)
look for changes and open or update a draft PR labelled `release`.

1. Review the version proposed from Conventional Commits and
   `cargo-semver-checks`. Edit the changelog entry for both crates.
2. To override the version, run `release-plz set-version jaccl-rs@X.Y.Z` on
   the PR branch with the desired version and push the changes.
3. For CI runs awaiting approval on a PR created or updated with
   `GITHUB_TOKEN`, select **Approve workflows to run** on the PR.
4. Mark the PR ready and merge it. The workflow publishes `jaccl-rs` first,
   then `jaccl-rs-ffi`, pushes the shared tag and creates the GitHub Release
   from the changelog entry.

## If publishing fails

Before merging more changes, resolve the failure and rerun the failed jobs
on the original release run. Check both crates on crates.io and the shared
tag and GitHub Release. An ordinary push will not retry a partial release
because `release_always = false` ties publication to the release PR merge.
