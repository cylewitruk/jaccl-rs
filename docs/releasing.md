# Releasing

[release-plz](https://release-plz.dev) handles versions, the changelog, crates.io, the tag and
the GitHub Release. It is configured in `release-plz.toml` and runs from
`.github/workflows/release-plz.yml`.

`jaccl-rs` and `jaccl-rs-ffi` share one version (`version_group`), one `CHANGELOG.md`, one
`vX.Y.Z` tag and one GitHub Release.

## Flow

1. Every push to `main` updates a release PR (label `release`). It bumps the workspace version
   and adds a `CHANGELOG.md` entry from the commits since the last release. It opens as a
   draft.
2. Edit the PR before merging: tidy the changelog entry, check the version, and mark it ready.
   The version bump follows Conventional Commits and `cargo-semver-checks`. To pick another
   version, run `release-plz set-version jaccl-rs@0.X.Y` on the PR branch and push.
3. Merging it publishes `jaccl-rs`, then `jaccl-rs-ffi`, to crates.io. It then pushes the tag
   and creates the GitHub Release, using the version's changelog section as notes.

The release PR is opened with `GITHUB_TOKEN`, so CI doesn't run on it; it only changes the
version and the changelog.

## Requirements

- **Repository setting:** *Actions → General → Allow GitHub Actions to create and approve pull
  requests*, for the release PR.
- **First release:** crates.io trusted publishing cannot create a crate. Before merging the
  first release PR, add a `CARGO_REGISTRY_TOKEN` repository secret: a crates.io API token with
  the `publish-new` scope.
- **After the first release:** add a trusted publisher on crates.io for workflow
  `release-plz.yml` on both crates, then delete the secret. Later releases then need no stored
  token.
