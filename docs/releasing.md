# Releasing

`jaccl-rs` and `jaccl-rs-ffi` share a version, [changelog](../CHANGELOG.md),
`vX.Y.Z` tag and GitHub Release.

The [release workflow](../.github/workflows/release-plz.yml) processes pushes
to `main` one at a time. Each run checks for a merged release PR first. Only
when that check succeeds without publishing does [release-plz](../release-plz.toml)
look for changes and open or update a draft PR labelled `release`.

## Writing upgrade instructions

Include either or both sections in the PR description. Use the exact
top-level headings below and replace the comments with release text.
Omit empty sections. The next H1 or H2 ends the section.

```markdown
## Breaking changes

<!-- Identify the affected API and which callers must change. -->

## Upgrade notes

<!-- Show how to update the affected call sites or configuration. -->
```

Keep using Conventional Commit titles, including `!` for breaking changes.
The sections add prose only. A `docs:` follow-up with notes also appears
under Documentation if it affects a released package.

The draft job uses [release-plz-pr-notes](https://github.com/cylewitruk/release-plz-pr-notes)
to capture sections from merged PRs since the last version tag. It saves
`notes.json` in the run's `release-notes` artifact. Retries reuse it while
available. A new push takes a fresh snapshot, so edits to merged PRs can
change the next draft. Review the generated diff before merging.

## Reviewing the draft

1. Review the proposed version and API compatibility for each crate. Check
   public traits and the C header separately. `cargo-semver-checks` can miss
   changes that affect downstream implementations or C callers.
2. Review the shared `CHANGELOG.md` diff for both crates. If the entry is
   too long, the PR description may omit the entire changelog. Check that
   the draft job verified the notes against the generated diff.
   Correct the release configuration on `main` if needed.
3. To override the shared version, run `release-plz set-version X.Y.Z` at
   the workspace root on the release PR branch. Verify the workspace's
   `jaccl-rs` dependency, lockfile and shared changelog before pushing.
   Recheck the version if release-plz refreshes the draft.
4. For CI runs awaiting approval on a PR created or updated with
   `GITHUB_TOKEN`, select **Approve workflows to run** on the PR. CI builds
   the workspace with default features and verifies both crate archives on
   macOS and Linux.
5. Once both CI jobs pass, mark the PR ready and merge it. The workflow
   publishes `jaccl-rs` first, then `jaccl-rs-ffi`, pushes the shared tag and
   creates the GitHub Release from the changelog entry.

## If publishing fails

Before merging more changes, resolve the failure and rerun the failed jobs
on the original release run. Check both crates on crates.io and the shared
tag and GitHub Release. An ordinary push will not retry a partial release
because `release_always = false` ties publication to the release PR merge.
