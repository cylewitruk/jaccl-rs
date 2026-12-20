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
The shared changelog includes notes from every PR in the snapshot. A
`docs:` PR with notes also gets a Documentation entry when release-plz
selects its commit for a package.

The draft job uses [release-plz-pr-notes](https://github.com/cylewitruk/release-plz-pr-notes)
to capture sections from merged PRs since the last stable version tag. It saves
`notes.json` in the run's `release-notes` artifact. Retries reuse it while
available. A new push takes a fresh snapshot, so edits to merged PRs can
change the next draft. Review the generated diff before merging.

## Release candidates

To start a series, use `release-plz set-version 0.4.0-rc.1` on the draft
branch, substituting the intended version. GitHub labels prereleases
automatically. Both crates are public on crates.io after publication.

Promote on the **next generated draft** with `release-plz set-version 0.4.0`.
Running this on the tagged candidate would rename its changelog entry.
If no draft exists, a reviewed update to a packaged README with a
`docs:` title and an explicit `## Upgrade notes` section can supply
the new entry. Confirm the candidate heading remains intact.

Ordinary entries cover changes since the latest tag. Breaking changes
and upgrade notes repeat across candidates and the stable release,
covering every PR since the last stable tag. Review API compatibility
against that stable version as well as the candidate.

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
   Update the PR title, version table and comparison link. Apply the
   override last. A push to `main` or a rerun of the draft job can replace
   an edited PR. If that happens, repeat the override on the new draft.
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
