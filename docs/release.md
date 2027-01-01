# Release workflow

This document describes the release workflow. The repository uses
[`Cocogitto`](https://docs.cocogitto.io/) to check commits, write the
changelog, and bump the version. The command name is `cog`.

## Commit format

Write every commit subject in this form:

```text
<type>(<scope>): <description>
```

`<type>` is one of these values: `feat`, `fix`, `docs`, `test`,
`refactor`, `perf`, `build`, `ci`, `chore`.

`<scope>` is optional. Use a short name for the changed area, for example
`ci` or `hooks`. `<description>` is a short sentence in the imperative mood.
Do not end the subject with a period.

A commit that breaks compatibility adds `!` before the colon:

```text
feat(api)!: remove the old flag
```

A `BREAKING CHANGE:` footer also marks a breaking change.

## Enforcement

The repository enforces the commit format in two places:

- `scripts/check-commits.sh` runs `cog check`. `scripts/ci.sh` and the
  cakwe check job run this script.
- `.githook/pre-push` runs the cakwe check and test jobs before each push.
  A bad commit in the history stops the push.

Do not use `--no-verify` to skip these checks. The
[check pipeline](ci.md) describes the scripts and cakwe jobs.

## Changelog

`cog bump` generates `CHANGELOG.md`. Do not edit the file by hand. The
Markdown check skips this file. The file has no entry until the first
release.

## Versioning

`cog` selects the next version from the commit types:

- `fix` bumps PATCH.
- `feat` bumps MINOR.
- `!` or `BREAKING CHANGE:` bumps MAJOR.

Tags have the `v` prefix, for example `v1.2.3`.

`cog bump --auto` never jumps from `0.y.z` to `1.0.0`. The `0.y.z` series
marks a version before the first stable release.

## Guarantees

`cog.toml` sets these rules:

- The bump runs on `main` only.
- The changelog updates automatically.
- The version bump changes the crate version in `Cargo.toml` and
  `Cargo.lock`.
- The bump creates one version commit and one tag. It creates no merge
  commit.

## Make a release

Use the `main` branch. Commit or stash all changes first. Install
`cocogitto` from [`mise.toml`](../mise.toml) if needed:

```bash
mise install
```

Run the release on the host:

```bash
scripts/release.sh
```

The script checks the repository state, then runs `cog bump --auto`.
`--auto` is the default selector. A version flag replaces `--auto`:

```bash
scripts/release.sh --version 1.0.0
```

The preflight requires a clean worktree, an attached branch, a Git user
name, a Git user email, and `cog` on `PATH`. The command does three steps:

1. It updates `CHANGELOG.md` and the crate version in `Cargo.toml` and
    `Cargo.lock`.
2. It creates a version commit.
3. It creates a tag with the `v` prefix.

Push `main` and then the tag:

```bash
git push origin main
git push origin v1.2.3
```

The tag starts [`.github/workflows/release.yml`](../.github/workflows/release.yml).
The workflow runs the checks in `.github/workflows/ci.yml`, builds the
cargo-dist artifacts, uploads them, and creates the GitHub Release. The
`release: published` event starts
[`.github/workflows/release-container-image.yaml`](../.github/workflows/release-container-image.yaml).
That workflow publishes the container image for the tag. For a stable
release, it also publishes the `latest` tag.

## Build a release binary with cakwe

The cakwe release job builds the binary in a Linux environment:

```bash
cakwe run --file .cakwe/release.yaml
```

The job runs `mise install rust`, then builds with
`cargo build --locked --profile dist`. It copies `tele-s3` into the
`tele-s3-out` volume and prints the size and SHA-256 digest. Export the
artifact with:

```bash
cakwe volume export tele-s3-out target/release-artifacts
```

The version bump, artifact publishing, and container publishing remain
separate steps. The cakwe job does not tag or create a GitHub Release.

## Troubleshooting

### `cog` is not on `PATH`

The `cog` command must be on `PATH`. The check and release script print
this message when the tool is absent:

```text
error: cog is not on PATH. Install cocogitto first.
```

Run `mise install` and open a new shell.

### The commit check rejects a message

`scripts/ci.sh` and the cakwe check job run `scripts/check-commits.sh`.
That script runs `cog check`. A bad message fails the check.

To correct the last commit:

```bash
git commit --amend
```

To correct an older commit:

```bash
git rebase -i HEAD~<n>
```

Then run the checks again. Do not use `--no-verify`.

### The Markdown check skips `CHANGELOG.md`

`cog bump` generates the file. The file format can disagree with the
Markdown rules. `scripts/check-markdown.sh` skips the file on purpose.
Do not add the file to the check.
