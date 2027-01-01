# Check pipeline

This document describes the repository checks and tests. The checks run in
cakwe jobs. The Git hooks call the same jobs.

## Overview

The cakwe job files are:

- `.cakwe/check.yaml` runs every check script.
- `.cakwe/test.yaml` runs the Rust test suite.
- `.cakwe/release.yaml` builds the release binary.

Run a job from the repository root:

```bash
cakwe run --file .cakwe/check.yaml
cakwe run --file .cakwe/test.yaml
cakwe run --file .cakwe/release.yaml
```

The check job installs the tools from `mise.toml`, then runs each
`scripts/check-*.sh` script in a separate step. The test job runs
`cargo test`.

The `pre-commit` and `pre-push` hooks in `.githook/` call the check and test
jobs directly. They load `$HOME/.config/cakwe/env` when it exists. Enable
the hooks with:

```bash
git config core.hooksPath .githook
chmod +x .githook/pre-commit .githook/pre-push
```

Do not use `--no-verify` to skip the hooks.

## Run checks on the host

[`scripts/ci.sh`](../scripts/ci.sh) is the host runner. It changes to the
repository root, runs every `scripts/check-*.sh` in name order, and stops
at the first failure. It prints `run: <script>` before each check and
`all checks passed (N scripts)` after the last check.

```bash
scripts/ci.sh
```

You need the tools from `mise.toml` on `PATH`. Run `mise install` first.
[`mise`](https://mise.jdx.dev/) installs the tools. The scripts use the
tools from `PATH` and do not call `mise`.

Run one check directly from the repository root:

```bash
./scripts/check-bash.sh
```

The check scripts are:

- `scripts/check-bash.sh`
- `scripts/check-cargo-deny-advisories.sh`
- `scripts/check-cargo-deny-bans.sh`
- `scripts/check-cargo-deny-licenses.sh`
- `scripts/check-cargo-deny-sources.sh`
- `scripts/check-cargo.sh`
- `scripts/check-clippy.sh`
- `scripts/check-commits.sh`
- `scripts/check-dclint.sh`
- `scripts/check-dockerfmt.sh`
- `scripts/check-editorconfig.sh`
- `scripts/check-gitleaks.sh`
- `scripts/check-hadolint.sh`
- `scripts/check-jactionlint.sh`
- `scripts/check-markdown.sh`
- `scripts/check-mise.sh`
- `scripts/check-rustfmt.sh`
- `scripts/check-shfmt.sh`
- `scripts/check-zizmor.sh`

`scripts/check-mise.sh` exits 0 with a skip message when `mise` is absent.

## Format the files

The checks never write files. Use the format scripts to apply formatting.

Apply every formatter:

```bash
scripts/format.sh
```

`scripts/format.sh` runs each `scripts/format-*.sh` in name order. It
prints `run: <script>` before each script and stops at the first failure.
When no format script exists, it prints `no format scripts`.

Apply one formatter:

```bash
scripts/format-shfmt.sh
scripts/format-dockerfmt.sh
scripts/format-dclint.sh
scripts/format-rustfmt.sh
```

The format scripts use the same tools and file selection as their matching
check scripts. Commit the changed files after formatting.

## Add a new check

1. Create `scripts/check-<area>.sh` and make it executable.

    ```bash
    chmod +x scripts/check-<area>.sh
    ```

2. Start the script with a shebang, a short comment, and strict shell
    options:

    ```bash
    #!/usr/bin/env bash
    # Check every <area> file with <tool>.
    set -euo pipefail
    ```

3. Check each required command with `command -v`. Print an `error:` message
    to stderr when a command is missing, and exit non-zero.

4. Change to the repository root with `git rev-parse --show-toplevel`.
    Do not use a relative or hardcoded path.

5. Collect files from Git. Include tracked and untracked files and exclude
    ignored files.

    ```bash
    mapfile -d '' -t files < <(
      git ls-files -z --cached --others --exclude-standard -- '<pattern>'
    )
    ```

6. Run the tool in read-only mode. Do not use a fix flag. Print one short
    result line. Exit non-zero on failure.

7. Add the tool to [`mise.toml`](../mise.toml) when needed. Use a major
    constraint, not `latest`.

8. Add a step for the check in [`.cakwe/check.yaml`](../.cakwe/check.yaml).
    Use the existing step style:

    ```yaml
      - name: <area>
        cmd: ["bash", "scripts/check-<area>.sh"]
    ```

    The cakwe job runs steps in file order. Add the step near related
    checks. `scripts/ci.sh` finds the script automatically by file name.

9. Test the failure path. Add a file with a known violation, run the cakwe
    check job or `scripts/ci.sh`, and confirm a non-zero exit. Remove the
    file and confirm a zero exit.

### When existing files fail the check

Fix the files. Do not disable the check or a rule. Add the check before
the files that must pass it. Do not add a config file that disables a
rule.

### Example check script

```bash
#!/usr/bin/env bash
# Check every YAML file with yamllint.
set -euo pipefail

if ! command -v git >/dev/null 2>&1; then
  echo "error: git is not on PATH. Install git first." >&2
  exit 1
fi

if ! command -v yamllint >/dev/null 2>&1; then
  echo "error: yamllint is not on PATH. Install yamllint first." >&2
  exit 1
fi

cd "$(git rev-parse --show-toplevel)"

mapfile -d '' -t files < <(
  git ls-files -z --cached --others --exclude-standard -- \
    '*.yml' '*.yaml'
)

if (( ${#files[@]} == 0 )); then
  echo "no YAML files"
  exit 0
fi

yamllint --strict "${files[@]}"
echo "checked ${#files[@]} YAML files"
```

## GitHub Actions

[`.github/workflows/ci.yml`](../.github/workflows/ci.yml) runs checks on
pull requests, pushes to `main`, manual runs, schedules, and release calls.
The workflow has a `check` matrix job plus `pr-title`, `gitleaks`,
`editorconfig`, and `dependency-review` jobs. `dependency-review` runs
only on pull requests.

Pin each container image by digest and each action by commit SHA. Add a
comment with the pinned version.

The version bump runs on the host with `scripts/release.sh`. On a tag
push, [`.github/workflows/release.yml`](../.github/workflows/release.yml)
calls `ci.yml` through `workflow_call`, builds the cargo-dist artifacts,
uploads them, and creates the GitHub Release. On the `release: published`
event, [`.github/workflows/release-container-image.yaml`](../.github/workflows/release-container-image.yaml)
publishes the container image. The [release workflow](release.md)
describes the release steps.

## Rules for a check script

- Do not use the network. A check that downloads data is not
  deterministic.
- Do not write to the working tree. Use a temporary directory for scratch
  files.
- Do not fix files. Report the problem and exit non-zero.
- Do not use secrets. A check must not need credentials.
- Write deterministic and short output. Print the tool output on failure.
- Exit non-zero when a check fails.

## Troubleshooting

### A required tool is not on `PATH`

Run `mise install` and open a new shell. If the tool is still absent, the
check prints:

```text
error: shellcheck is not on PATH. Install shellcheck first.
```

### The hooks do not run

Check the hook path:

```bash
git config --get core.hooksPath
```

The output must be `.githook`. If it is empty or different, run:

```bash
git config core.hooksPath .githook
chmod +x .githook/pre-commit .githook/pre-push
```

### A check passes on one machine but fails on another

A tool version or environment differs. Align the tool with
[`mise.toml`](../mise.toml). Remove network access and file writes from the
check. Reproduce the problem in a clean checkout.

### `--no-verify` bypasses the hooks

`--no-verify` skips the commit or push hooks. Use it only in an emergency.
Do not use it to merge a failing change.
