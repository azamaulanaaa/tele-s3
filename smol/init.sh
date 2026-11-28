#!/usr/bin/env bash
# Provision the check tools inside a smolvm guest.
# Run this script from /workspace, the repository root in the guest.
# The local pack build and the remote run both use this script.
# A remote run with a cache disk mounts /cache. The downloads, the mise
# data, and the mise binary then land on /cache. A machine from a
# published base reuses them. The wiring under /etc and /usr/local/bin
# lives on the overlay and is written again on every run.
set -euo pipefail

if [[ ! -d /workspace ]]; then
  echo "error: /workspace is missing." >&2
  exit 1
fi
cd /workspace

# The cache disk is present only on a remote machine that asked for one.
cache_dir=""
if [[ -d /cache ]]; then
  cache_dir=/cache
fi

# The mode marker names what this machine brought along. A warm machine
# found the cached mise binary. A cold machine must download everything.
init_mode="cold"
if [[ -n "$cache_dir" && -x "${cache_dir}/bin/mise" ]]; then
  init_mode="warm"
fi

# Point the mise download cache and the mise data at the cache disk. The
# data directory also holds the shims.
mise_data="${HOME}/.local/share/mise"
if [[ -n "$cache_dir" ]]; then
  mise_data="${cache_dir}/mise-data"
  export MISE_DATA_DIR="$mise_data"
  export MISE_CACHE_DIR="${cache_dir}/mise-cache"
  mkdir -p "$MISE_DATA_DIR" "$MISE_CACHE_DIR"
  # The apt archive cache holds the downloaded packages.
  mkdir -p "${cache_dir}/apt-archives"
  rm -rf /var/cache/apt/archives
  ln -sfn "${cache_dir}/apt-archives" /var/cache/apt/archives
fi

# Run one provisioning step in a guest login shell.
# Print the step label and keep the exit code when the step fails.
run_step() {
  local label="$1"
  local command="$2"
  local rc
  bash -lc "set -euo pipefail; $command" || {
    rc=$?
    echo "error: $label failed." >&2
    exit "$rc"
  }
}

run_step "package install" \
  'export DEBIAN_FRONTEND=noninteractive && apt-get update && apt-get install -y --no-install-recommends bash build-essential ca-certificates curl git && rm -rf /var/lib/apt/lists/*'

# The mise binary lives on the cache disk when one is present. A machine
# from a published base finds it there and skips the download.
if [[ "$init_mode" == "warm" ]]; then
  ln -sf "${cache_dir}/bin/mise" /usr/local/bin/mise
else
  mise_path=/usr/local/bin/mise
  if [[ -n "$cache_dir" ]]; then
    mise_path="${cache_dir}/bin/mise"
    mkdir -p "${cache_dir}/bin"
  fi
  # shellcheck disable=SC2016
  run_step "mise install script" \
    "curl --fail --location --silent --show-error https://mise.run | MISE_INSTALL_PATH=${mise_path} sh"
  if [[ -n "$cache_dir" ]]; then
    ln -sf "${cache_dir}/bin/mise" /usr/local/bin/mise
  fi
fi
run_step "mise tools install" 'cd /workspace && mise install'

# Every tool in mise.toml must install. A cached base can keep an install
# record without the tool. Stop before the checks run.
# shellcheck disable=SC2016
run_step "mise tools check" \
  'cd /workspace && missing="$(mise ls --missing)"; if [[ -n "$missing" ]]; then printf "%s\n" "$missing" >&2; echo "error: the mise tools are missing." >&2; exit 1; fi'

# The local pack build keeps its image small. The remote cache path
# keeps the cache for the next machine.
if [[ -z "$cache_dir" ]]; then
  run_step "mise cache clear" 'mise cache clear'
fi

run_step "git safe directory" 'git config --global --add safe.directory /workspace'

# The profile file covers login shells. It names the mise data directory,
# because a shim reads MISE_DATA_DIR to find its tool. Without the name, a
# shim reads the default data directory and finds no tool.
# shellcheck disable=SC2016
run_step "mise profile file" \
  'mise_data="${MISE_DATA_DIR:-$HOME/.local/share/mise}"; mkdir -p /etc/profile.d; printf "export MISE_DATA_DIR=\"%s\"\nexport PATH=\"%s/shims:\$PATH\"\n" "$mise_data" "$mise_data" > /etc/profile.d/mise.sh'
# Link each shim into /usr/local/bin. Stop when a shim is dangling or does
# not run. A silent skip hides a tool that did not install.
# shellcheck disable=SC2016
run_step "mise shim links" \
  'shim_dir="${MISE_DATA_DIR:-$HOME/.local/share/mise}/shims"; shopt -s nullglob; shims=("$shim_dir"/*); if ((${#shims[@]} == 0)); then echo "error: the mise shim directory is empty: $shim_dir" >&2; exit 1; fi; for shim in "${shims[@]}"; do if [[ ! -e "$shim" ]]; then echo "error: the mise shim is dangling: $shim" >&2; exit 1; fi; link="/usr/local/bin/$(basename "$shim")"; ln -sfn "$shim" "$link"; if [[ ! -x "$link" ]]; then echo "error: the mise shim does not run: $link" >&2; exit 1; fi; done'

# Flush the guest page cache. The client publishes the cache disk after
# init, and an abrupt stop discards data that is not on the disk.
run_step "disk sync" 'sync'

echo "init complete"
echo "smolvm-init-mode=${init_mode}"
