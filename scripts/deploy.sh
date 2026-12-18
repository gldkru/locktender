#!/usr/bin/env bash
# Background upgrade of a `locktender daemon` host from this checkout.
#
# Syncs the sources, then builds, validates and atomically installs the binaries in a
# transient systemd user unit on the host (survives a dropped SSH session). Nothing here
# stops the daemon: it notices the new binary, stops starting new slot runs, and restarts
# itself once idle (see `crates/locktender-cli/src/upgrade.rs`).
#
#   LOCKTENDER_HOST=ci-host scripts/deploy.sh           # start the upgrade and return
#   LOCKTENDER_HOST=ci-host scripts/deploy.sh --wait    # stream the build and wait for the install
#
# Env: LOCKTENDER_HOST (required, an ssh host), LOCKTENDER_SRC / LOCKTENDER_BIN_DIR /
#      LOCKTENDER_CONFIG (relative to the remote $HOME), LOCKTENDER_BUILD_JOBS (3).
# The host needs a Rust toolchain, rsync, and a `systemd --user` session (loginctl enable-linger).
set -euo pipefail

host=${LOCKTENDER_HOST:?set LOCKTENDER_HOST to the ssh host running the daemon}
src=${LOCKTENDER_SRC:-locktender-src}
bin_dir=${LOCKTENDER_BIN_DIR:-.local/bin}
config=${LOCKTENDER_CONFIG:-.config/locktender/locktender.toml}
jobs=${LOCKTENDER_BUILD_JOBS:-3}
wait_flags=()
[[ ${1:-} == --wait ]] && wait_flags=(--wait --pipe)

cd "$(git rev-parse --show-toplevel)"
commit=$(git rev-parse --short HEAD)
git diff --quiet HEAD || commit="$commit-dirty"

# Never rewrite the sources under a build that is still running.
if ssh -n "$host" systemctl --user is-active --quiet locktender-upgrade; then
  echo "an upgrade is already running on $host: ssh $host journalctl --user -u locktender-upgrade -f" >&2
  exit 1
fi
rsync -a --delete --exclude target --exclude .git --exclude node_modules ./ "$host:$src/"
ssh -n "$host" systemd-run --user --collect --unit=locktender-upgrade \
  -p Nice=15 -p CPUWeight=20 -p IOWeight=20 ${wait_flags[@]+"${wait_flags[@]}"} \
  /bin/bash -lc "'bash \$HOME/$src/scripts/upgrade-host.sh $commit \$HOME/$src \$HOME/$bin_dir \$HOME/$config $jobs'"

if [[ ${#wait_flags[@]} -eq 0 ]]; then
  echo "upgrade to $commit started on $host"
  echo "  build:  ssh $host journalctl --user -u locktender-upgrade -f"
  echo "  daemon: ssh $host journalctl --user -u locktender -g 'upgrade|restarting|daemon online'"
fi
