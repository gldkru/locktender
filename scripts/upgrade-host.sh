#!/usr/bin/env bash
# Runs on the daemon host (started by `deploy.sh`): build, validate, install atomically.
# The binaries are replaced by rename, so the running daemon keeps its inode until it
# restarts itself on the new one.
set -euo pipefail

commit=$1 src=$2 bin_dir=$3 config=$4 jobs=$5

cd "$src"
LOCKTENDER_BUILD_COMMIT=$commit CARGO_BUILD_JOBS=$jobs cargo build --release -p locktender-cli --bins

install -m 0755 target/release/locktender "$bin_dir/.locktender.new"
"$bin_dir/.locktender.new" check-config --config "$config" >/dev/null
# The rename is what the running daemon detects: it drains and restarts itself on this binary.
mv -f "$bin_dir/.locktender.new" "$bin_dir/locktender"
echo "$commit" > "$src/DEPLOYED_COMMIT"
echo "installed $("$bin_dir/locktender" --version); daemon restarts itself once idle"
