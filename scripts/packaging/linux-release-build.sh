#!/usr/bin/env bash
# Linux release builds run directly on disposable GitHub-hosted VMs.
set -euo pipefail

cgroup="/sys/fs/cgroup$(awk -F: '$1 == "0" {print $3}' /proc/self/cgroup)"

resources() {
  df -h "$GITHUB_WORKSPACE" "$RUNNER_TEMP" /mnt
  free -m
  swapon --show
  for metric in memory.current memory.peak memory.max memory.swap.current memory.swap.peak memory.swap.max memory.events; do
    if [[ -r "$cgroup/$metric" ]]; then
      echo "$metric: $(cat "$cgroup/$metric")"
    fi
  done
}

finish() {
  status=$?
  trap - EXIT
  set +e
  if [[ -n "${monitor_pid:-}" ]]; then
    kill "$monitor_pid" 2>/dev/null
    wait "$monitor_pid" 2>/dev/null
  fi
  echo "Linux release build exit status: $status"
  resources
  exit "$status"
}
trap finish EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

# Add to the runner's existing swap. mktemp creates a root-only file.
swap_file="$(sudo mktemp /mnt/pioneer-release-swap.XXXXXXXX)"
sudo dd if=/dev/zero of="$swap_file" bs=1M count=8192 status=none
sudo mkswap "$swap_file"
sudo swapon "$swap_file"
resources

# Check just the new file, allowing one page for the swap header.
required_kib=$((8 * 1024 * 1024 - $(getconf PAGESIZE) / 1024))
awk -v path="$swap_file" -v required="$required_kib" '
  $1 == path && $3 >= required { found = 1 }
  END { exit !found }
' /proc/swaps || { echo "::error::8 GiB release swap is unavailable"; exit 1; }
if [[ -r "$cgroup/memory.swap.max" ]]; then
  limit=$(cat "$cgroup/memory.swap.max")
  if [[ "$limit" != max ]] && (( limit < required_kib * 1024 )); then
    echo "::error::Release swap limit is too low ($limit bytes)"
    exit 1
  fi
fi

# Keep evidence of memory pressure even if the runner disappears before EXIT.
vmstat -w -t 60 &
monitor_pid=$!
/usr/bin/time -v "$@"
