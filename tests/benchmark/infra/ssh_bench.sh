#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"

BENCH_HOST="${BENCH_HOST:-vm3}"
REMOTE_REPO_DIR="${REMOTE_REPO_DIR:-/root/bowl}"
REMOTE_RESULTS_DIR="${REMOTE_RESULTS_DIR:-/mnt/bench-data/results}"
BENCH_PROXY_PORT="${BENCH_PROXY_PORT:-}"
BENCH_REMOTE_PROXY_PORT="${BENCH_REMOTE_PROXY_PORT:-17890}"

log() {
  echo "[ssh_bench:${BENCH_HOST}] $*" >&2
}

die() {
  echo "ERROR: $*" >&2
  exit 1
}

cmd_sync() {
  local git_sha
  git_sha="$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo "unknown")"

  log "Syncing ${REPO_ROOT} -> ${BENCH_HOST}:${REMOTE_REPO_DIR} (commit=${git_sha})..."
  ssh "${BENCH_HOST}" "mkdir -p '${REMOTE_REPO_DIR}'"
  rsync -avz --delete \
    --exclude '.git/' \
    --exclude 'bin/' \
    --exclude 'docs/node_modules/' \
    --exclude 'docs/build/' \
    --exclude 'docs/.docusaurus/' \
    --exclude '.idea/' \
    --exclude '.worktrees/' \
    --exclude '__pycache__/' \
    --exclude 'tests/benchmark/runs/' \
    --exclude 'tests/benchmark/infra/.run_state.json' \
    --exclude 'tests/benchmark/infra/*.pem' \
    "${REPO_ROOT}/" "${BENCH_HOST}:${REMOTE_REPO_DIR}/"

  ssh "${BENCH_HOST}" "printf '%s\n' '${git_sha}' > '${REMOTE_REPO_DIR}/.bench_git_sha'"
  log "Sync complete."
}

cmd_run_remote() {
  [[ $# -ge 1 ]] || die "Usage: $0 run-remote \"<command>\""
  local remote_cmd="$*"
  local ssh_args=()
  local env_prefix=""

  if [[ -n "${BENCH_PROXY_PORT}" ]]; then
    ssh_args+=(
      -o ControlMaster=no
      -o ControlPath=none
      -o ExitOnForwardFailure=yes
      -R "127.0.0.1:${BENCH_REMOTE_PROXY_PORT}:127.0.0.1:${BENCH_PROXY_PORT}"
    )
    local proxy_url="http://127.0.0.1:${BENCH_REMOTE_PROXY_PORT}"
    env_prefix="export HTTP_PROXY='${proxy_url}' HTTPS_PROXY='${proxy_url}' http_proxy='${proxy_url}' https_proxy='${proxy_url}' NO_PROXY='127.0.0.1,localhost,::1' no_proxy='127.0.0.1,localhost,::1'; "
    log "Forwarding local proxy 127.0.0.1:${BENCH_PROXY_PORT} -> remote 127.0.0.1:${BENCH_REMOTE_PROXY_PORT}"
  fi

  ssh ${ssh_args[@]+"${ssh_args[@]}"} "${BENCH_HOST}" "${env_prefix}cd '${REMOTE_REPO_DIR}' && ${remote_cmd}"
}

cmd_pull() {
  local ts dest_dir
  ts="$(date -u '+%Y%m%d-%H%M%S')"
  dest_dir="${1:-${REPO_ROOT}/tests/benchmark/runs/${ts}-${BENCH_HOST}}"
  mkdir -p "${dest_dir}"

  log "Pulling ${BENCH_HOST}:${REMOTE_RESULTS_DIR}/ -> ${dest_dir}/ ..."
  rsync -avz "${BENCH_HOST}:${REMOTE_RESULTS_DIR}/" "${dest_dir}/"
  log "Results pulled to ${dest_dir}"
}

usage() {
  cat <<EOF
Usage: BENCH_HOST=vm3 $0 <command> [args]

Commands:
  sync                  Rsync local repo -> ${BENCH_HOST}:${REMOTE_REPO_DIR}
  run-remote "<cmd>"    Execute command over SSH inside ${REMOTE_REPO_DIR}
                        (set BENCH_PROXY_PORT=7897 to forward local HTTP proxy)
  pull [dest_dir]       Rsync ${BENCH_HOST}:${REMOTE_RESULTS_DIR}/ -> local tests/benchmark/runs/
EOF
}

case "${1:-}" in
  sync)       shift; cmd_sync "$@" ;;
  run-remote) shift; cmd_run_remote "$@" ;;
  pull)       shift; cmd_pull "$@" ;;
  -h|--help|"") usage ;;
  *) die "Unknown command: $1 (run with --help)" ;;
esac
