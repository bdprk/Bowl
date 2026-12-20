#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../common/lib.sh"

MDTEST_BIN="${MDTEST_BIN:-/usr/local/bin/mdtest}"
MDTEST_ITERS="${MDTEST_ITERS:-3}"
MDTEST_NP_MAX="${MDTEST_NP_MAX:-${BENCH_SB_VCPU}}"
MPI_COMMON_FLAGS=(
  --allow-run-as-root
  --oversubscribe
  --mca btl self,vader,tcp
  --mca oob_tcp_if_include lo
  --mca btl_tcp_if_include lo
)

RAW_WORK="${BENCH_RAW_DIR}/mdtest"
SB_WORK="/bench/work/mdtest"
RUN_TS="$(date +%s)"
SB_ID="sb-bench-mdtest-${RUN_TS}"
SB_BRANCH="bench-mdtest-${RUN_TS}"
SB_CREATED=0

LOG_DIR="${BENCH_RESULTS_DIR}/raw/mdtest"
mkdir -p "${LOG_DIR}/raw" "${LOG_DIR}/sandbox"

cleanup() {
  set +e
  if [[ "${SB_CREATED}" -eq 1 ]]; then
    sb_cleanup "${SB_ID}" "${BENCH_BASE_VOL_ID}" "${SB_BRANCH}"
  fi
  rm -rf "${RAW_WORK}"
  sync
}
trap cleanup EXIT INT TERM

ensure_bowld_running
load_volumes_env
mkdir -p "${BENCH_RESULTS_DIR}"

run_case_raw() {
  local case_id="$1"
  local np="$2"
  shift 2
  local dir="${RAW_WORK}/${case_id}"
  rm -rf "${dir}" && mkdir -p "${dir}"
  drop_caches_raw
  echo "[mdtest][raw] Running ${case_id} (np=${np})..."
  taskset -c "${BENCH_RAW_CPUS}" mpirun "${MPI_COMMON_FLAGS[@]}" -np "${np}" \
    "${MDTEST_BIN}" -d "${dir}" -i "${MDTEST_ITERS}" "$@" \
    > "${LOG_DIR}/raw/${case_id}.txt" 2>&1
  rm -rf "${dir}"
  sync
}

run_case_sandbox() {
  local case_id="$1"
  local np="$2"
  shift 2
  local dir="${SB_WORK}/${case_id}"
  local extra_args=""
  local arg
  for arg in "$@"; do
    extra_args+=" $(printf '%q' "${arg}")"
  done
  drop_caches_sandbox "${SB_ID}"
  echo "[mdtest][sandbox] Running ${case_id} (np=${np})..."
  sb_exec "${SB_ID}" "
    set -eu
    ip link set lo up 2>/dev/null || true
    mountpoint -q /dev/shm || mount -t tmpfs -o size=512M tmpfs /dev/shm
    rm -rf '${dir}' && mkdir -p '${dir}'
    mpirun --allow-run-as-root --oversubscribe \
      --mca btl self,vader,tcp \
      --mca oob_tcp_if_include lo \
      --mca btl_tcp_if_include lo \
      -np '${np}' '${MDTEST_BIN}' -d '${dir}' -i '${MDTEST_ITERS}'${extra_args} \
      > '/tmp/mdtest-${case_id}.txt' 2>&1
    rm -rf '${dir}'
    sync
    cat '/tmp/mdtest-${case_id}.txt'
    rm -f '/tmp/mdtest-${case_id}.txt'
  " > "${LOG_DIR}/sandbox/${case_id}.txt"
}

run_all_cases() {
  local fn="$1"
  # 1. Single-process flat metadata ceiling (40k peak inodes)
  "${fn}" flat_serial_np1 1 -n 20000 -u
  # 2. Parallel flat per-rank dir metadata throughput (160k peak inodes at np=8)
  "${fn}" flat_parallel_np8 "${MDTEST_NP_MAX}" -n 10000 -u
  # 3. Parallel shared-directory lock/HTree contention (64k peak inodes at np=8)
  "${fn}" flat_shared_np8 "${MDTEST_NP_MAX}" -n 4000
  # 4. Hierarchical tree (depth=3, branch=4 => 85 dirs/rank x 50 items => ~68k peak inodes)
  "${fn}" tree_parallel_np8 "${MDTEST_NP_MAX}" -z 3 -b 4 -I 50 -u
  # 5. Small-file 4 KiB write+fsync/stat/read/remove (32k files = 128 MiB at np=8)
  "${fn}" small_4k_sync_np8 "${MDTEST_NP_MAX}" -F -n 4000 -w 4096 -e 4096 -y -u
}

echo "[mdtest] === Phase 1/2: Raw Disk (${RAW_WORK}, CPUs ${BENCH_RAW_CPUS}) ==="
mkdir -p "${RAW_WORK}"
run_all_cases run_case_raw

echo "[mdtest] === Phase 2/2: Bowl Sandbox (${SB_ID}, ${BENCH_SB_VCPU}C/${BENCH_SB_MEM_MIB}MiB) ==="
sb_create_from_base "${SB_ID}" "${SB_BRANCH}" "${BENCH_SB_VCPU}" "${BENCH_SB_MEM_MIB}"
SB_CREATED=1
run_all_cases run_case_sandbox

python3 "${SCRIPT_DIR}/parse_mdtest.py" \
  --raw-dir "${LOG_DIR}/raw" \
  --sandbox-dir "${LOG_DIR}/sandbox" \
  --out-json "${BENCH_RESULTS_DIR}/mdtest.json" \
  --out-md "${BENCH_RESULTS_DIR}/mdtest.md"

echo "[mdtest] Done -> ${BENCH_RESULTS_DIR}/mdtest.{json,md}"
