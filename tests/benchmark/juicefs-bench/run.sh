#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export BOWL_VOLUME_BLOCK_DIRECT_IO="${JFS_BLOCK_DIRECT_IO:-false}"
source "${SCRIPT_DIR}/../common/lib.sh"

JFS_BIN="${JFS_BIN:-/usr/local/bin/juicefs}"
JFS_BLOCK_SIZE="${JFS_BLOCK_SIZE:-1M}"
JFS_BIG_SIZE="${JFS_BIG_SIZE:-1G}"
JFS_SMALL_SIZE="${JFS_SMALL_SIZE:-128K}"
JFS_SMALL_COUNT="${JFS_SMALL_COUNT:-1000}"
JFS_SKIP_DROP_CACHES="${JFS_SKIP_DROP_CACHES:-true}"
JFS_THREADS_LIST="${JFS_THREADS_LIST:-1 ${BENCH_SB_VCPU}}"

RAW_WORK="${BENCH_RAW_DIR}/juicefs-bench"
SB_WORK="/bench/work/juicefs-bench"
RUN_TS="$(date +%s)"
SB_ID="sb-bench-jfs-${RUN_TS}"
SB_BRANCH="bench-jfs-${RUN_TS}"
SB_CREATED=0

TMP_OUT="$(mktemp -d)"
mkdir -p "${TMP_OUT}/raw" "${TMP_OUT}/sandbox"

cleanup() {
  set +e
  if [[ "${SB_CREATED}" -eq 1 ]]; then
    sb_cleanup "${SB_ID}" "${BENCH_BASE_VOL_ID}" "${SB_BRANCH}"
  fi
  rm -rf "${RAW_WORK}" "${TMP_OUT}"
  sync
}
trap cleanup EXIT INT TERM

ensure_bowld_running
load_volumes_env
mkdir -p "${BENCH_RESULTS_DIR}"

echo "[juicefs-bench] === Phase 1/2: Raw Disk (${RAW_WORK}, CPUs ${BENCH_RAW_CPUS}, SKIP_DROP_CACHES=${JFS_SKIP_DROP_CACHES}) ==="
for p in ${JFS_THREADS_LIST}; do
  rm -rf "${RAW_WORK}" && mkdir -p "${RAW_WORK}"
  drop_caches_raw
  echo "[juicefs-bench][raw] Running -p ${p}..."
  SKIP_DROP_CACHES="${JFS_SKIP_DROP_CACHES}" \
    taskset -c "${BENCH_RAW_CPUS}" "${JFS_BIN}" bench "${RAW_WORK}" \
    -p "${p}" \
    --block-size "${JFS_BLOCK_SIZE}" \
    --big-file-size "${JFS_BIG_SIZE}" \
    --small-file-size "${JFS_SMALL_SIZE}" \
    --small-file-count "${JFS_SMALL_COUNT}" \
    > "${TMP_OUT}/raw/p${p}.txt" 2>&1
  rm -rf "${RAW_WORK}"
  sync
done

echo "[juicefs-bench] === Phase 2/2: Bowl Sandbox (${SB_ID}, ${BENCH_SB_VCPU}C/${BENCH_SB_MEM_MIB}MiB, block_direct_io=${BOWL_VOLUME_BLOCK_DIRECT_IO}, SKIP_DROP_CACHES=${JFS_SKIP_DROP_CACHES}) ==="
sb_create_from_base "${SB_ID}" "${SB_BRANCH}" "${BENCH_SB_VCPU}" "${BENCH_SB_MEM_MIB}"
SB_CREATED=1

for p in ${JFS_THREADS_LIST}; do
  drop_caches_sandbox "${SB_ID}"
  echo "[juicefs-bench][sandbox] Running -p ${p}..."
  sb_exec "${SB_ID}" "
    set -eu
    rm -rf '${SB_WORK}' && mkdir -p '${SB_WORK}'
    SKIP_DROP_CACHES='${JFS_SKIP_DROP_CACHES}' '${JFS_BIN}' bench '${SB_WORK}' \
      -p '${p}' \
      --block-size '${JFS_BLOCK_SIZE}' \
      --big-file-size '${JFS_BIG_SIZE}' \
      --small-file-size '${JFS_SMALL_SIZE}' \
      --small-file-count '${JFS_SMALL_COUNT}' \
      > '/tmp/jfs-p${p}.txt' 2>&1
    rm -rf '${SB_WORK}'
    sync
    cat '/tmp/jfs-p${p}.txt'
    rm -f '/tmp/jfs-p${p}.txt'
  " > "${TMP_OUT}/sandbox/p${p}.txt"
done

python3 "${SCRIPT_DIR}/parse_jfs.py" \
  --raw-dir "${TMP_OUT}/raw" \
  --sandbox-dir "${TMP_OUT}/sandbox" \
  --threads "${JFS_THREADS_LIST}" \
  --small-file-count "${JFS_SMALL_COUNT}" \
  --out-json "${BENCH_RESULTS_DIR}/juicefs-bench.json" \
  --out-md "${BENCH_RESULTS_DIR}/juicefs-bench.md"

echo "[juicefs-bench] Done -> ${BENCH_RESULTS_DIR}/juicefs-bench.{json,md}"
