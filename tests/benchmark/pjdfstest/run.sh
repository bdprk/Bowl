#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../common/lib.sh"

PJDFSTEST_DIR="${PJDFSTEST_DIR:-/opt/bench/pjdfstest}"
RAW_WORK="${BENCH_RAW_DIR}/pjdfstest"
RUN_TS="$(date +%s)"
SB_ID="sb-bench-pjdfstest-${RUN_TS}"
SB_BRANCH="bench-pjdfstest-${RUN_TS}"
SB_CREATED=0

TMP_OUT="$(mktemp -d)"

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

echo "[pjdfstest] === Phase 1/2: Raw Disk (${RAW_WORK}) ==="
rm -rf "${RAW_WORK}"
mkdir -p "${RAW_WORK}"
chmod 0755 "${BENCH_DATA_DIR}" "${BENCH_RAW_DIR}" "${RAW_WORK}"
drop_caches_raw

RAW_TAP="${TMP_OUT}/raw.tap"
(
  cd "${RAW_WORK}"
  t0="$(date +%s%N)"
  rc=0
  taskset -c "${BENCH_RAW_CPUS}" prove -rv "${PJDFSTEST_DIR}/tests" > "${RAW_TAP}" 2>&1 || rc=$?
  t1="$(date +%s%N)"
  printf 'BENCH_ELAPSED_NS=%s BENCH_EXIT_CODE=%s\n' "$((t1 - t0))" "${rc}" >> "${RAW_TAP}"
)
rm -rf "${RAW_WORK}"
sync

echo "[pjdfstest] === Phase 2/2: Bowl Sandbox (${SB_ID}, ${BENCH_SB_VCPU}C/${BENCH_SB_MEM_MIB}MiB) ==="
sb_create_from_base "${SB_ID}" "${SB_BRANCH}" "${BENCH_SB_VCPU}" "${BENCH_SB_MEM_MIB}"
SB_CREATED=1
drop_caches_sandbox "${SB_ID}"

SB_TAP="${TMP_OUT}/sandbox.tap"
sb_exec "${SB_ID}" "
set -u
rm -rf /bench/work/pjdfstest /tmp/pjdfstest.tap
mkdir -p /bench/work/pjdfstest
chmod 0755 /bench /bench/work /bench/work/pjdfstest
cd /bench/work/pjdfstest
t0=\$(date +%s%N)
rc=0
prove -rv '${PJDFSTEST_DIR}/tests' > /tmp/pjdfstest.tap 2>&1 || rc=\$?
t1=\$(date +%s%N)
printf 'BENCH_ELAPSED_NS=%s BENCH_EXIT_CODE=%s\n' \"\$((t1 - t0))\" \"\${rc}\" >> /tmp/pjdfstest.tap
rm -rf /bench/work/pjdfstest
sync
cat /tmp/pjdfstest.tap
" > "${SB_TAP}"

python3 "${SCRIPT_DIR}/parse_tap.py" \
  --raw "${RAW_TAP}" \
  --sandbox "${SB_TAP}" \
  --out-json "${BENCH_RESULTS_DIR}/pjdfstest.json" \
  --out-md "${BENCH_RESULTS_DIR}/pjdfstest.md"

echo "[pjdfstest] Done -> ${BENCH_RESULTS_DIR}/pjdfstest.{json,md}"
