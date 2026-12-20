#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export BOWL_VOLUME_BLOCK_DIRECT_IO="${BOWL_VOLUME_BLOCK_DIRECT_IO:-true}"
source "${SCRIPT_DIR}/../common/lib.sh"

FIO_BIN="${FIO_BIN:-/usr/local/bin/fio}"
FIO_RUNTIME="${FIO_RUNTIME:-25}"
FIO_RAMP_TIME="${FIO_RAMP_TIME:-5}"
FIO_JOBS="${FIO_JOBS:-${BENCH_SB_VCPU}}"
FIO_PAR_SIZE="${FIO_PAR_SIZE:-4G}"
FIO_BUF_SIZE="${FIO_BUF_SIZE:-4G}"
FIO_QD1_READ_SIZE="${FIO_QD1_READ_SIZE:-8G}"
FIO_QD1_WRITE_SIZE="${FIO_QD1_WRITE_SIZE:-1G}"
FIO_QD1_SYNC_SIZE="${FIO_QD1_SYNC_SIZE:-1G}"
FIO_COMMITTED_SIZE="${FIO_COMMITTED_SIZE:-1G}"
FIO_COMMITTED_RUNTIME="${FIO_COMMITTED_RUNTIME:-15}"
FIO_COMMITTED_RAMP="${FIO_COMMITTED_RAMP:-3}"

TIME_BASED_ARGS=(
  --time_based=1
  --runtime="${FIO_RUNTIME}"
  --ramp_time="${FIO_RAMP_TIME}"
  --norandommap=1
)
COMMITTED_RAND_ARGS=(
  --time_based=1
  --runtime="${FIO_COMMITTED_RUNTIME}"
  --ramp_time="${FIO_COMMITTED_RAMP}"
  --norandommap=0
)

RAW_WORK="${BENCH_RAW_DIR}/fio"
SB_WORK="/bench/work/fio"
RUN_TS="$(date +%s)"
SB_ID="sb-bench-fio-${RUN_TS}"
SB_BRANCH="bench-fio-${RUN_TS}"
SB_CREATED=0
SB_COMMITTED_ID="sb-bench-fio-committed-${RUN_TS}"
SB_COMMITTED_BRANCH="bench-fio-committed-${RUN_TS}"
SB_COMMITTED_CREATED=0

TMP_OUT="$(mktemp -d)"
mkdir -p "${TMP_OUT}/raw" "${TMP_OUT}/sandbox"

cleanup() {
  set +e
  if [[ "${SB_COMMITTED_CREATED}" -eq 1 ]]; then
    sb_cleanup "${SB_COMMITTED_ID}" "${BENCH_BASE_VOL_ID}" "${SB_COMMITTED_BRANCH}"
  fi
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

probe_io_uring_raw() {
  mkdir -p "${RAW_WORK}"
  local probe_file="${RAW_WORK}/.fio-uring-probe"
  rm -f "${probe_file}"
  if taskset -c "${BENCH_RAW_CPUS}" "${FIO_BIN}" \
    --name=probe --filename="${probe_file}" --size=4k --rw=read --direct=1 \
    --ioengine=io_uring --output-format=json >/dev/null 2>&1; then
    rm -f "${probe_file}"
    return 0
  fi
  rm -f "${probe_file}"
  return 1
}

probe_io_uring_sandbox() {
  sb_exec "${SB_ID}" "
    mkdir -p '${SB_WORK}'
    probe_file='${SB_WORK}/.fio-uring-probe'
    rm -f \"\${probe_file}\"
    if '${FIO_BIN}' --name=probe --filename=\"\${probe_file}\" --size=4k --rw=read --direct=1 \
      --ioengine=io_uring --output-format=json >/dev/null 2>&1; then
      rm -f \"\${probe_file}\"
      exit 0
    fi
    rm -f \"\${probe_file}\"
    exit 1
  " >/dev/null 2>&1
}

write_skip_json() {
  local out_file="$1"
  local reason="$2"
  printf '{"skipped": true, "reason": "%s"}\n' "${reason}" > "${out_file}"
}

run_fio_raw() {
  local job="$1"
  shift
  local out_file="${TMP_OUT}/raw/${job}.json"
  echo "[fio][raw] Running ${job}..."
  taskset -c "${BENCH_RAW_CPUS}" "${FIO_BIN}" \
    --name="${job}" \
    --directory="${RAW_WORK}" \
    --group_reporting=1 \
    --randrepeat=0 \
    --lat_percentiles=1 \
    --output-format=json \
    --output="${out_file}" \
    "$@" >/dev/null
}

run_fio_sandbox_on() {
  local sb_id="$1"
  local job="$2"
  shift 2
  local out_file="${TMP_OUT}/sandbox/${job}.json"
  local extra_args=""
  local arg
  for arg in "$@"; do
    extra_args+=" $(printf '%q' "${arg}")"
  done
  echo "[fio][sandbox] Running ${job}..."
  sb_exec "${sb_id}" "
    set -eu
    test -d '${SB_WORK}' || mkdir -p '${SB_WORK}'
    rm -f '/tmp/fio-${job}.json'
    '${FIO_BIN}' \
      --name='${job}' \
      --directory='${SB_WORK}' \
      --group_reporting=1 \
      --randrepeat=0 \
      --lat_percentiles=1 \
      --output-format=json \
      --output='/tmp/fio-${job}.json'${extra_args} >/dev/null
    cat '/tmp/fio-${job}.json'
    rm -f '/tmp/fio-${job}.json'
  " > "${out_file}"
}

run_fio_sandbox() {
  run_fio_sandbox_on "${SB_ID}" "$@"
}

drop_caches_sandbox_cur() {
  drop_caches_sandbox "${SB_ID}"
}

run_suite_on_target() {
  local target="$1" # raw | sandbox
  local run_fn drop_fn uring_ok=0

  if [[ "${target}" == "raw" ]]; then
    run_fn="run_fio_raw"
    drop_fn="drop_caches_raw"
    clean_fn() { rm -rf "${RAW_WORK}" && mkdir -p "${RAW_WORK}" && sync; }
    prep_qd1_fn() {
      local fname="$1"
      local fsize="$2"
      taskset -c "${BENCH_RAW_CPUS}" "${FIO_BIN}" \
        --name=prep_qd1 --directory="${RAW_WORK}" --filename_format="${fname}" \
        --rw=write --bs=1M --size="${fsize}" --direct=1 \
        --ioengine=libaio --iodepth=32 --end_fsync=1 >/dev/null
    }
    prep_committed_fn() {
      taskset -c "${BENCH_RAW_CPUS}" "${FIO_BIN}" \
        --name=prep_committed --directory="${RAW_WORK}" --filename_format='fio-committed.$jobnum' \
        --rw=write --bs=1M --size="${FIO_COMMITTED_SIZE}" --direct=1 \
        --ioengine=libaio --iodepth=32 --numjobs="${FIO_JOBS}" --end_fsync=1 >/dev/null
    }
    if probe_io_uring_raw; then uring_ok=1; fi
  else
    run_fn="run_fio_sandbox"
    drop_fn="drop_caches_sandbox_cur"
    clean_fn() { sb_exec "${SB_ID}" "rm -rf '${SB_WORK}' && mkdir -p '${SB_WORK}' && sync"; }
    prep_qd1_fn() {
      local fname="$1"
      local fsize="$2"
      sb_exec "${SB_ID}" "
        '${FIO_BIN}' --name=prep_qd1 --directory='${SB_WORK}' --filename_format='${fname}' \
          --rw=write --bs=1M --size='${fsize}' --direct=1 \
          --ioengine=libaio --iodepth=32 --end_fsync=1 >/dev/null
      "
    }
    prep_committed_fn() {
      sb_exec "${SB_ID}" "
        '${FIO_BIN}' --name=prep_committed --directory='${SB_WORK}' --filename_format='fio-committed.\$jobnum' \
          --rw=write --bs=1M --size='${FIO_COMMITTED_SIZE}' --direct=1 \
          --ioengine=libaio --iodepth=32 --numjobs='${FIO_JOBS}' --end_fsync=1 >/dev/null
      "
    }
    if probe_io_uring_sandbox; then uring_ok=1; fi
  fi

  # --- Group A: 32 GiB (8 x 4G) O_DIRECT single-pass seq throughput & time-based peak random IOPS ---
  clean_fn
  "${drop_fn}"
  "${run_fn}" seq_write_1m \
    --filename_format='fio-32g.$jobnum' --rw=write --bs=1M --direct=1 \
    --ioengine=libaio --iodepth=32 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}" --end_fsync=1

  "${drop_fn}"
  "${run_fn}" seq_read_1m \
    --filename_format='fio-32g.$jobnum' --rw=read --bs=1M --direct=1 \
    --ioengine=libaio --iodepth=32 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}"

  "${drop_fn}"
  "${run_fn}" seq_write_128k \
    --filename_format='fio-32g.$jobnum' --rw=write --bs=128k --direct=1 \
    --ioengine=libaio --iodepth=32 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}" --end_fsync=1

  "${drop_fn}"
  "${run_fn}" seq_read_128k \
    --filename_format='fio-32g.$jobnum' --rw=read --bs=128k --direct=1 \
    --ioengine=libaio --iodepth=32 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}"

  "${drop_fn}"
  "${run_fn}" rand_write_4k_peak \
    "${TIME_BASED_ARGS[@]}" \
    --filename_format='fio-32g.$jobnum' --rw=randwrite --bs=4k --direct=1 \
    --ioengine=libaio --iodepth=64 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}" --end_fsync=1

  "${drop_fn}"
  "${run_fn}" rand_read_4k_peak \
    "${TIME_BASED_ARGS[@]}" \
    --filename_format='fio-32g.$jobnum' --rw=randread --bs=4k --direct=1 \
    --ioengine=libaio --iodepth=64 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}"

  "${drop_fn}"
  "${run_fn}" rand_rw_4k_70_30 \
    "${TIME_BASED_ARGS[@]}" \
    --filename_format='fio-32g.$jobnum' --rw=randrw --rwmixread=70 --bs=4k --direct=1 \
    --ioengine=libaio --iodepth=64 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}" --end_fsync=1

  if [[ "${uring_ok}" -eq 1 ]]; then
    "${drop_fn}"
    "${run_fn}" rand_read_4k_peak_uring \
      "${TIME_BASED_ARGS[@]}" \
      --filename_format='fio-32g.$jobnum' --rw=randread --bs=4k --direct=1 \
      --ioengine=io_uring --iodepth=64 --numjobs="${FIO_JOBS}" --size="${FIO_PAR_SIZE}"
  else
    write_skip_json "${TMP_OUT}/${target}/rand_read_4k_peak_uring.json" "io_uring unavailable in ${target} kernel"
  fi

  # --- Group B: QD1 Single-Stream Latency (O_DIRECT on pre-written files) ---
  clean_fn
  echo "[fio][${target}] Pre-creating ${FIO_QD1_READ_SIZE} file for QD1 read latency..."
  prep_qd1_fn 'fio-qd1.dat' "${FIO_QD1_READ_SIZE}"
  "${drop_fn}"
  "${run_fn}" rand_read_4k_lat \
    "${TIME_BASED_ARGS[@]}" \
    --filename_format='fio-qd1.dat' --rw=randread --bs=4k --direct=1 \
    --ioengine=libaio --iodepth=1 --numjobs=1 --size="${FIO_QD1_READ_SIZE}"

  if [[ "${uring_ok}" -eq 1 ]]; then
    "${drop_fn}"
    "${run_fn}" rand_read_4k_lat_uring \
      "${TIME_BASED_ARGS[@]}" \
      --filename_format='fio-qd1.dat' --rw=randread --bs=4k --direct=1 \
      --ioengine=io_uring --iodepth=1 --numjobs=1 --size="${FIO_QD1_READ_SIZE}"
  else
    write_skip_json "${TMP_OUT}/${target}/rand_read_4k_lat_uring.json" "io_uring unavailable in ${target} kernel"
  fi

  clean_fn
  echo "[fio][${target}] Pre-creating ${FIO_QD1_WRITE_SIZE} file for QD1 write latency..."
  prep_qd1_fn 'fio-qd1-w.dat' "${FIO_QD1_WRITE_SIZE}"
  "${drop_fn}"
  "${run_fn}" rand_write_4k_lat \
    "${TIME_BASED_ARGS[@]}" \
    --filename_format='fio-qd1-w.dat' --rw=randwrite --bs=4k --direct=1 --overwrite=1 \
    --ioengine=libaio --iodepth=1 --numjobs=1 --size="${FIO_QD1_WRITE_SIZE}" --end_fsync=1

  clean_fn
  echo "[fio][${target}] Pre-creating ${FIO_QD1_SYNC_SIZE} file for QD1 durable fdatasync latency..."
  prep_qd1_fn 'fio-qd1-sync.dat' "${FIO_QD1_SYNC_SIZE}"
  "${drop_fn}"
  "${run_fn}" rand_write_4k_fdatasync_lat \
    "${TIME_BASED_ARGS[@]}" \
    --filename_format='fio-qd1-sync.dat' --rw=randwrite --bs=4k --direct=1 --overwrite=1 \
    --ioengine=libaio --iodepth=1 --numjobs=1 --size="${FIO_QD1_SYNC_SIZE}" --fdatasync=1

  # --- Group C: 32 GiB (8 x 4G) Buffered VFS I/O (single-pass) ---
  clean_fn
  "${drop_fn}"
  "${run_fn}" seq_write_1m_buf \
    --filename_format='fio-buf.$jobnum' --rw=write --bs=1M --direct=0 \
    --ioengine=psync --iodepth=1 --numjobs="${FIO_JOBS}" --size="${FIO_BUF_SIZE}" --end_fsync=1

  "${drop_fn}"
  "${run_fn}" seq_read_1m_buf \
    --filename_format='fio-buf.$jobnum' --rw=read --bs=1M --direct=0 \
    --ioengine=psync --iodepth=1 --numjobs="${FIO_JOBS}" --size="${FIO_BUF_SIZE}"

  # --- Group D: Committed Layer Cold Read (8 x 1G = 8 GiB, SharedImage -> objectstore) ---
  clean_fn
  echo "[fio][${target}] Preparing ${FIO_JOBS}x${FIO_COMMITTED_SIZE} files for committed-layer cold reads..."
  prep_committed_fn
  if [[ "${target}" == "raw" ]]; then
    drop_caches_raw
    run_fio_raw committed_seq_read_1m \
      --filename_format='fio-committed.$jobnum' --rw=read --readonly --bs=1M --direct=1 \
      --ioengine=libaio --iodepth=32 --numjobs="${FIO_JOBS}" --size="${FIO_COMMITTED_SIZE}"

    drop_caches_raw
    run_fio_raw committed_rand_read_4k_peak \
      "${COMMITTED_RAND_ARGS[@]}" \
      --filename_format='fio-committed.$jobnum' --rw=randread --readonly --bs=4k --direct=1 \
      --ioengine=libaio --iodepth=64 --numjobs="${FIO_JOBS}" --size="${FIO_COMMITTED_SIZE}"

    clean_fn
  else
    echo "[fio][sandbox] Committing ${SB_ID} and waiting for layer cache..."
    bowl_cmd sandbox commit "${SB_ID}" -m "bench committed layer cold read" --wait >/dev/null
    bowl_cmd sandbox rm "${SB_ID}" >/dev/null

    bowl_cmd volume branch create "${BENCH_BASE_VOL_ID}" "${SB_COMMITTED_BRANCH}" "${SB_BRANCH}" >/dev/null
    bowl_cmd sandbox create \
      --id "${SB_COMMITTED_ID}" \
      --volume "${BENCH_BASE_VOL_ID}" \
      --branch "${SB_COMMITTED_BRANCH}" \
      --ro \
      --vcpu "${BENCH_SB_VCPU}" \
      --mem "${BENCH_SB_MEM_MIB}" >/dev/null
    SB_COMMITTED_CREATED=1

    drop_caches_sandbox "${SB_COMMITTED_ID}"
    run_fio_sandbox_on "${SB_COMMITTED_ID}" committed_seq_read_1m \
      --filename_format='fio-committed.$jobnum' --rw=read --readonly --bs=1M --direct=1 \
      --ioengine=libaio --iodepth=32 --numjobs="${FIO_JOBS}" --size="${FIO_COMMITTED_SIZE}"

    drop_caches_sandbox "${SB_COMMITTED_ID}"
    run_fio_sandbox_on "${SB_COMMITTED_ID}" committed_rand_read_4k_peak \
      "${COMMITTED_RAND_ARGS[@]}" \
      --filename_format='fio-committed.$jobnum' --rw=randread --readonly --bs=4k --direct=1 \
      --ioengine=libaio --iodepth=64 --numjobs="${FIO_JOBS}" --size="${FIO_COMMITTED_SIZE}"
  fi
}

echo "[fio] === Phase 1/2: Raw Disk (${RAW_WORK}, CPUs ${BENCH_RAW_CPUS}) ==="
run_suite_on_target raw

echo "[fio] === Phase 2/2: Bowl Sandbox (${SB_ID}, ${BENCH_SB_VCPU}C/${BENCH_SB_MEM_MIB}MiB, block_direct_io=${BOWL_VOLUME_BLOCK_DIRECT_IO}) ==="
sb_create_from_base "${SB_ID}" "${SB_BRANCH}" "${BENCH_SB_VCPU}" "${BENCH_SB_MEM_MIB}"
SB_CREATED=1
run_suite_on_target sandbox

python3 "${SCRIPT_DIR}/parse_fio.py" \
  --raw-dir "${TMP_OUT}/raw" \
  --sandbox-dir "${TMP_OUT}/sandbox" \
  --out-json "${BENCH_RESULTS_DIR}/fio.json" \
  --out-md "${BENCH_RESULTS_DIR}/fio.md"

echo "[fio] Done -> ${BENCH_RESULTS_DIR}/fio.{json,md}"
