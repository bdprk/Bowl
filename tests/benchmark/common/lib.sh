#!/usr/bin/env bash
set -euo pipefail

BENCH_COMMON_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCH_ROOT_DIR="$(cd "${BENCH_COMMON_DIR}/.." && pwd)"
BOWL_REPO_ROOT="$(cd "${BENCH_ROOT_DIR}/../.." && pwd)"

export BENCH_DATA_DIR="${BENCH_DATA_DIR:-/mnt/bench-data}"
export BENCH_RAW_DIR="${BENCH_RAW_DIR:-${BENCH_DATA_DIR}/raw-work}"
export BOWL_DATA_DIR="${BOWL_DATA_DIR:-${BENCH_DATA_DIR}/bowl-data}"
export BENCH_RESULTS_DIR="${BENCH_RESULTS_DIR:-${BENCH_DATA_DIR}/results}"
export BENCH_VOLUMES_ENV="${BENCH_VOLUMES_ENV:-${BENCH_DATA_DIR}/volumes.env}"
export BOWL_SOCK="${BOWL_SOCK:-/tmp/bowl/bowld.sock}"
export BOWL_DATABASE_URL="${BOWL_DATABASE_URL:-postgres://postgres:postgres@127.0.0.1:5432/bowl?sslmode=disable}"

export BENCH_SB_VCPU="${BENCH_SB_VCPU:-8}"
export BENCH_SB_MEM_MIB="${BENCH_SB_MEM_MIB:-16384}"
export BENCH_RAW_CPUS="${BENCH_RAW_CPUS:-0-7}"

export BOWL_BIN="${BOWL_BIN:-${BOWL_REPO_ROOT}/bin/bowl}"
export BOWLD_BIN="${BOWLD_BIN:-${BOWL_REPO_ROOT}/bin/bowld}"
export BOWL_AGENT_BIN="${BOWL_AGENT_BIN:-${BOWL_REPO_ROOT}/bin/bowl-agent}"
export FIRECRACKER_BIN="${FIRECRACKER_BIN:-/usr/local/bin/firecracker}"
export BOWL_KERNEL_IMAGE="${BOWL_KERNEL_IMAGE:-/var/lib/bowl-bench/vmlinux}"
export BOWL_KERNEL_BOOT_ARGS="${BOWL_KERNEL_BOOT_ARGS:-console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda rw init=/usr/local/bin/bowl-init}"
export BOWLD_LOG_FILE="${BOWLD_LOG_FILE:-/tmp/bowl/bowld.log}"
export BOWLD_PID_FILE="${BOWLD_PID_FILE:-/tmp/bowl/bowld.pid}"
export BOWLD_MODE_FILE="${BOWLD_MODE_FILE:-/tmp/bowl/bowld.mode}"
export BOWL_VHOSTBLK_NUM_QUEUES="${BOWL_VHOSTBLK_NUM_QUEUES:-1}"
export BOWL_VHOSTBLK_MAX_QUEUE_SIZE="${BOWL_VHOSTBLK_MAX_QUEUE_SIZE:-256}"
export BOWL_TASK_CONCURRENCY="${BOWL_TASK_CONCURRENCY:-8}"
export BOWL_TASK_POLL_INTERVAL="${BOWL_TASK_POLL_INTERVAL:-10ms}"
export BOWL_VOLUME_MAX_BYTES="${BOWL_VOLUME_MAX_BYTES:-68719476736}"
export BOWL_VOLUME_BLOCK_DIRECT_IO="${BOWL_VOLUME_BLOCK_DIRECT_IO:-false}"
export BENCH_BOWLD_NUMA_NODE="${BENCH_BOWLD_NUMA_NODE:-0}"
export BOWL_ADMIN_ADDR="${BOWL_ADMIN_ADDR-127.0.0.1:9090}"
export BOWL_LOG_LEVEL="${BOWL_LOG_LEVEL:-info}"
export BOWL_LOG_FORMAT="${BOWL_LOG_FORMAT:-json}"

log_info() {
  printf '[%s] [INFO] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

log_err() {
  printf '[%s] [ERROR] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

bowl_cmd() {
  "${BOWL_BIN}" --config "" --socket "${BOWL_SOCK}" "$@"
}

load_volumes_env() {
  if [[ ! -f "${BENCH_VOLUMES_ENV}" ]]; then
    log_err "volumes env file not found: ${BENCH_VOLUMES_ENV} (run tests/benchmark/common/prepare_volumes.sh first)"
    return 1
  fi
  # shellcheck disable=SC1090
  source "${BENCH_VOLUMES_ENV}"
  if [[ -z "${BENCH_BASE_VOL_ID:-}" || -z "${BENCH_REPO_VOL_ID:-}" ]]; then
    log_err "BENCH_BASE_VOL_ID or BENCH_REPO_VOL_ID missing in ${BENCH_VOLUMES_ENV}"
    return 1
  fi
  export BENCH_BASE_VOL_ID BENCH_REPO_VOL_ID
}

verify_bowld_firecracker() {
  local health_json driver db_status
  health_json="$(bowl_cmd --json health 2>/dev/null)" || return 1
  driver="$(printf '%s' "${health_json}" | jq -r '.driver // empty')"
  db_status="$(printf '%s' "${health_json}" | jq -r '.database // empty')"
  if [[ "${driver}" != "firecracker" ]]; then
    log_err "bowld health reports driver='${driver}' (expected 'firecracker'): ${health_json}"
    return 1
  fi
  if [[ "${db_status}" != "ok" && "${db_status}" != "healthy" && -n "${db_status}" ]]; then
    log_info "bowld health database status: ${db_status}"
  fi
  return 0
}

normalize_bool() {
  case "${1:-}" in
    1|true|TRUE|True|yes|YES|on|ON) printf 'true\n' ;;
    *) printf 'false\n' ;;
  esac
}

detect_mpi_flags() {
  if command -v mpirun >/dev/null 2>&1 && mpirun --version 2>&1 | grep -qE 'Open MPI\) [5-9]\.'; then
    printf '%s\n' '--allow-run-as-root --oversubscribe --mca btl self,sm,tcp --mca btl_tcp_if_include lo'
  else
    printf '%s\n' '--allow-run-as-root --oversubscribe --mca btl self,vader,tcp --mca oob_tcp_if_include lo --mca btl_tcp_if_include lo'
  fi
}

ensure_bowld_running() {
  local want_direct desired_mode current_mode=""
  want_direct="$(normalize_bool "${BOWL_VOLUME_BLOCK_DIRECT_IO}")"
  desired_mode="block_direct_io=${want_direct},admin_addr=${BOWL_ADMIN_ADDR}"
  if [[ -f "${BOWLD_MODE_FILE}" ]]; then
    current_mode="$(tr -d '[:space:]' < "${BOWLD_MODE_FILE}" 2>/dev/null || true)"
  fi

  if [[ -S "${BOWL_SOCK}" ]] && verify_bowld_firecracker >/dev/null 2>&1; then
    if [[ "${current_mode}" == "${desired_mode}" ]]; then
      return 0
    fi
    log_info "restarting bowld to switch mode (${current_mode:-unknown} -> ${desired_mode})"
  fi

  if [[ ! -x "${BOWLD_BIN}" ]]; then
    log_err "bowld binary not found or not executable: ${BOWLD_BIN}"
    return 1
  fi
  if [[ ! -x "${FIRECRACKER_BIN}" ]]; then
    log_err "firecracker binary not found or not executable: ${FIRECRACKER_BIN}"
    return 1
  fi
  if [[ ! -f "${BOWL_KERNEL_IMAGE}" ]]; then
    log_err "guest kernel image not found: ${BOWL_KERNEL_IMAGE}"
    return 1
  fi
  if [[ ! -e /dev/kvm ]]; then
    log_err "/dev/kvm is missing; Firecracker sandboxes require KVM hardware virtualization"
    return 1
  fi

  mkdir -p "$(dirname "${BOWL_SOCK}")" "$(dirname "${BOWLD_LOG_FILE}")" "${BOWL_DATA_DIR}"
  stop_bowld >/dev/null 2>&1 || true

  local bowld_args=(
    --config ""
    --database-url "${BOWL_DATABASE_URL}"
    --data-dir "${BOWL_DATA_DIR}"
    --unix-socket "${BOWL_SOCK}"
    --driver firecracker
    --firecracker-bin "${FIRECRACKER_BIN}"
    --kernel-image "${BOWL_KERNEL_IMAGE}"
    --kernel-boot-args "${BOWL_KERNEL_BOOT_ARGS}"
    --disable-egress
    --volume-default-max-bytes "${BOWL_VOLUME_MAX_BYTES}"
    --vhostblk-num-queues "${BOWL_VHOSTBLK_NUM_QUEUES}"
    --vhostblk-max-queue-size "${BOWL_VHOSTBLK_MAX_QUEUE_SIZE}"
    --task-concurrency "${BOWL_TASK_CONCURRENCY}"
    --task-poll-interval "${BOWL_TASK_POLL_INTERVAL}"
    --log-level "${BOWL_LOG_LEVEL}"
    --log-format "${BOWL_LOG_FORMAT}"
  )
  if [[ "${want_direct}" == "true" ]]; then
    bowld_args+=(--volume-block-direct-io)
  fi
  if [[ -n "${BOWL_ADMIN_ADDR}" ]]; then
    bowld_args+=(--observability-admin-addr "${BOWL_ADMIN_ADDR}")
  fi

  local numa_prefix=()
  local numa_desc="unbound"
  if [[ -n "${BENCH_BOWLD_NUMA_NODE}" && "${BENCH_BOWLD_NUMA_NODE}" != "none" ]] && command -v numactl >/dev/null 2>&1; then
    local numa_nodes
    numa_nodes="$(lscpu 2>/dev/null | awk -F: '/NUMA node\(s\)/ {gsub(/[^0-9]/,"",$2); print $2; exit}' || true)"
    if [[ -z "${numa_nodes}" ]]; then
      numa_nodes="$(find /sys/devices/system/node -maxdepth 1 -type d -name 'node[0-9]*' 2>/dev/null | wc -l | tr -d '[:space:]' || echo 0)"
    fi
    if [[ -n "${numa_nodes}" && "${numa_nodes}" -gt 1 && -d "/sys/devices/system/node/node${BENCH_BOWLD_NUMA_NODE}" ]]; then
      numa_prefix=(numactl "--cpunodebind=${BENCH_BOWLD_NUMA_NODE}" "--membind=${BENCH_BOWLD_NUMA_NODE}")
      numa_desc="node=${BENCH_BOWLD_NUMA_NODE}"
    fi
  fi

  log_info "starting bowld (driver=firecracker, data_dir=${BOWL_DATA_DIR}, socket=${BOWL_SOCK}, ${desired_mode}, numa=${numa_desc})"
  BOWL_VOLUME_BLOCK_DIRECT_IO="${want_direct}" \
    nohup ${numa_prefix[@]+"${numa_prefix[@]}"} "${BOWLD_BIN}" "${bowld_args[@]}" \
    >>"${BOWLD_LOG_FILE}" 2>&1 < /dev/null &
  local pid=$!
  printf '%s\n' "${pid}" > "${BOWLD_PID_FILE}"
  printf '%s\n' "${desired_mode}" > "${BOWLD_MODE_FILE}"

  local i
  for i in $(seq 1 100); do
    if ! kill -0 "${pid}" 2>/dev/null; then
      log_err "bowld exited unexpectedly during startup; tail of ${BOWLD_LOG_FILE}:"
      tail -n 40 "${BOWLD_LOG_FILE}" >&2 || true
      rm -f "${BOWLD_MODE_FILE}"
      return 1
    fi
    if [[ -S "${BOWL_SOCK}" ]] && verify_bowld_firecracker; then
      log_info "bowld ready (pid=${pid}, driver=firecracker, ${desired_mode}, numa=${numa_desc})"
      return 0
    fi
    sleep 0.2
  done

  log_err "timed out waiting for bowld to become healthy; tail of ${BOWLD_LOG_FILE}:"
  tail -n 40 "${BOWLD_LOG_FILE}" >&2 || true
  rm -f "${BOWLD_MODE_FILE}"
  return 1
}

stop_bowld() {
  local pid=""
  if [[ -f "${BOWLD_PID_FILE}" ]]; then
    pid="$(cat "${BOWLD_PID_FILE}" 2>/dev/null || true)"
  fi
  if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
    log_info "stopping bowld (pid=${pid})"
    kill -TERM "${pid}" 2>/dev/null || true
    local i
    for i in $(seq 1 50); do
      if ! kill -0 "${pid}" 2>/dev/null; then
        break
      fi
      sleep 0.2
    done
    if kill -0 "${pid}" 2>/dev/null; then
      kill -KILL "${pid}" 2>/dev/null || true
    fi
  fi
  rm -f "${BOWLD_PID_FILE}" "${BOWLD_MODE_FILE}" "${BOWL_SOCK}"
}

fetch_bowld_metrics() {
  local out_file="$1"
  if [[ -z "${BOWL_ADMIN_ADDR:-}" ]]; then
    return 0
  fi
  mkdir -p "$(dirname "${out_file}")"
  local tmp_file="${out_file}.tmp"
  local rc=0
  if [[ "${BOWL_ADMIN_ADDR}" == unix://* ]]; then
    local sock_path="${BOWL_ADMIN_ADDR#unix://}"
    curl -fsS --max-time 5 --unix-socket "${sock_path}" "http://localhost/metrics" -o "${tmp_file}" 2>/dev/null || rc=$?
  else
    curl -fsS --max-time 5 "http://${BOWL_ADMIN_ADDR}/metrics" -o "${tmp_file}" 2>/dev/null || rc=$?
  fi
  if [[ "${rc}" -eq 0 && -s "${tmp_file}" ]]; then
    mv "${tmp_file}" "${out_file}"
  else
    rm -f "${tmp_file}" "${out_file}"
    log_info "skipping bowld metrics capture (admin_addr=${BOWL_ADMIN_ADDR} unreachable, curl exit=${rc})"
  fi
  return 0
}

drop_caches_raw() {
  sync
  echo 3 > /proc/sys/vm/drop_caches
  sleep 1
}

sb_exec() {
  local sb_id="$1"
  local shell_script="$2"
  bowl_cmd sandbox exec "${sb_id}" --timeout 0 -- sh -c "${shell_script}" < /dev/null
}

drop_caches_sandbox() {
  local sb_id="$1"
  # Strictly Guest first, Host second so Guest sync flushes into bowld before Host drops caches.
  sb_exec "${sb_id}" 'sync && echo 3 > /proc/sys/vm/drop_caches'
  sync
  echo 3 > /proc/sys/vm/drop_caches
  sleep 1
}

sb_create_from_base() {
  local sb_id="$1"
  local branch_name="$2"
  local vcpu="${3:-${BENCH_SB_VCPU}}"
  local mem_mib="${4:-${BENCH_SB_MEM_MIB}}"

  if [[ -z "${BENCH_BASE_VOL_ID:-}" ]]; then
    load_volumes_env
  fi

  bowl_cmd sandbox rm "${sb_id}" >/dev/null 2>&1 || true
  bowl_cmd volume branch rm "${BENCH_BASE_VOL_ID}" "${branch_name}" >/dev/null 2>&1 || true

  bowl_cmd volume branch create "${BENCH_BASE_VOL_ID}" "${branch_name}" main >/dev/null
  bowl_cmd sandbox create \
    --id "${sb_id}" \
    --volume "${BENCH_BASE_VOL_ID}" \
    --branch "${branch_name}" \
    --vcpu "${vcpu}" \
    --mem "${mem_mib}" >/dev/null
}

sb_cleanup() {
  local sb_id="$1"
  local vol_id="$2"
  local branch_name="$3"

  if [[ -n "${sb_id}" ]]; then
    bowl_cmd sandbox rm "${sb_id}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${vol_id}" && -n "${branch_name}" && "${branch_name}" != "main" ]]; then
    bowl_cmd volume branch rm "${vol_id}" "${branch_name}" >/dev/null 2>&1 || true
  fi
}

collect_machine_spec() {
  local results_dir="${1:-${BENCH_RESULTS_DIR}}"
  mkdir -p "${results_dir}"

  local out_json="${results_dir}/machine_spec.json"
  local out_md="${results_dir}/machine_spec.md"

  local imds="http://100.100.100.200/latest/meta-data"
  local provider region az instance_type instance_id
  region="$(curl -fsS --max-time 2 "${imds}/region-id" 2>/dev/null || echo "unknown")"
  az="$(curl -fsS --max-time 2 "${imds}/zone-id" 2>/dev/null || echo "unknown")"
  instance_type="$(curl -fsS --max-time 2 "${imds}/instance/instance-type" 2>/dev/null || echo "unknown")"
  instance_id="$(curl -fsS --max-time 2 "${imds}/instance-id" 2>/dev/null || echo "unknown")"
  if [[ "${instance_id}" != "unknown" && -n "${instance_id}" ]]; then
    provider="Alibaba Cloud"
  else
    provider="${BENCH_HOST_PROVIDER:-Self-Hosted}"
    region="${BENCH_REGION_LABEL:-local}"
    az="n/a"
    instance_type="${BENCH_INSTANCE_LABEL:-$(systemd-detect-virt 2>/dev/null || echo "host")}"
    instance_id="$(hostname -s 2>/dev/null || echo "unknown")"
  fi

  local os_pretty host_kernel arch cpu_model vcpus numa_nodes governor mem_total_kb kvm_status
  os_pretty="$(. /etc/os-release 2>/dev/null && printf '%s' "${PRETTY_NAME:-unknown}" || echo "unknown")"
  host_kernel="$(uname -r)"
  arch="$(uname -m)"
  cpu_model="$(lscpu 2>/dev/null | awk -F: '/Model name/ {gsub(/^[ \t]+/,"",$2); print $2; exit}' || echo "unknown")"
  vcpus="$(nproc 2>/dev/null || echo "0")"
  numa_nodes="$(lscpu 2>/dev/null | awk -F: '/NUMA node\(s\)/ {gsub(/^[ \t]+/,"",$2); print $2; exit}' || echo "unknown")"
  governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo "n/a")"
  mem_total_kb="$(awk '/MemTotal:/ {print $2}' /proc/meminfo 2>/dev/null || echo "0")"
  kvm_status="missing"
  if [[ -e /dev/kvm ]]; then
    kvm_status="present ($(ls -l /dev/kvm | awk '{print $1, $3, $4}'))"
  fi

  local data_src data_fstype data_opts data_size_bytes data_dev_base
  data_src="$(findmnt -no SOURCE --target "${BENCH_DATA_DIR}" 2>/dev/null || echo "unknown")"
  data_fstype="$(findmnt -no FSTYPE --target "${BENCH_DATA_DIR}" 2>/dev/null || echo "unknown")"
  data_opts="$(findmnt -no OPTIONS --target "${BENCH_DATA_DIR}" 2>/dev/null || echo "unknown")"
  data_size_bytes="$(lsblk -bdno SIZE "${data_src}" 2>/dev/null | head -n1 || echo "0")"
  data_dev_base="$(basename "${data_src}")"
  if [[ -e "/sys/class/block/${data_dev_base}/partition" ]]; then
    data_dev_base="$(basename "$(readlink -f "/sys/class/block/${data_dev_base}/..")")"
  fi

  local q_sched q_nr q_ra q_lbs q_pbs q_rot
  q_sched="$(cat "/sys/block/${data_dev_base}/queue/scheduler" 2>/dev/null || echo "n/a")"
  q_nr="$(cat "/sys/block/${data_dev_base}/queue/nr_requests" 2>/dev/null || echo "n/a")"
  q_ra="$(cat "/sys/block/${data_dev_base}/queue/read_ahead_kb" 2>/dev/null || echo "n/a")"
  q_lbs="$(cat "/sys/block/${data_dev_base}/queue/logical_block_size" 2>/dev/null || echo "n/a")"
  q_pbs="$(cat "/sys/block/${data_dev_base}/queue/physical_block_size" 2>/dev/null || echo "n/a")"
  q_rot="$(cat "/sys/block/${data_dev_base}/queue/rotational" 2>/dev/null || echo "n/a")"

  local fc_ver guest_kernel_str pg_ver go_ver bowl_sha fio_ver mdtest_ver jfs_ver pjdfs_sha
  fc_ver="$("${FIRECRACKER_BIN}" --version 2>/dev/null | head -n1 || echo "unknown")"
  guest_kernel_str="$(strings "${BOWL_KERNEL_IMAGE}" 2>/dev/null | grep -m1 '^Linux version ' || echo "unknown")"
  pg_ver="$(psql "${BOWL_DATABASE_URL}" -Atc 'SHOW server_version;' 2>/dev/null || psql -U postgres -Atc 'SHOW server_version;' 2>/dev/null || echo "unknown")"
  go_ver="$(go version 2>/dev/null || echo "unknown")"
  bowl_sha="$(git -C "${BOWL_REPO_ROOT}" rev-parse --short=12 HEAD 2>/dev/null || tr -d '[:space:]' < "${BOWL_REPO_ROOT}/.bench_git_sha" 2>/dev/null || echo "unknown")"
  [[ -z "${bowl_sha}" ]] && bowl_sha="unknown"
  fio_ver="$(fio --version 2>/dev/null | head -n1 || echo "unknown")"
  mdtest_ver="$(mdtest -h 2>&1 | grep -m1 -E 'mdtest|IOR' || echo "ior-4.0.0")"
  jfs_ver="$(juicefs --version 2>/dev/null | head -n1 || echo "unknown")"
  pjdfs_sha="$(git -C /opt/bench/pjdfstest rev-parse --short=12 HEAD 2>/dev/null || cat /opt/bench/pjdfstest/.bench_commit 2>/dev/null || echo "unknown")"

  SPEC_PROVIDER="${provider}" \
  SPEC_REGION="${region}" \
  SPEC_AZ="${az}" \
  SPEC_INSTANCE_TYPE="${instance_type}" \
  SPEC_INSTANCE_ID="${instance_id}" \
  SPEC_OS_PRETTY="${os_pretty}" \
  SPEC_HOST_KERNEL="${host_kernel}" \
  SPEC_ARCH="${arch}" \
  SPEC_CPU_MODEL="${cpu_model}" \
  SPEC_VCPUS="${vcpus}" \
  SPEC_NUMA_NODES="${numa_nodes}" \
  SPEC_GOVERNOR="${governor}" \
  SPEC_MEM_TOTAL_KB="${mem_total_kb}" \
  SPEC_KVM_STATUS="${kvm_status}" \
  SPEC_DATA_SRC="${data_src}" \
  SPEC_DATA_DEV_BASE="${data_dev_base}" \
  SPEC_DATA_SIZE_BYTES="${data_size_bytes}" \
  SPEC_DATA_FSTYPE="${data_fstype}" \
  SPEC_DATA_OPTS="${data_opts}" \
  SPEC_Q_SCHED="${q_sched}" \
  SPEC_Q_NR="${q_nr}" \
  SPEC_Q_RA="${q_ra}" \
  SPEC_Q_LBS="${q_lbs}" \
  SPEC_Q_PBS="${q_pbs}" \
  SPEC_Q_ROT="${q_rot}" \
  SPEC_FC_VER="${fc_ver}" \
  SPEC_GUEST_KERNEL="${guest_kernel_str}" \
  SPEC_PG_VER="${pg_ver}" \
  SPEC_GO_VER="${go_ver}" \
  SPEC_BOWL_SHA="${bowl_sha}" \
  SPEC_FIO_VER="${fio_ver}" \
  SPEC_MDTEST_VER="${mdtest_ver}" \
  SPEC_JFS_VER="${jfs_ver}" \
  SPEC_PJDFS_SHA="${pjdfs_sha}" \
  python3 - "${out_json}" "${out_md}" <<'PY'
import datetime
import json
import os
import sys

out_json, out_md = sys.argv[1], sys.argv[2]
e = os.environ

def to_int(key, default=0):
    val = e.get(key, "").strip()
    return int(val) if val.isdigit() else default

mem_gib = round(to_int("SPEC_MEM_TOTAL_KB") / (1024 * 1024), 2)
disk_gib = round(to_int("SPEC_DATA_SIZE_BYTES") / (1024 ** 3), 2)

spec = {
    "collected_at_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "cloud": {
        "provider": e.get("SPEC_PROVIDER", "unknown"),
        "region": e.get("SPEC_REGION", "unknown"),
        "zone": e.get("SPEC_AZ", "unknown"),
        "instance_type": e.get("SPEC_INSTANCE_TYPE", "unknown"),
        "instance_id": e.get("SPEC_INSTANCE_ID", "unknown"),
    },
    "compute": {
        "os": e.get("SPEC_OS_PRETTY", "unknown"),
        "host_kernel": e.get("SPEC_HOST_KERNEL", "unknown"),
        "arch": e.get("SPEC_ARCH", "unknown"),
        "cpu_model": e.get("SPEC_CPU_MODEL", "unknown"),
        "vcpus": to_int("SPEC_VCPUS"),
        "numa_nodes": e.get("SPEC_NUMA_NODES", "unknown"),
        "cpu_governor": e.get("SPEC_GOVERNOR", "n/a"),
        "mem_total_gib": mem_gib,
        "kvm": e.get("SPEC_KVM_STATUS", "missing"),
    },
    "storage": {
        "mount_point": e.get("BENCH_DATA_DIR", "/mnt/bench-data"),
        "source_device": e.get("SPEC_DATA_SRC", "unknown"),
        "block_device": e.get("SPEC_DATA_DEV_BASE", "unknown"),
        "capacity_gib": disk_gib,
        "fstype": e.get("SPEC_DATA_FSTYPE", "unknown"),
        "mount_options": e.get("SPEC_DATA_OPTS", "unknown"),
        "queue_scheduler": e.get("SPEC_Q_SCHED", "n/a"),
        "queue_nr_requests": e.get("SPEC_Q_NR", "n/a"),
        "queue_read_ahead_kb": e.get("SPEC_Q_RA", "n/a"),
        "logical_block_size": e.get("SPEC_Q_LBS", "n/a"),
        "physical_block_size": e.get("SPEC_Q_PBS", "n/a"),
        "rotational": e.get("SPEC_Q_ROT", "n/a"),
    },
    "stack": {
        "bowl_commit": e.get("SPEC_BOWL_SHA", "unknown"),
        "go_version": e.get("SPEC_GO_VER", "unknown"),
        "postgres_version": e.get("SPEC_PG_VER", "unknown"),
        "firecracker_version": e.get("SPEC_FC_VER", "unknown"),
        "guest_kernel": e.get("SPEC_GUEST_KERNEL", "unknown"),
        "sandbox_vcpu": to_int("BENCH_SB_VCPU", 8),
        "sandbox_mem_mib": to_int("BENCH_SB_MEM_MIB", 16384),
        "raw_pinned_cpus": e.get("BENCH_RAW_CPUS", "0-7"),
        "vhostblk_num_queues": to_int("BOWL_VHOSTBLK_NUM_QUEUES", 1),
        "vhostblk_max_queue_size": to_int("BOWL_VHOSTBLK_MAX_QUEUE_SIZE", 256),
        "task_poll_interval": e.get("BOWL_TASK_POLL_INTERVAL", "10ms"),
        "volume_default_max_bytes": to_int("BOWL_VOLUME_MAX_BYTES", 68719476736),
    },
    "tools": {
        "fio": e.get("SPEC_FIO_VER", "unknown"),
        "mdtest": e.get("SPEC_MDTEST_VER", "unknown"),
        "juicefs": e.get("SPEC_JFS_VER", "unknown"),
        "pjdfstest_commit": e.get("SPEC_PJDFS_SHA", "unknown"),
    },
}

with open(out_json, "w", encoding="utf-8") as f:
    json.dump(spec, f, indent=2)
    f.write("\n")

lines = [
    "## Test Environment & Hardware Specification",
    "",
    f"- **Collected At (UTC)**: `{spec['collected_at_utc']}`",
    f"- **Host / Region / Zone**: `{spec['cloud']['provider']}` / `{spec['cloud']['region']}` / `{spec['cloud']['zone']}`",
    f"- **Instance Type / ID**: `{spec['cloud']['instance_type']}` (`{spec['cloud']['instance_id']}`)",
    f"- **OS / Host Kernel / Arch**: `{spec['compute']['os']}` / `{spec['compute']['host_kernel']}` / `{spec['compute']['arch']}`",
    f"- **CPU / vCPUs / NUMA / Governor**: `{spec['compute']['cpu_model']}` / `{spec['compute']['vcpus']}` vCPUs / NUMA `{spec['compute']['numa_nodes']}` / governor `{spec['compute']['cpu_governor']}`",
    f"- **Host Memory / KVM**: `{spec['compute']['mem_total_gib']} GiB` / `{spec['compute']['kvm']}`",
    f"- **Data Disk / Mount**: `{spec['storage']['source_device']}` (`{spec['storage']['capacity_gib']} GiB`), FS `{spec['storage']['fstype']}` (`{spec['storage']['mount_options']}`)",
    f"- **Block Queue**: scheduler=`{spec['storage']['queue_scheduler']}`, nr_requests=`{spec['storage']['queue_nr_requests']}`, read_ahead_kb=`{spec['storage']['queue_read_ahead_kb']}`, lbs=`{spec['storage']['logical_block_size']}`, pbs=`{spec['storage']['physical_block_size']}`, rotational=`{spec['storage']['rotational']}`",
    f"- **Bowl / Go / PostgreSQL**: commit `{spec['stack']['bowl_commit']}` / `{spec['stack']['go_version']}` / PostgreSQL `{spec['stack']['postgres_version']}`",
    f"- **Firecracker / Guest Kernel**: `{spec['stack']['firecracker_version']}` / `{spec['stack']['guest_kernel']}`",
    f"- **Sandbox / Raw Parity Spec**: Sandbox `{spec['stack']['sandbox_vcpu']} vCPU / {spec['stack']['sandbox_mem_mib']} MiB RAM` (`vhost-user-blk` queues=`{spec['stack']['vhostblk_num_queues']}`, qsize=`{spec['stack']['vhostblk_max_queue_size']}`, volume=`64 GiB`) vs Raw Disk pinned to `taskset -c {spec['stack']['raw_pinned_cpus']}`",
    f"- **Benchmark Tools**: `{spec['tools']['fio']}`, `{spec['tools']['mdtest']}`, `{spec['tools']['juicefs']}`, `pjdfstest@{spec['tools']['pjdfstest_commit']}`",
    "",
]
with open(out_md, "w", encoding="utf-8") as f:
    f.write("\n".join(lines))
PY

  log_info "machine spec saved to ${out_json} and ${out_md}"
}
