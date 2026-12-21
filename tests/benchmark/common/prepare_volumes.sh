#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib.sh
source "${SCRIPT_DIR}/lib.sh"

detect_base_image() {
  local os_id="" ver_id=""
  if [[ -r /etc/os-release ]]; then
    # shellcheck disable=SC1091
    . /etc/os-release
    os_id="${ID:-}"
    ver_id="${VERSION_ID:-}"
  fi
  case "${os_id}:${ver_id}" in
    debian:13*) echo "docker.io/library/debian:13-slim" ;;
    debian:12*) echo "docker.io/library/debian:12-slim" ;;
    ubuntu:*)   echo "docker.io/library/ubuntu:${ver_id:-24.04}" ;;
    *)          echo "docker.io/library/ubuntu:24.04" ;;
  esac
}

BASE_IMAGE="${BASE_IMAGE:-$(detect_base_image)}"
PJDFSTEST_DIR="${PJDFSTEST_DIR:-/opt/bench/pjdfstest}"
GUEST_BUNDLE_TAR="/tmp/bowl-bench-guest-bundle.tar.gz"

build_bowl_binaries() {
  log_info "building bowld, bowl, and bowl-agent (CGO_ENABLED=0 -mod=vendor)"
  mkdir -p "${BOWL_REPO_ROOT}/bin"
  (
    cd "${BOWL_REPO_ROOT}"
    CGO_ENABLED=0 go build -mod=vendor -o "${BOWLD_BIN}" ./cmd/bowld
    CGO_ENABLED=0 go build -mod=vendor -o "${BOWL_BIN}" ./cmd/bowl
    CGO_ENABLED=0 GOOS=linux go build -mod=vendor -o "${BOWL_AGENT_BIN}" ./cmd/bowl-agent
  )
  chmod 0755 "${BOWLD_BIN}" "${BOWL_BIN}" "${BOWL_AGENT_BIN}"
}

build_guest_tool_bundle() {
  local vol_id="$1"
  local staging="/tmp/bowl-guest-stage"
  rm -rf "${staging}" "${GUEST_BUNDLE_TAR}"
  mkdir -p "${staging}/opt/guest-debs/partial" "${staging}/usr/local/bin" "${staging}/opt/bench"

  local dpkg_status="${staging}/dpkg.status"
  bowl_cmd volume fs cat "${vol_id}" /var/lib/dpkg/status --ref main > "${dpkg_status}"
  chmod 0777 "${staging}/opt/guest-debs" "${staging}/opt/guest-debs/partial"

  log_info "downloading minimal runtime .deb dependencies for guest rootfs (${BASE_IMAGE})"
  apt-get -qq \
    -o Dir::State::status="${dpkg_status}" \
    -o Dir::Cache::archives="${staging}/opt/guest-debs" \
    -o APT::Get::Download-Only=true \
    install -y --no-install-recommends \
      perl libtest-harness-perl openmpi-bin acl attr iproute2 \
      libaio1t64 liburing2 libnuma1 zlib1g procps python3 ca-certificates

  rm -rf "${staging}/opt/guest-debs/partial" "${staging}/opt/guest-debs/lock" "${dpkg_status}"

  cp -a /usr/local/bin/fio "${staging}/usr/local/bin/fio"
  cp -a /usr/local/bin/mdtest "${staging}/usr/local/bin/mdtest"
  cp -a /usr/local/bin/juicefs "${staging}/usr/local/bin/juicefs"
  cp -a "${PJDFSTEST_DIR}" "${staging}/opt/bench/pjdfstest"
  rm -rf "${staging}/opt/bench/pjdfstest/.git"

  tar -czf "${GUEST_BUNDLE_TAR}" -C "${staging}" opt usr
  rm -rf "${staging}"
  log_info "packed guest tool bundle: ${GUEST_BUNDLE_TAR} ($(du -sh "${GUEST_BUNDLE_TAR}" | awk '{print $1}'))"
}

populate_rootfs_volume() {
  local vol_id="$1"
  local sb_id="$2"

  bowl_cmd volume fs write "${vol_id}" /usr/local/bin/bowl-agent --branch main --file "${BOWL_AGENT_BIN}" --mode 0755
  bowl_cmd volume fs write "${vol_id}" /usr/local/bin/bowl-init --branch main --file "${SCRIPT_DIR}/bowl-init.sh" --mode 0755
  bowl_cmd volume fs write "${vol_id}" /opt/bench-guest-bundle.tar.gz --branch main --file "${GUEST_BUNDLE_TAR}" --mode 0644
  bowl_cmd volume commit "${vol_id}" --branch main -m "stage bowl-agent, init, and tool bundle" --wait >/dev/null

  bowl_cmd sandbox rm "${sb_id}" >/dev/null 2>&1 || true
  bowl_cmd sandbox create \
    --id "${sb_id}" \
    --volume "${vol_id}" \
    --branch main \
    --vcpu "${BENCH_SB_VCPU}" \
    --mem 8192 >/dev/null

  local mpi_flags
  mpi_flags="$(detect_mpi_flags)"

  sb_exec "${sb_id}" '
    set -eu
    tar -xzf /opt/bench-guest-bundle.tar.gz -C /
    export DEBIAN_FRONTEND=noninteractive
    for _pass in 1 2 3 4; do
      if dpkg -i --force-confold /opt/guest-debs/*.deb && dpkg --configure -a; then
        break
      fi
      dpkg --configure -a || true
    done
    dpkg -i --force-confold /opt/guest-debs/*.deb
    dpkg --configure -a
    rm -rf /opt/guest-debs /opt/bench-guest-bundle.tar.gz
    mkdir -p /bench /bench/work
    chmod 0755 /bench /bench/work
    chmod 0755 /usr/local/bin/fio /usr/local/bin/mdtest /usr/local/bin/juicefs
    chmod -R a+rX /opt/bench/pjdfstest
    ip addr add 127.0.0.1/8 dev lo 2>/dev/null || true
    ip link set lo up 2>/dev/null || true
    hostname bowl-sandbox 2>/dev/null || true
    grep -q bowl-sandbox /etc/hosts 2>/dev/null || echo "127.0.0.1 localhost bowl-sandbox" >> /etc/hosts
    fio --version
    mpirun '"${mpi_flags}"' -np 2 mdtest -n 1 -d /tmp/mdtest-smoke >/dev/null
    rm -rf /tmp/mdtest-smoke
    juicefs --version
    prove --version
    test -x /opt/bench/pjdfstest/pjdfstest
    python3 --version
    python3 -c "import hashlib, pathlib, random"
  '

  bowl_cmd sandbox commit "${sb_id}" -m "install benchmark tools in rootfs" --wait >/dev/null
  bowl_cmd sandbox rm "${sb_id}" >/dev/null
}

seed_repo_workspace() {
  local vol_id="$1"
  local sb_id="sb-prep-repo-ws"

  bowl_cmd sandbox rm "${sb_id}" >/dev/null 2>&1 || true
  bowl_cmd sandbox create \
    --id "${sb_id}" \
    --volume "${vol_id}" \
    --branch main \
    --vcpu "${BENCH_SB_VCPU}" \
    --mem 8192 >/dev/null

  log_info "seeding deterministic /workspace (seed=1: 100 dirs x 100 .py files ~60 MiB + 64 MiB big.bin)"
  sb_exec "${sb_id}" '
    set -eu
    python3 - <<'"'"'PY'"'"'
import hashlib
import os
import random

root = "/workspace"
os.makedirs(root, exist_ok=True)
rng = random.Random(1)

line_tpl = "def fn_{i:04d}(x):\n    return (x * {a} + {b}) % 65521\n"
total_py = 0
for d in range(100):
    ddir = os.path.join(root, f"d{d:03d}")
    os.makedirs(ddir, exist_ok=True)
    for f in range(100):
        target = rng.randint(1024, 12288)
        chunks = [f"# seed=1 dir={d:03d} file={f:03d}\n"]
        cur = len(chunks[0])
        idx = 0
        while cur < target:
            s = line_tpl.format(i=idx, a=rng.randint(3, 997), b=rng.randint(1, 9973))
            chunks.append(s)
            cur += len(s)
            idx += 1
        data = "".join(chunks)[:target].encode("ascii")
        with open(os.path.join(ddir, f"f{f:03d}.py"), "wb") as fp:
            fp.write(data)
        total_py += len(data)

big_path = os.path.join(root, "big.bin")
block_target = 64 * 1024 * 1024
buf = bytearray()
counter = 0
with open(big_path, "wb") as fp:
    written = 0
    while written < block_target:
        buf.clear()
        for _ in range(32768):
            buf.extend(hashlib.sha256(f"bowl-seed1-{counter}".encode("ascii")).digest())
            counter += 1
        take = min(len(buf), block_target - written)
        fp.write(buf[:take])
        written += take

print(f"seeded /workspace: py_bytes={total_py} big_bin={block_target}")
PY
    sync
  '

  bowl_cmd sandbox commit "${sb_id}" -m "seed deterministic workspace (10k py + 64MiB big.bin)" --wait >/dev/null
  bowl_cmd sandbox rm "${sb_id}" >/dev/null
}

run_smoke_test() {
  local sb_id="sb-bench-smoke"
  local br="bench-smoke"
  log_info "running live Firecracker sandbox smoke test & host/guest tool parity check"
  sb_create_from_base "${sb_id}" "${br}" 2 2048
  trap 'sb_cleanup "${sb_id:-}" "${BENCH_BASE_VOL_ID:-}" "${br:-}"; trap - RETURN' RETURN

  local host_fio guest_fio host_jfs guest_jfs
  host_fio="$(fio --version | head -n1)"
  host_jfs="$(juicefs --version | head -n1)"

  local mpi_flags
  mpi_flags="$(detect_mpi_flags)"

  sb_exec "${sb_id}" '
    set -eu
    uname -a
    findmnt /
    mountpoint -q /dev/shm
    mountpoint -q /tmp
    test "$(stat -c %d /bench/work)" = "$(stat -c %d /)"
    test "$(stat -c %a /bench/work)" = "755"
    mpirun '"${mpi_flags}"' -np 2 mdtest -n 10 -d /bench/work/smoke-md >/dev/null
    rm -rf /bench/work/smoke-md
  '

  guest_fio="$(sb_exec "${sb_id}" 'fio --version | head -n1')"
  guest_jfs="$(sb_exec "${sb_id}" 'juicefs --version | head -n1')"
  if [[ "${host_fio}" != "${guest_fio}" ]]; then
    log_err "fio version mismatch: host='${host_fio}' guest='${guest_fio}'"
    return 1
  fi
  if [[ "${host_jfs}" != "${guest_jfs}" ]]; then
    log_err "juicefs version mismatch: host='${host_jfs}' guest='${guest_jfs}'"
    return 1
  fi

  log_info "smoke test passed (fio='${guest_fio}', juicefs='${guest_jfs}')"
}

main() {
  build_bowl_binaries
  ensure_bowld_running

  local arch oci_platform
  arch="$(uname -m)"
  case "${arch}" in
    x86_64) oci_platform="linux/amd64" ;;
    aarch64|arm64) oci_platform="linux/arm64" ;;
    *) log_err "unsupported arch: ${arch}"; exit 1 ;;
  esac

  log_info "pulling base OCI image ${BASE_IMAGE} (${oci_platform})"
  bowl_cmd image pull --platform "${oci_platform}" "${BASE_IMAGE}" >/dev/null

  log_info "creating bench-base rootfs volume (${BOWL_VOLUME_MAX_BYTES} bytes)"
  BENCH_BASE_VOL_ID="$(bowl_cmd -q volume create \
    --name "bench-base-$(date -u +%Y%m%d%H%M%S)" \
    --kind rootfs \
    --image "${BASE_IMAGE}" \
    --platform "${oci_platform}" \
    --pull-policy never \
    --max-bytes "${BOWL_VOLUME_MAX_BYTES}" \
    --wait)"
  export BENCH_BASE_VOL_ID
  log_info "BENCH_BASE_VOL_ID=${BENCH_BASE_VOL_ID}"

  build_guest_tool_bundle "${BENCH_BASE_VOL_ID}"
  populate_rootfs_volume "${BENCH_BASE_VOL_ID}" "sb-prep-base"

  log_info "creating bench-repo rootfs volume (${BOWL_VOLUME_MAX_BYTES} bytes)"
  BENCH_REPO_VOL_ID="$(bowl_cmd -q volume create \
    --name "bench-repo-$(date -u +%Y%m%d%H%M%S)" \
    --kind rootfs \
    --image "${BASE_IMAGE}" \
    --platform "${oci_platform}" \
    --pull-policy never \
    --max-bytes "${BOWL_VOLUME_MAX_BYTES}" \
    --wait)"
  export BENCH_REPO_VOL_ID
  log_info "BENCH_REPO_VOL_ID=${BENCH_REPO_VOL_ID}"

  populate_rootfs_volume "${BENCH_REPO_VOL_ID}" "sb-prep-repo"
  seed_repo_workspace "${BENCH_REPO_VOL_ID}"
  rm -f "${GUEST_BUNDLE_TAR}"

  mkdir -p "$(dirname "${BENCH_VOLUMES_ENV}")"
  cat > "${BENCH_VOLUMES_ENV}" <<EOF
BENCH_BASE_VOL_ID="${BENCH_BASE_VOL_ID}"
BENCH_REPO_VOL_ID="${BENCH_REPO_VOL_ID}"
EOF
  log_info "wrote ${BENCH_VOLUMES_ENV}"

  run_smoke_test
  log_info "prepare_volumes.sh complete"
}

main "$@"
