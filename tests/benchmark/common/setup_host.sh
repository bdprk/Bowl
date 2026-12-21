#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib.sh
source "${SCRIPT_DIR}/lib.sh"

GO_VERSION="${GO_VERSION:-1.26.5}"
FIRECRACKER_VERSION="${FIRECRACKER_VERSION:-v1.11.0}"
FIO_VERSION="${FIO_VERSION:-3.38}"
IOR_VERSION="${IOR_VERSION:-4.0.0}"
JUICEFS_VERSION="${JUICEFS_VERSION:-1.2.1}"
PJDFSTEST_DIR="${PJDFSTEST_DIR:-/opt/bench/pjdfstest}"
PJDFSTEST_REF="${PJDFSTEST_REF:-master}"
BENCH_DATA_DEV="${BENCH_DATA_DEV:-}"
BENCH_MIN_DATA_DISK_BYTES="${BENCH_MIN_DATA_DISK_BYTES:-500000000000}"
BENCH_USE_ROOT_FS="${BENCH_USE_ROOT_FS:-auto}"

require_root() {
  if [[ "$(id -u)" -ne 0 ]]; then
    log_err "setup_host.sh must be run as root"
    exit 1
  fi
}

check_kvm() {
  if [[ ! -e /dev/kvm ]]; then
    log_err "/dev/kvm not found; Bowl Firecracker sandboxes require KVM hardware virtualization"
    exit 1
  fi
  chmod 0666 /dev/kvm 2>/dev/null || true
  log_info "verified /dev/kvm present"
}

detect_data_disk() {
  if [[ -n "${BENCH_DATA_DEV}" ]]; then
    if [[ ! -b "${BENCH_DATA_DEV}" ]]; then
      log_err "BENCH_DATA_DEV is not a block device: ${BENCH_DATA_DEV}"
      return 1
    fi
    printf '%s\n' "${BENCH_DATA_DEV}"
    return 0
  fi

  local root_src root_disk
  root_src="$(findmnt -no SOURCE /)"
  root_disk="$(lsblk -no PKNAME "${root_src}" 2>/dev/null | head -n1 || true)"
  if [[ -z "${root_disk}" ]]; then
    root_disk="$(basename "${root_src}")"
  fi
  root_disk="/dev/${root_disk#/dev/}"

  local dev size best_dev="" best_size=0
  while read -r dev size; do
    [[ -z "${dev}" ]] && continue
    [[ "${dev}" == "${root_disk}" ]] && continue
    if [[ "${size}" -lt "${BENCH_MIN_DATA_DISK_BYTES}" ]]; then
      continue
    fi
    if lsblk -npo MOUNTPOINT "${dev}" | grep -q '[^[:space:]]'; then
      continue
    fi
    if [[ "${size}" -gt "${best_size}" ]]; then
      best_size="${size}"
      best_dev="${dev}"
    fi
  done < <(lsblk -bdnpo NAME,SIZE,TYPE | awk '$3=="disk" {print $1, $2}')

  if [[ -z "${best_dev}" ]]; then
    log_err "no unmounted data disk >= ${BENCH_MIN_DATA_DISK_BYTES} bytes found (set BENCH_DATA_DEV explicitly to override)"
    lsblk -o NAME,SIZE,TYPE,FSTYPE,MOUNTPOINT >&2 || true
    return 1
  fi
  printf '%s\n' "${best_dev}"
}

setup_data_disk() {
  mkdir -p "${BENCH_DATA_DIR}"
  if mountpoint -q "${BENCH_DATA_DIR}"; then
    log_info "${BENCH_DATA_DIR} is already mounted ($(findmnt -no SOURCE,FSTYPE,OPTIONS "${BENCH_DATA_DIR}"))"
  elif [[ "${BENCH_USE_ROOT_FS}" == "1" ]]; then
    log_info "using root filesystem for ${BENCH_DATA_DIR} ($(findmnt -no SOURCE,FSTYPE,OPTIONS --target "${BENCH_DATA_DIR}"))"
  else
    local dev=""
    if dev="$(detect_data_disk 2>/dev/null)"; then
      log_info "formatting dedicated data disk ${dev} with ext4 (lazy_itable_init=0,lazy_journal_init=0)"
      mkfs.ext4 -F -E lazy_itable_init=0,lazy_journal_init=0 "${dev}"
      mount -o rw,relatime "${dev}" "${BENCH_DATA_DIR}"
      log_info "mounted ${dev} at ${BENCH_DATA_DIR}"
    elif [[ "${BENCH_USE_ROOT_FS}" == "auto" ]]; then
      local root_avail_bytes
      root_avail_bytes="$(df -B1 --output=avail / | tail -n1 | tr -d '[:space:]')"
      if [[ -n "${root_avail_bytes}" && "${root_avail_bytes}" -ge "${BENCH_MIN_DATA_DISK_BYTES}" ]]; then
        log_info "no separate data disk found; using root filesystem for ${BENCH_DATA_DIR} ($(findmnt -no SOURCE,FSTYPE,OPTIONS --target "${BENCH_DATA_DIR}"), avail=${root_avail_bytes} bytes)"
      else
        detect_data_disk >/dev/null
      fi
    else
      detect_data_disk >/dev/null
    fi
  fi

  chmod 0755 "${BENCH_DATA_DIR}"
  mkdir -p "${BENCH_RAW_DIR}" "${BOWL_DATA_DIR}" "${BENCH_RESULTS_DIR}"
  chmod 0755 "${BENCH_RAW_DIR}" "${BOWL_DATA_DIR}" "${BENCH_RESULTS_DIR}"
}

tune_cpu_governor() {
  local gov_file
  for gov_file in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
    if [[ -w "${gov_file}" ]]; then
      echo performance > "${gov_file}" 2>/dev/null || true
    fi
  done
  log_info "CPU governor: $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo n/a)"
}

install_apt_packages() {
  log_info "installing build/runtime packages"
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -qq
  apt-get install -y -qq \
    build-essential autoconf automake libtool pkg-config git curl wget jq file ca-certificates \
    python3 perl libtest-harness-perl acl attr iproute2 util-linux procps \
    openmpi-bin libopenmpi-dev libaio-dev liburing-dev libnuma-dev numactl zlib1g-dev \
    postgresql postgresql-client
}

install_go() {
  export PATH="/usr/local/go/bin:${PATH}"
  local arch go_arch
  arch="$(uname -m)"
  case "${arch}" in
    x86_64) go_arch="amd64" ;;
    aarch64|arm64) go_arch="arm64" ;;
    *) log_err "unsupported arch for Go: ${arch}"; exit 1 ;;
  esac

  if command -v go >/dev/null 2>&1 && [[ "$(go version)" == *"go${GO_VERSION} "* ]]; then
    log_info "Go ${GO_VERSION} already installed"
  else
    log_info "installing Go ${GO_VERSION} (${go_arch})"
    local tarball="/tmp/go${GO_VERSION}.linux-${go_arch}.tar.gz"
    curl -fsSL "https://go.dev/dl/go${GO_VERSION}.linux-${go_arch}.tar.gz" -o "${tarball}"
    rm -rf /usr/local/go
    tar -C /usr/local -xzf "${tarball}"
    rm -f "${tarball}"
  fi
  ln -sf /usr/local/go/bin/go /usr/local/bin/go
  ln -sf /usr/local/go/bin/gofmt /usr/local/bin/gofmt
  go version
}

setup_postgres() {
  log_info "configuring PostgreSQL on system disk"
  systemctl enable --now postgresql >/dev/null 2>&1 || service postgresql start
  su - postgres -c "psql -v ON_ERROR_STOP=1 -c \"ALTER USER postgres WITH PASSWORD 'postgres';\"" >/dev/null
  if ! su - postgres -c "psql -tAc \"SELECT 1 FROM pg_database WHERE datname='bowl'\"" | grep -qx '1'; then
    su - postgres -c "createdb -O postgres bowl"
  fi
  psql "${BOWL_DATABASE_URL}" -Atc 'SELECT version();' >/dev/null
  log_info "PostgreSQL ready at ${BOWL_DATABASE_URL}"
}

install_firecracker_and_kernel() {
  local arch
  arch="$(uname -m)"
  if [[ -x "${FIRECRACKER_BIN}" ]] && "${FIRECRACKER_BIN}" --version | grep -q "${FIRECRACKER_VERSION#v}"; then
    log_info "Firecracker ${FIRECRACKER_VERSION} already installed"
  else
    log_info "installing Firecracker ${FIRECRACKER_VERSION} (${arch})"
    local tmpdir
    tmpdir="$(mktemp -d)"
    curl -fsSL "https://github.com/firecracker-microvm/firecracker/releases/download/${FIRECRACKER_VERSION}/firecracker-${FIRECRACKER_VERSION}-${arch}.tgz" \
      -o "${tmpdir}/fc.tgz"
    tar -xzf "${tmpdir}/fc.tgz" -C "${tmpdir}"
    install -m 0755 "${tmpdir}/release-${FIRECRACKER_VERSION}-${arch}/firecracker-${FIRECRACKER_VERSION}-${arch}" "${FIRECRACKER_BIN}"
    install -m 0755 "${tmpdir}/release-${FIRECRACKER_VERSION}-${arch}/jailer-${FIRECRACKER_VERSION}-${arch}" /usr/local/bin/jailer
    rm -rf "${tmpdir}"
  fi
  "${FIRECRACKER_BIN}" --version

  mkdir -p "$(dirname "${BOWL_KERNEL_IMAGE}")"
  if [[ -f "${BOWL_KERNEL_IMAGE}" ]] && file "${BOWL_KERNEL_IMAGE}" | grep -q 'ELF 64-bit'; then
    log_info "guest kernel already installed: ${BOWL_KERNEL_IMAGE}"
    return 0
  fi

  log_info "downloading uncompressed Firecracker CI guest kernel (vmlinux-6.1, ${arch})"
  local s3="https://s3.amazonaws.com/spec.ccfc.min"
  local fc_minor="${FIRECRACKER_VERSION%.*}"
  local kernel_key=""

  kernel_key="$(curl -fsSL "${s3}?list-type=2&prefix=firecracker-ci/${fc_minor}/${arch}/vmlinux-6.1" \
    | grep -oP "(?<=<Key>)(firecracker-ci/${fc_minor}/${arch}/vmlinux-6\\.1\\.[0-9]+)(?=</Key>)" \
    | sort -V \
    | tail -n 1 || true)"

  if [[ -z "${kernel_key}" ]]; then
    local pfx
    while read -r pfx; do
      [[ -z "${pfx}" ]] && continue
      kernel_key="$(curl -fsSL "${s3}?list-type=2&prefix=${pfx}${arch}/vmlinux-6.1" \
        | grep -oP "(?<=<Key>)(${pfx}${arch}/vmlinux-6\\.1\\.[0-9]+)(?=</Key>)" \
        | sort -V \
        | tail -n 1 || true)"
      [[ -n "${kernel_key}" ]] && break
    done < <(curl -fsSL "${s3}?list-type=2&prefix=firecracker-ci/&delimiter=/" \
      | grep -oP '(?<=<Prefix>)firecracker-ci/[^<]+/(?=</Prefix>)' \
      | sort -Vr)
  fi

  if [[ -z "${kernel_key}" ]]; then
    log_err "failed to discover Firecracker CI vmlinux key from ${s3}"
    exit 1
  fi

  curl -fsSL "${s3}/${kernel_key}" -o "${BOWL_KERNEL_IMAGE}.tmp"
  if ! file "${BOWL_KERNEL_IMAGE}.tmp" | grep -q 'ELF 64-bit'; then
    log_err "downloaded kernel is not a valid uncompressed ELF 64-bit vmlinux: ${s3}/${kernel_key}"
    rm -f "${BOWL_KERNEL_IMAGE}.tmp"
    exit 1
  fi
  mv "${BOWL_KERNEL_IMAGE}.tmp" "${BOWL_KERNEL_IMAGE}"
  chmod 0644 "${BOWL_KERNEL_IMAGE}"
  log_info "installed guest kernel ${kernel_key} -> ${BOWL_KERNEL_IMAGE}"
}

install_pjdfstest() {
  if [[ -x "${PJDFSTEST_DIR}/pjdfstest" ]]; then
    log_info "pjdfstest already built at ${PJDFSTEST_DIR}"
    return 0
  fi
  log_info "building pjdfstest at ${PJDFSTEST_DIR}"
  mkdir -p "$(dirname "${PJDFSTEST_DIR}")"
  rm -rf "${PJDFSTEST_DIR}"
  git clone --depth 1 --branch "${PJDFSTEST_REF}" https://github.com/pjd/pjdfstest.git "${PJDFSTEST_DIR}" 2>/dev/null \
    || { git clone https://github.com/pjd/pjdfstest.git "${PJDFSTEST_DIR}" && git -C "${PJDFSTEST_DIR}" checkout "${PJDFSTEST_REF}"; }
  git -C "${PJDFSTEST_DIR}" rev-parse HEAD > "${PJDFSTEST_DIR}/.bench_commit"
  (
    cd "${PJDFSTEST_DIR}"
    autoreconf -ifs
    ./configure
    make -j"$(nproc)" pjdfstest
  )
  chmod -R a+rX "${PJDFSTEST_DIR}"
  log_info "pjdfstest ready (commit $(cat "${PJDFSTEST_DIR}/.bench_commit"))"
}

install_fio() {
  if command -v fio >/dev/null 2>&1 && fio --version | grep -q "fio-${FIO_VERSION}"; then
    log_info "fio-${FIO_VERSION} already installed"
    return 0
  fi
  log_info "building fio-${FIO_VERSION} with libaio + io_uring"
  local tmpdir
  tmpdir="$(mktemp -d)"
  curl -fsSL "https://github.com/axboe/fio/archive/refs/tags/fio-${FIO_VERSION}.tar.gz" -o "${tmpdir}/fio.tar.gz"
  tar -xzf "${tmpdir}/fio.tar.gz" -C "${tmpdir}"
  (
    cd "${tmpdir}/fio-fio-${FIO_VERSION}"
    ./configure --prefix=/usr/local
    make -j"$(nproc)"
    make install
  )
  rm -rf "${tmpdir}"
  fio --version
  fio --enghelp | grep -q 'libaio'
}

install_mdtest() {
  if command -v mdtest >/dev/null 2>&1; then
    log_info "mdtest already installed ($(which mdtest))"
    return 0
  fi
  log_info "building ior-${IOR_VERSION} (mdtest)"
  local tmpdir
  tmpdir="$(mktemp -d)"
  curl -fsSL "https://github.com/hpc/ior/releases/download/${IOR_VERSION}/ior-${IOR_VERSION}.tar.gz" -o "${tmpdir}/ior.tar.gz"
  tar -xzf "${tmpdir}/ior.tar.gz" -C "${tmpdir}"
  (
    cd "${tmpdir}/ior-${IOR_VERSION}"
    ./configure --prefix=/usr/local
    make -j"$(nproc)"
    make install
  )
  rm -rf "${tmpdir}"
  mpirun --allow-run-as-root -np 2 mdtest -h >/dev/null 2>&1 || true
  log_info "mdtest installed at $(command -v mdtest)"
}

install_juicefs() {
  if command -v juicefs >/dev/null 2>&1 && juicefs --version | grep -q "${JUICEFS_VERSION}"; then
    log_info "juicefs ${JUICEFS_VERSION} already installed"
    return 0
  fi
  local arch jfs_arch
  arch="$(uname -m)"
  case "${arch}" in
    x86_64) jfs_arch="amd64" ;;
    aarch64|arm64) jfs_arch="arm64" ;;
    *) log_err "unsupported arch for juicefs: ${arch}"; exit 1 ;;
  esac
  log_info "installing juicefs v${JUICEFS_VERSION} (${jfs_arch})"
  local tmpdir
  tmpdir="$(mktemp -d)"
  curl -fsSL "https://github.com/juicedata/juicefs/releases/download/v${JUICEFS_VERSION}/juicefs-${JUICEFS_VERSION}-linux-${jfs_arch}.tar.gz" \
    -o "${tmpdir}/jfs.tar.gz"
  tar -xzf "${tmpdir}/jfs.tar.gz" -C "${tmpdir}"
  install -m 0755 "${tmpdir}/juicefs" /usr/local/bin/juicefs
  rm -rf "${tmpdir}"
  juicefs --version
}

main() {
  require_root
  check_kvm
  setup_data_disk
  tune_cpu_governor
  install_apt_packages
  install_go
  setup_postgres
  install_firecracker_and_kernel
  install_pjdfstest
  install_fio
  install_mdtest
  install_juicefs
  log_info "host setup complete"
}

main "$@"
