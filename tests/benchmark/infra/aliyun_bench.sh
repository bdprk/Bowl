#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
STATE_FILE="${SCRIPT_DIR}/.run_state.json"

BENCH_TAG_KEY="project"
BENCH_TAG_VAL="bowl-bench"

REGIONS_STR="${BENCH_REGIONS:-us-west-1 us-east-1 ap-northeast-1 ap-southeast-1}"
SKU_ORDER_STR="${BENCH_SKU_ORDER:-ecs.ebmc7.32xlarge ecs.ebmc6.26xlarge ecs.ebmg7.32xlarge ecs.ebmg6.26xlarge ecs.ebmc9i.48xlarge ecs.ebmc8i.48xlarge ecs.ebmg8a.48xlarge ecs.ebmg8i.48xlarge ecs.ebmg9i.48xlarge ecs.ebmg9a.64xlarge}"
FALLBACK_SKU_ORDER_STR="${BENCH_FALLBACK_SKU_ORDER:-ecs.ebmr9ae.48xlarge ecs.ebmr9i.48xlarge}"

SYS_DISK_CAT="cloud_essd"
SYS_DISK_SIZE="${BENCH_SYS_DISK_SIZE:-200}"
SYS_DISK_PL="${BENCH_SYS_DISK_PL:-PL1}"

DATA_DISK_CAT="${BENCH_DATA_DISK_CAT:-cloud_essd}"
DATA_DISK_SIZE="${BENCH_DATA_DISK_SIZE:-2000}"
DATA_DISK_PL="${BENCH_DATA_DISK_PL:-PL2}"

TTL_HOURS="${BENCH_TTL_HOURS:-3}"
INTERNET_BW_OUT="${BENCH_INTERNET_BW_OUT:-100}"
REMOTE_REPO_DIR="/root/bowl"
REMOTE_RESULTS_DIR="/mnt/bench-data/results"

die() {
  echo "ERROR: $*" >&2
  exit 1
}

log() {
  echo "[aliyun_bench] $*" >&2
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "Required command not found: $1"
}

require_base_tools() {
  for c in aliyun jq python3 ssh rsync curl; do
    require_cmd "$c"
  done
}

check_aliyun_auth() {
  local out
  if ! out="$(aliyun ecs DescribeRegions 2>&1)"; then
    die "Alibaba Cloud CLI auth check failed. Run: aliyun configure --mode OAuth --oauth-site-type CN (details: $(echo "$out" | head -n 1))"
  fi
}

compute_auto_release_time() {
  python3 - "$TTL_HOURS" <<'PY'
import datetime, sys
hours = float(sys.argv[1])
dt = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=hours)
print(dt.strftime("%Y-%m-%dT%H:%M:00Z"))
PY
}

get_caller_cidr() {
  local ip
  ip="$(curl -fsSL --max-time 10 https://checkip.amazonaws.com 2>/dev/null || curl -fsSL --max-time 10 https://ifconfig.me 2>/dev/null || true)"
  ip="$(echo "$ip" | tr -d '[:space:]')"
  [[ "$ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "Failed to determine caller public IPv4 address"
  echo "${ip}/32"
}

find_ubuntu_2404_image() {
  local region="$1"
  local img
  img="$(aliyun ecs DescribeImages \
    --RegionId "$region" \
    --ImageOwnerAlias system \
    --Architecture x86_64 \
    --OSType linux \
    --ImageName 'ubuntu_24_04_x64_20G_alibase_*' \
    --Status Available \
    --PageSize 20 | jq -r '
      [.Images.Image[]? | select((.ImageId | test("gpu|cuda"; "i") | not))]
      | sort_by(.CreationTime) | reverse | .[0].ImageId // empty
    ')"
  if [[ -z "$img" ]]; then
    img="$(aliyun ecs DescribeImages \
      --RegionId "$region" \
      --ImageOwnerAlias system \
      --Architecture x86_64 \
      --OSType linux \
      --ImageName 'ubuntu_24_04_x64*' \
      --Status Available \
      --PageSize 50 | jq -r '
        [.Images.Image[]? | select((.ImageId | test("gpu|cuda"; "i") | not))]
        | sort_by(.CreationTime) | reverse | .[0].ImageId // empty
      ')"
  fi
  echo "$img"
}

query_region_ebm_essd() {
  local region="$1"
  aliyun ecs DescribeAvailableResource \
    --RegionId "$region" \
    --DestinationResource InstanceType \
    --InstanceChargeType PostPaid \
    --IoOptimized optimized \
    --SystemDiskCategory "$SYS_DISK_CAT" \
    --DataDiskCategory "$DATA_DISK_CAT" | jq -r --arg r "$region" '
      .AvailableZones.AvailableZone[]? | select(.Status == "Available") |
      .ZoneId as $z |
      .AvailableResources.AvailableResource[]?.SupportedResources.SupportedResource[]? |
      select(.Status == "Available" and (.Value | startswith("ecs.ebm"))) |
      "\($r)\t\($z)\t\(.Value)"
    '
}

query_hourly_price() {
  local region="$1"
  local sku="$2"
  aliyun ecs DescribePrice \
    --RegionId "$region" \
    --ResourceType instance \
    --InstanceType "$sku" \
    --PriceUnit Hour \
    --Period 1 \
    --SystemDisk.Category "$SYS_DISK_CAT" \
    --SystemDisk.Size "$SYS_DISK_SIZE" \
    --SystemDisk.PerformanceLevel "$SYS_DISK_PL" \
    --DataDisk.1.Category "$DATA_DISK_CAT" \
    --DataDisk.1.Size "$DATA_DISK_SIZE" \
    --DataDisk.1.PerformanceLevel "$DATA_DISK_PL" 2>/dev/null | jq -r '
      if .PriceInfo.Price then "\(.PriceInfo.Price.TradePrice) \(.PriceInfo.Price.Currency)/hr" else "N/A" end
    '
}

verify_zone_datadisk() {
  local region="$1" zone="$2" sku="$3"
  aliyun ecs DescribeAvailableResource \
    --RegionId "$region" \
    --ZoneId "$zone" \
    --DestinationResource DataDisk \
    --InstanceChargeType PostPaid \
    --IoOptimized optimized \
    --InstanceType "$sku" 2>/dev/null | jq -e --arg cat "$DATA_DISK_CAT" '
      [.AvailableZones.AvailableZone[]?.AvailableResources.AvailableResource[]?.SupportedResources.SupportedResource[]?
       | select(.Status == "Available" and .Value == $cat)] | length > 0
    ' >/dev/null 2>&1
}

select_target() {
  local win_region="" win_zone="" win_sku="" win_image=""
  local fb_region="" fb_zone="" fb_sku=""
  local regions sku_list fb_list
  read -r -a regions <<< "$REGIONS_STR"
  read -r -a sku_list <<< "$SKU_ORDER_STR"
  read -r -a fb_list <<< "$FALLBACK_SKU_ORDER_STR"

  if [[ -n "${BENCH_REGION:-}" && -n "${BENCH_ZONE_ID:-}" && -n "${BENCH_INSTANCE_TYPE:-}" ]]; then
    win_region="$BENCH_REGION"
    win_zone="$BENCH_ZONE_ID"
    win_sku="$BENCH_INSTANCE_TYPE"
    win_image="$(find_ubuntu_2404_image "$win_region")"
    [[ -n "$win_image" ]] || die "No Ubuntu 24.04 x86_64 image found in ${win_region}"
    printf '%s\t%s\t%s\t%s\n' "$win_region" "$win_zone" "$win_sku" "$win_image"
    return 0
  fi

  local r rows sku mr mz ms
  for r in "${regions[@]}"; do
    rows="$(query_region_ebm_essd "$r" || true)"
    if [[ -n "$rows" ]]; then
      while IFS=$'\t' read -r mr mz ms; do
        [[ -z "$ms" ]] && continue
        log "Stock [${mr}/${mz}]: ${ms} (PostPaid)"
      done <<< "$rows"
    else
      log "Stock [${r}]: no PostPaid ecs.ebm* available"
    fi

    if [[ -z "$win_sku" && -n "$rows" ]]; then
      for sku in "${sku_list[@]}"; do
        while IFS=$'\t' read -r mr mz ms; do
          [[ "$ms" != "$sku" ]] && continue
          if verify_zone_datadisk "$mr" "$mz" "$ms"; then
            win_region="$mr"; win_zone="$mz"; win_sku="$ms"
            break 2
          else
            log "Skip [${mr}/${mz}]: ${ms} does not report ${DATA_DISK_CAT} DataDisk available"
          fi
        done <<< "$rows"
      done
    fi

    if [[ -z "$fb_sku" && -n "$rows" ]]; then
      for sku in "${fb_list[@]}"; do
        while IFS=$'\t' read -r mr mz ms; do
          [[ "$ms" != "$sku" ]] && continue
          if verify_zone_datadisk "$mr" "$mz" "$ms"; then
            fb_region="$mr"; fb_zone="$mz"; fb_sku="$ms"
            break 2
          fi
        done <<< "$rows"
      done
    fi
  done

  if [[ -z "$win_sku" && -n "$fb_sku" ]]; then
    win_region="$fb_region"
    win_zone="$fb_zone"
    win_sku="$fb_sku"
    log "Primary Tier A SKUs unavailable; using fallback EBM SKU: ${win_region}/${win_zone} ${win_sku}"
  fi

  [[ -n "$win_sku" ]] || die "No matching PostPaid non-GPU EBM + ${DATA_DISK_CAT} SKU available across regions: ${REGIONS_STR}"

  win_image="$(find_ubuntu_2404_image "$win_region")"
  [[ -n "$win_image" ]] || die "No Ubuntu 24.04 x86_64 image found in ${win_region}"

  printf '%s\t%s\t%s\t%s\n' "$win_region" "$win_zone" "$win_sku" "$win_image"
}

cmd_preflight() {
  require_base_tools
  log "Checking Alibaba Cloud CLI authentication (read-only)..."
  check_aliyun_auth
  log "Auth OK. Scanning regions in order: ${REGIONS_STR}"

  local selected region zone sku image price
  selected="$(select_target)"
  IFS=$'\t' read -r region zone sku image <<< "$selected"
  price="$(query_hourly_price "$region" "$sku")"

  cat <<EOF
WINNING_SELECTION:
  REGION=${region}
  ZONE_ID=${zone}
  INSTANCE_TYPE=${sku}
  IMAGE_ID=${image}
  SYSTEM_DISK=${SYS_DISK_SIZE}GiB ${SYS_DISK_CAT} ${SYS_DISK_PL}
  DATA_DISK=${DATA_DISK_SIZE}GiB ${DATA_DISK_CAT} ${DATA_DISK_PL} (DeleteWithInstance=true)
  EST_HOURLY_PRICE=${price}
EOF
}

wait_for_vswitch_available() {
  local region="$1" vsw_id="$2"
  local i status
  for i in $(seq 1 30); do
    status="$(aliyun vpc DescribeVSwitches --RegionId "$region" --VSwitchId "$vsw_id" | jq -r '.VSwitches.VSwitch[0].Status // empty')"
    [[ "$status" == "Available" ]] && return 0
    sleep 2
  done
  die "Timed out waiting for VSwitch ${vsw_id} to become Available"
}

wait_for_vpc_available() {
  local region="$1" vpc_id="$2"
  local i status
  for i in $(seq 1 30); do
    status="$(aliyun vpc DescribeVpcs --RegionId "$region" --VpcId "$vpc_id" | jq -r '.Vpcs.Vpc[0].Status // empty')"
    [[ "$status" == "Available" ]] && return 0
    sleep 2
  done
  die "Timed out waiting for VPC ${vpc_id} to become Available"
}

cmd_up() {
  require_base_tools
  [[ ! -f "$STATE_FILE" ]] || die "State file already exists (${STATE_FILE}). Run 'down' first to prevent leaking instances."
  check_aliyun_auth

  local selected region zone sku image
  selected="$(select_target)"
  IFS=$'\t' read -r region zone sku image <<< "$selected"

  local ts caller_cidr auto_release
  ts="$(date -u '+%Y%m%d%H%M%S')"
  caller_cidr="$(get_caller_cidr)"
  auto_release="$(compute_auto_release_time)"

  local vpc_id="" vsw_id="" sg_id="" key_name="" key_file="" instance_id="" public_ip=""
  local created_vpc="false" created_vsw="false"

  cleanup_on_fail() {
    local rc=$?
    if [[ $rc -ne 0 ]]; then
      log "Provisioning failed (rc=${rc}); cleaning up any partially created resources..."
      if [[ -n "$instance_id" ]]; then
        aliyun ecs DeleteInstances --RegionId "$region" --InstanceId.1 "$instance_id" --Force true >/dev/null 2>&1 || true
        sleep 10
      fi
      [[ -n "$sg_id" ]] && aliyun ecs DeleteSecurityGroup --RegionId "$region" --SecurityGroupId "$sg_id" >/dev/null 2>&1 || true
      [[ -n "$key_name" ]] && aliyun ecs DeleteKeyPairs --RegionId "$region" --KeyPairNames "[\"${key_name}\"]" >/dev/null 2>&1 || true
      [[ -n "$key_file" && -f "$key_file" ]] && rm -f "$key_file" || true
      [[ "$created_vsw" == "true" && -n "$vsw_id" ]] && aliyun vpc DeleteVSwitch --RegionId "$region" --VSwitchId "$vsw_id" >/dev/null 2>&1 || true
      [[ "$created_vpc" == "true" && -n "$vpc_id" ]] && aliyun vpc DeleteVpc --RegionId "$region" --VpcId "$vpc_id" >/dev/null 2>&1 || true
    fi
  }
  trap cleanup_on_fail EXIT

  log "Provisioning ${sku} in ${region}/${zone} (Image=${image}, AutoReleaseTime=${auto_release}, SSH CIDR=${caller_cidr})"

  # Reuse existing default VSwitch in target zone if present, otherwise create temporary tagged VPC+VSwitch
  local existing_vsw
  existing_vsw="$(aliyun vpc DescribeVSwitches --RegionId "$region" --ZoneId "$zone" --PageSize 50 | jq -r '
    [.VSwitches.VSwitch[]? | select(.Status == "Available" and .IsDefault == true)][0] //
    [.VSwitches.VSwitch[]? | select(.Status == "Available")][0] |
    if . then "\(.VpcId)\t\(.VSwitchId)" else empty end
  ')"
  if [[ -n "$existing_vsw" ]]; then
    IFS=$'\t' read -r vpc_id vsw_id <<< "$existing_vsw"
    log "Reusing existing VPC=${vpc_id} VSwitch=${vsw_id} in ${zone}"
  else
    vpc_id="$(aliyun vpc CreateVpc \
      --RegionId "$region" \
      --VpcName "bowl-bench-vpc-${ts}" \
      --CidrBlock "10.240.0.0/16" \
      --Tag.1.Key "$BENCH_TAG_KEY" --Tag.1.Value "$BENCH_TAG_VAL" | jq -r '.VpcId')"
    [[ -n "$vpc_id" && "$vpc_id" != "null" ]] || die "CreateVpc failed"
    created_vpc="true"
    wait_for_vpc_available "$region" "$vpc_id"

    vsw_id="$(aliyun vpc CreateVSwitch \
      --RegionId "$region" \
      --VpcId "$vpc_id" \
      --ZoneId "$zone" \
      --VSwitchName "bowl-bench-vsw-${ts}" \
      --CidrBlock "10.240.1.0/24" \
      --Tag.1.Key "$BENCH_TAG_KEY" --Tag.1.Value "$BENCH_TAG_VAL" | jq -r '.VSwitchId')"
    [[ -n "$vsw_id" && "$vsw_id" != "null" ]] || die "CreateVSwitch failed"
    created_vsw="true"
    wait_for_vswitch_available "$region" "$vsw_id"
    log "Created temporary VPC=${vpc_id} VSwitch=${vsw_id}"
  fi

  sg_id="$(aliyun ecs CreateSecurityGroup \
    --RegionId "$region" \
    --VpcId "$vpc_id" \
    --SecurityGroupName "bowl-bench-sg-${ts}" \
    --Description "Temporary Bowl benchmark SSH SG" \
    --Tag.1.Key "$BENCH_TAG_KEY" --Tag.1.Value "$BENCH_TAG_VAL" | jq -r '.SecurityGroupId')"
  [[ -n "$sg_id" && "$sg_id" != "null" ]] || die "CreateSecurityGroup failed"

  aliyun ecs AuthorizeSecurityGroup \
    --RegionId "$region" \
    --SecurityGroupId "$sg_id" \
    --IpProtocol tcp \
    --PortRange "22/22" \
    --SourceCidrIp "$caller_cidr" \
    --Policy accept >/dev/null

  key_name="bowl-bench-key-${ts}"
  key_file="${SCRIPT_DIR}/.run_key_${ts}.pem"
  aliyun ecs CreateKeyPair \
    --RegionId "$region" \
    --KeyPairName "$key_name" \
    --Tag.1.Key "$BENCH_TAG_KEY" --Tag.1.Value "$BENCH_TAG_VAL" \
    | jq -r '.PrivateKeyBody' > "$key_file"
  chmod 600 "$key_file"
  [[ -s "$key_file" ]] || die "CreateKeyPair returned empty private key"

  instance_id="$(aliyun ecs RunInstances \
    --RegionId "$region" \
    --ZoneId "$zone" \
    --InstanceType "$sku" \
    --ImageId "$image" \
    --SecurityGroupId "$sg_id" \
    --VSwitchId "$vsw_id" \
    --KeyPairName "$key_name" \
    --InstanceName "bowl-bench-${ts}" \
    --HostName "bowl-bench" \
    --InstanceChargeType PostPaid \
    --AutoReleaseTime "$auto_release" \
    --InternetChargeType PayByTraffic \
    --InternetMaxBandwidthOut "$INTERNET_BW_OUT" \
    --IoOptimized optimized \
    --SystemDisk.Category "$SYS_DISK_CAT" \
    --SystemDisk.Size "$SYS_DISK_SIZE" \
    --SystemDisk.PerformanceLevel "$SYS_DISK_PL" \
    --DataDisk.1.Category "$DATA_DISK_CAT" \
    --DataDisk.1.Size "$DATA_DISK_SIZE" \
    --DataDisk.1.PerformanceLevel "$DATA_DISK_PL" \
    --DataDisk.1.DeleteWithInstance true \
    --Tag.1.Key "$BENCH_TAG_KEY" --Tag.1.Value "$BENCH_TAG_VAL" \
    --Tag.2.Key "ttl" --Tag.2.Value "ephemeral" | jq -r '.InstanceIdSets.InstanceIdSet[0]')"
  [[ -n "$instance_id" && "$instance_id" != "null" ]] || die "RunInstances failed"

  log "Instance created: ${instance_id}. Waiting for Running state & Public IP..."
  local i status
  for i in $(seq 1 90); do
    local desc
    desc="$(aliyun ecs DescribeInstances --RegionId "$region" --InstanceIds "[\"${instance_id}\"]")"
    status="$(jq -r '.Instances.Instance[0].Status // empty' <<< "$desc")"
    public_ip="$(jq -r '.Instances.Instance[0].PublicIpAddress.IpAddress[0] // empty' <<< "$desc")"
    if [[ "$status" == "Running" && -n "$public_ip" ]]; then
      break
    fi
    sleep 5
  done
  [[ "$status" == "Running" && -n "$public_ip" ]] || die "Instance ${instance_id} did not reach Running with Public IP (status=${status})"

  jq -n \
    --arg region "$region" \
    --arg zone "$zone" \
    --arg instance_id "$instance_id" \
    --arg instance_type "$sku" \
    --arg image_id "$image" \
    --arg public_ip "$public_ip" \
    --arg sg_id "$sg_id" \
    --arg vpc_id "$vpc_id" \
    --arg vsw_id "$vsw_id" \
    --arg created_vpc "$created_vpc" \
    --arg created_vsw "$created_vsw" \
    --arg key_name "$key_name" \
    --arg key_file "$key_file" \
    --arg auto_release "$auto_release" \
    '{
      REGION: $region,
      ZONE_ID: $zone,
      INSTANCE_ID: $instance_id,
      INSTANCE_TYPE: $instance_type,
      IMAGE_ID: $image_id,
      PUBLIC_IP: $public_ip,
      SG_ID: $sg_id,
      VPC_ID: $vpc_id,
      VSW_ID: $vsw_id,
      CREATED_VPC: ($created_vpc == "true"),
      CREATED_VSW: ($created_vsw == "true"),
      KEY_NAME: $key_name,
      KEY_FILE: $key_file,
      AUTO_RELEASE_TIME: $auto_release
    }' > "$STATE_FILE"

  trap - EXIT

  log "Instance Running at ${public_ip}. Waiting for SSH readiness (bare metal boot takes ~2-4 min)..."
  local ssh_ok="false"
  for i in $(seq 1 90); do
    if ssh -i "$key_file" \
      -o StrictHostKeyChecking=no \
      -o UserKnownHostsFile=/dev/null \
      -o BatchMode=yes \
      -o ConnectTimeout=5 \
      "root@${public_ip}" "test -e /dev/kvm && echo KVM_READY" 2>/dev/null | grep -q "KVM_READY"; then
      ssh_ok="true"
      break
    fi
    sleep 5
  done
  [[ "$ssh_ok" == "true" ]] || die "SSH or /dev/kvm check timed out on ${public_ip}. State saved in ${STATE_FILE}; inspect or run 'down'."

  log "SSH ready and /dev/kvm verified! State written to ${STATE_FILE}"
  cat "$STATE_FILE"
}

load_state() {
  [[ -f "$STATE_FILE" ]] || die "No active state file at ${STATE_FILE}. Run 'up' first."
  ST_REGION="$(jq -r '.REGION' "$STATE_FILE")"
  ST_ZONE="$(jq -r '.ZONE_ID' "$STATE_FILE")"
  ST_INSTANCE_ID="$(jq -r '.INSTANCE_ID' "$STATE_FILE")"
  ST_INSTANCE_TYPE="$(jq -r '.INSTANCE_TYPE' "$STATE_FILE")"
  ST_PUBLIC_IP="$(jq -r '.PUBLIC_IP' "$STATE_FILE")"
  ST_SG_ID="$(jq -r '.SG_ID' "$STATE_FILE")"
  ST_VPC_ID="$(jq -r '.VPC_ID // empty' "$STATE_FILE")"
  ST_VSW_ID="$(jq -r '.VSW_ID // empty' "$STATE_FILE")"
  ST_CREATED_VPC="$(jq -r '.CREATED_VPC // false' "$STATE_FILE")"
  ST_CREATED_VSW="$(jq -r '.CREATED_VSW // false' "$STATE_FILE")"
  ST_KEY_NAME="$(jq -r '.KEY_NAME' "$STATE_FILE")"
  ST_KEY_FILE="$(jq -r '.KEY_FILE' "$STATE_FILE")"
  ST_AUTO_RELEASE="$(jq -r '.AUTO_RELEASE_TIME' "$STATE_FILE")"
}

ssh_opts() {
  echo "-i ${ST_KEY_FILE} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ServerAliveInterval=30 -o ServerAliveCountMax=10"
}

cmd_sync() {
  require_base_tools
  load_state
  local git_sha
  git_sha="$(git -C "$REPO_ROOT" rev-parse --short HEAD 2>/dev/null || echo "unknown")"

  log "Syncing ${REPO_ROOT} -> root@${ST_PUBLIC_IP}:${REMOTE_REPO_DIR} (commit=${git_sha})..."
  # shellcheck disable=SC2046
  ssh $(ssh_opts) "root@${ST_PUBLIC_IP}" "mkdir -p '${REMOTE_REPO_DIR}'"
  rsync -avz --delete \
    -e "ssh $(ssh_opts)" \
    --exclude '.git/' \
    --exclude 'docs/node_modules/' \
    --exclude 'docs/build/' \
    --exclude 'docs/.docusaurus/' \
    --exclude '.idea/' \
    --exclude '.worktrees/' \
    --exclude 'tests/benchmark/runs/' \
    --exclude 'tests/benchmark/infra/.run_state.json' \
    --exclude 'tests/benchmark/infra/*.pem' \
    "${REPO_ROOT}/" "root@${ST_PUBLIC_IP}:${REMOTE_REPO_DIR}/"

  # Record local commit SHA remotely since .git is excluded
  # shellcheck disable=SC2046
  ssh $(ssh_opts) "root@${ST_PUBLIC_IP}" "printf '%s\n' '${git_sha}' > '${REMOTE_REPO_DIR}/.bench_git_sha'"
  log "Sync complete."
}

cmd_run_remote() {
  require_base_tools
  load_state
  [[ $# -ge 1 ]] || die "Usage: $0 run-remote \"<command>\""
  local remote_cmd="$*"
  # shellcheck disable=SC2046
  ssh $(ssh_opts) "root@${ST_PUBLIC_IP}" "cd '${REMOTE_REPO_DIR}' && ${remote_cmd}"
}

cmd_pull() {
  require_base_tools
  load_state
  local ts dest_dir
  ts="$(date -u '+%Y%m%d-%H%M%S')"
  dest_dir="${1:-${REPO_ROOT}/tests/benchmark/runs/${ts}}"
  mkdir -p "$dest_dir"

  log "Pulling ${REMOTE_RESULTS_DIR}/ -> ${dest_dir}/ ..."
  rsync -avz \
    -e "ssh $(ssh_opts)" \
    "root@${ST_PUBLIC_IP}:${REMOTE_RESULTS_DIR}/" "${dest_dir}/"
  log "Results pulled to ${dest_dir}"
}

cmd_down() {
  require_base_tools
  load_state
  check_aliyun_auth

  log "Terminating instance ${ST_INSTANCE_ID} in ${ST_REGION} (DeleteWithInstance=true cleans up disks + bound IP)..."
  aliyun ecs DeleteInstances \
    --RegionId "$ST_REGION" \
    --InstanceId.1 "$ST_INSTANCE_ID" \
    --Force true >/dev/null 2>&1 || true

  local i cnt
  for i in $(seq 1 60); do
    cnt="$(aliyun ecs DescribeInstances --RegionId "$ST_REGION" --InstanceIds "[\"${ST_INSTANCE_ID}\"]" | jq -r '.TotalCount // 0')"
    if [[ "$cnt" == "0" ]]; then
      break
    fi
    sleep 5
  done
  [[ "${cnt:-1}" == "0" ]] || log "WARNING: Instance ${ST_INSTANCE_ID} still listed after 300s (AutoReleaseTime=${ST_AUTO_RELEASE} remains active)."

  if [[ -n "$ST_SG_ID" && "$ST_SG_ID" != "null" ]]; then
    for i in $(seq 1 12); do
      if aliyun ecs DeleteSecurityGroup --RegionId "$ST_REGION" --SecurityGroupId "$ST_SG_ID" >/dev/null 2>&1; then
        log "Deleted SecurityGroup ${ST_SG_ID}"
        break
      fi
      sleep 5
    done
  fi

  if [[ -n "$ST_KEY_NAME" && "$ST_KEY_NAME" != "null" ]]; then
    aliyun ecs DeleteKeyPairs --RegionId "$ST_REGION" --KeyPairNames "[\"${ST_KEY_NAME}\"]" >/dev/null 2>&1 || true
    log "Deleted KeyPair ${ST_KEY_NAME}"
  fi

  if [[ -n "$ST_KEY_FILE" && -f "$ST_KEY_FILE" ]]; then
    rm -f "$ST_KEY_FILE"
  fi

  if [[ "$ST_CREATED_VSW" == "true" && -n "$ST_VSW_ID" ]]; then
    for i in $(seq 1 12); do
      if aliyun vpc DeleteVSwitch --RegionId "$ST_REGION" --VSwitchId "$ST_VSW_ID" >/dev/null 2>&1; then
        log "Deleted temporary VSwitch ${ST_VSW_ID}"
        break
      fi
      sleep 5
    done
  fi

  if [[ "$ST_CREATED_VPC" == "true" && -n "$ST_VPC_ID" ]]; then
    for i in $(seq 1 12); do
      if aliyun vpc DeleteVpc --RegionId "$ST_REGION" --VpcId "$ST_VPC_ID" >/dev/null 2>&1; then
        log "Deleted temporary VPC ${ST_VPC_ID}"
        break
      fi
      sleep 5
    done
  fi

  rm -f "$STATE_FILE"
  log "Teardown complete and ${STATE_FILE} removed."
}

cmd_audit() {
  require_base_tools
  check_aliyun_auth

  local regions r leaked=0
  read -r -a regions <<< "$REGIONS_STR"

  for r in "${regions[@]}"; do
    local inst disks eips sgs keys vpcs
    inst="$(aliyun ecs DescribeInstances --RegionId "$r" --Tag.1.Key "$BENCH_TAG_KEY" --Tag.1.Value "$BENCH_TAG_VAL" \
      | jq -r '.Instances.Instance[]? | "\(.InstanceId)(\(.Status))"')"
    disks="$(aliyun ecs DescribeDisks --RegionId "$r" --Tag.1.Key "$BENCH_TAG_KEY" --Tag.1.Value "$BENCH_TAG_VAL" \
      | jq -r '.Disks.Disk[]? | "\(.DiskId)(\(.Status),\(.Size)GiB)"')"
    eips="$(aliyun vpc DescribeEipAddresses --RegionId "$r" --Tag.1.Key "$BENCH_TAG_KEY" --Tag.1.Value "$BENCH_TAG_VAL" \
      | jq -r '.EipAddresses.EipAddress[]? | "\(.AllocationId)(\(.Status))"')"
    sgs="$(aliyun ecs DescribeSecurityGroups --RegionId "$r" --Tag.1.Key "$BENCH_TAG_KEY" --Tag.1.Value "$BENCH_TAG_VAL" \
      | jq -r '.SecurityGroups.SecurityGroup[]? | "\(.SecurityGroupId)(\(.SecurityGroupName))"')"
    keys="$(aliyun ecs DescribeKeyPairs --RegionId "$r" --KeyPairName 'bowl-bench-*' \
      | jq -r '.KeyPairs.KeyPair[]? | .KeyPairName')"
    vpcs="$(aliyun vpc DescribeVpcs --RegionId "$r" --Tag.1.Key "$BENCH_TAG_KEY" --Tag.1.Value "$BENCH_TAG_VAL" \
      | jq -r '.Vpcs.Vpc[]? | "\(.VpcId)(\(.VpcName))"')"

    for kind in inst disks eips sgs keys vpcs; do
      local val="${!kind}"
      if [[ -n "$val" ]]; then
        echo "LEAK [${r}] ${kind}: ${val}" >&2
        leaked=$((leaked + 1))
      fi
    done
  done

  if [[ "$leaked" -gt 0 ]]; then
    die "Audit FAILED: found ${leaked} non-empty resource group(s) tagged ${BENCH_TAG_KEY}=${BENCH_TAG_VAL} / prefix bowl-bench-*"
  fi
  echo "AUDIT_OK: 0 remaining bowl-bench resources across regions (${REGIONS_STR})."
}

usage() {
  cat <<EOF
Usage: $0 <command> [args]

Commands:
  preflight             Read-only auth + live EBM/ESSD stock check across regions
  up                    Provision Tier A Bare Metal + ESSD PL2 with +${TTL_HOURS}h AutoReleaseTime
  sync                  Rsync local repo -> remote ${REMOTE_REPO_DIR}
  run-remote "<cmd>"    Execute command over SSH inside ${REMOTE_REPO_DIR}
  pull [dest_dir]       Rsync ${REMOTE_RESULTS_DIR}/ -> local tests/benchmark/runs/<ts>/
  down                  Force-delete instance, wait for removal, delete SG/KeyPair/temp VPC
  audit                 Verify 0 bowl-bench resources remain across all regions
EOF
}

case "${1:-}" in
  preflight)  shift; cmd_preflight "$@" ;;
  up)         shift; cmd_up "$@" ;;
  sync)       shift; cmd_sync "$@" ;;
  run-remote) shift; cmd_run_remote "$@" ;;
  pull)       shift; cmd_pull "$@" ;;
  down)       shift; cmd_down "$@" ;;
  audit)      shift; cmd_audit "$@" ;;
  -h|--help|"") usage ;;
  *) die "Unknown command: $1 (run with --help)" ;;
esac
