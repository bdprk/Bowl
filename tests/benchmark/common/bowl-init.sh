#!/bin/sh
set -eu

export PATH="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

mountpoint -q /proc 2>/dev/null || mount -t proc proc /proc
mountpoint -q /sys 2>/dev/null || mount -t sysfs sysfs /sys
mountpoint -q /dev 2>/dev/null || mount -t devtmpfs devtmpfs /dev 2>/dev/null || true

mkdir -p /dev/pts /dev/shm /run /tmp /bench /bench/work 2>/dev/null || true
mountpoint -q /dev/pts 2>/dev/null || mount -t devpts devpts /dev/pts 2>/dev/null || true
mountpoint -q /dev/shm 2>/dev/null || mount -t tmpfs -o mode=1777,nosuid,nodev,size=512M tmpfs /dev/shm 2>/dev/null || true
mountpoint -q /tmp 2>/dev/null || mount -t tmpfs -o mode=1777,nosuid,nodev,size=512M tmpfs /tmp 2>/dev/null || true

chmod 0755 /bench /bench/work 2>/dev/null || true

hostname bowl-sandbox 2>/dev/null || true

if command -v ip >/dev/null 2>&1; then
  ip addr add 127.0.0.1/8 dev lo 2>/dev/null || true
  ip link set lo up 2>/dev/null || true
elif command -v ifconfig >/dev/null 2>&1; then
  ifconfig lo 127.0.0.1 netmask 255.0.0.0 up 2>/dev/null || true
fi

ulimit -n 65535 2>/dev/null || true

exec /usr/local/bin/bowl-agent
