#!/usr/bin/env bash
# This script runs exclusively from an ephemeral NoCloud ISO.
set -euo pipefail
[[ $EUID == 0 && $(cat /sys/class/dmi/id/product_serial) == OTEL-TEST-VM ]]
[[ $(systemd-detect-virt --vm) == qemu && $(findmnt -no SOURCE --mountpoint /) == /dev/vda1 ]]
[[ $(ls /sys/class/net) == lo ]]
guest_failure() {
  echo OTEL_VM_FAILED at "$1"
  journalctl -b --no-pager -n 25 --grep 'otel-vm|otel-inspect-|BPF|SocketBind|Failed to execute|Failed at step' || true
  systemctl poweroff --no-block
}
trap 'guest_failure "$LINENO"' ERR
mkdir -p /media/otel
mount -o ro,nodev,nosuid,noexec /dev/sr0 /media/otel
phase=$(cat /media/otel/phase)
if [[ $phase == candidate ]]; then
  [[ ! -e /dev/nvme0n1 ]]
  /usr/bin/python3 -I /media/otel/candidate.py
  systemctl mask systemd-networkd-wait-online.service
  echo "OTEL_VM_PASS $phase"
  systemctl poweroff --no-block
  exit
elif [[ $phase == seed || $phase == replayseed ]]; then
  [[ ! -e /dev/nvme0n1 ]]
  /usr/bin/python3 -I /media/otel/seed.py
  systemctl mask systemd-networkd-wait-online.service
else
  [[ $(cat /sys/class/block/nvme0n1/device/serial) =~ ^vol0123456789abcdef[012]$ ]]
fi
if [[ $phase != replayseed ]]; then /opt/otel/node/bin/node /opt/otel/host/guest.cjs "$phase"; fi
if [[ $phase == seed || $phase == replayseed || $phase == reconcile || $phase == interrupt || $phase == hold ]]; then
  echo "OTEL_VM_PASS $phase"
  systemctl poweroff --no-block
  exit
fi
export AWS_EC2_METADATA_DISABLED=true AWS_REGION=ap-southeast-2
agent=/opt/aws/amazon-cloudwatch-agent
mkdir -p /run/empty
"$agent/bin/config-translator" -input /run/agent.json -input-dir /run/empty -output /run/agent.toml -mode ec2 -config "$agent/etc/common-config.toml"
grep -Fq /var/lib/otelcol/wal /run/agent.toml
if [[ $phase == copy ]]; then
  grep -Fq vol-0123456789abcdef1 /run/agent.toml
  if grep -Fq vol-0123456789abcdef0 /run/agent.toml; then false; fi
else
  grep -Fq vol-0123456789abcdef0 /run/agent.toml
fi
echo "OTEL_VM_PASS $phase"
systemctl poweroff --no-block
